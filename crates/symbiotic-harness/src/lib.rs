//! `symbiotic-harness`: thin worker-side sandboxed harness.
//!
//! Enforces a canonical `WorkspaceJail`, executes local workspace tools
//! (`read_file`, `write_file`, `edit_file`, `list_dir`, `search_files`, `run_command`)
//! over JSON-RPC 2.0 payloads, and connects via HTTP/2 (`h2c`) to
//! `POST /agent/streams/harness` (either through a sandbox relay's `harness.sock` or directly
//! to `symbiotic-gateway`'s CLI socket).

pub mod ndjson;
pub mod protocol;

use bytes::Bytes;
use futures_util::stream::poll_fn;
use http_body_util::StreamBody;
use hyper::{Method, Request, StatusCode, body::Frame, header};
use hyper_util::rt::{TokioExecutor, TokioIo};
use ndjson::NdjsonReader;
use protocol::{
    ClientFrame, InvokeRequest, MAX_NDJSON_FRAME_BYTES, Mode, ServerFrame, UsageReport,
};
use serde::{Deserialize, Serialize};
use serde_json::{Value, json};
use std::{
    fs::{self, File},
    io::{Read, Write},
    path::{Component, Path, PathBuf},
    process::Stdio,
    sync::{
        Arc,
        atomic::{AtomicU64, Ordering},
    },
    time::Duration,
};
use thiserror::Error;
use tokio::{
    io::AsyncReadExt,
    net::UnixStream,
    sync::{Mutex, Semaphore, mpsc},
};

const MAX_FILE_READ_BYTES: u64 = 2 * 1024 * 1024;
const MAX_FILE_WRITE_BYTES: usize = 2 * 1024 * 1024;
const MAX_SEARCH_MATCHES: usize = 200;
const MAX_SEARCH_FILES: usize = 2000;
const MAX_SEARCH_DIR_ENTRIES: usize = 2000;
const MAX_SEARCH_DEPTH: usize = 64;
const MAX_CMD_OUTPUT_BYTES: usize = 64 * 1024;
const MAX_SEARCH_ENCODED_BYTES: usize = MAX_NDJSON_FRAME_BYTES - 4096;
const MAX_CONCURRENT_MCP_TASKS: usize = 16;
const DEFAULT_CMD_TIMEOUT_SECS: u64 = 30;
const MAX_CMD_TIMEOUT_SECS: u64 = 120;

/// Unified worker harness errors.
#[derive(Debug, Error)]
pub enum HarnessError {
    /// Invalid request or CLI input.
    #[error("invalid_input:{0}")]
    InvalidInput(String),
    /// Encoded tool response exceeds the frame limit before full allocation.
    #[error("tool_response_too_large")]
    ResponseTooLarge,
    /// Wire protocol or remote stream failure.
    #[error("protocol_error:{0}")]
    Protocol(String),
    /// Workspace jail or tool failure.
    #[error("workspace_error:{0}")]
    Workspace(String),
    /// Upstream CLI/driver failure surfaced via `ServerFrame::Error`.
    #[error("remote_error:{0}")]
    Remote(String),
    /// Transport or file I/O failure.
    #[error("io_error:{0}")]
    Io(#[from] std::io::Error),
    /// JSON codec error.
    #[error("json_error:{0}")]
    Json(#[from] serde_json::Error),
}

/// Convenience result alias.
pub type Result<T> = std::result::Result<T, HarnessError>;

/// Canonical workspace confinement enforcing zero traversal or symlink escapes.
#[derive(Clone, Debug)]
pub struct WorkspaceJail {
    root: PathBuf,
    raw_root: Option<PathBuf>,
}

impl WorkspaceJail {
    /// Open a jail rooted at `root` (canonicalized at construction time).
    pub fn new(root: impl AsRef<Path>) -> Result<Self> {
        let input = root.as_ref();
        // Resolve the supplied path on the filesystem FIRST so symlinks before `..`
        // (e.g. `current/..`) follow the OS target instead of lexical collapse.
        let canon = fs::canonicalize(input)
            .map_err(|e| HarnessError::Workspace(format!("workspace_root_invalid: {e}")))?;
        if !canon.is_dir() {
            return Err(HarnessError::Workspace(
                "workspace_root_not_directory".into(),
            ));
        }
        let raw_root = if !input
            .components()
            .any(|c| matches!(c, Component::ParentDir))
        {
            let abs = if input.is_absolute() {
                input.to_path_buf()
            } else {
                std::env::current_dir()
                    .map_err(|e| HarnessError::Workspace(format!("workspace_cwd_invalid: {e}")))?
                    .join(input)
            };
            Some(abs)
        } else if let (Some(parent), Some(Component::Normal(leaf))) =
            (input.parent(), input.components().next_back())
            && !parent.as_os_str().is_empty()
            && let Ok(canon_parent) = fs::canonicalize(parent)
        {
            // Support startup aliases like `../current` or `/proj/sub/../current`
            // without collapsing symlinks before `..` (issue #291).
            let alias = canon_parent.join(leaf);
            match fs::canonicalize(&alias) {
                Ok(resolved) if resolved == canon => Some(alias),
                _ => None,
            }
        } else {
            None
        };
        Ok(Self {
            root: canon,
            raw_root,
        })
    }

    /// Canonicalized workspace root path.
    pub fn root(&self) -> &Path {
        &self.root
    }

    /// Resolve an existing path and verify it stays strictly within `root`.
    pub fn resolve_existing(&self, raw: &str) -> Result<PathBuf> {
        let candidate = self.join_checked(raw)?;
        let canon = fs::canonicalize(&candidate)
            .map_err(|e| HarnessError::Workspace(format!("path_not_accessible ({raw}): {e}")))?;
        if !canon.starts_with(&self.root) {
            return Err(HarnessError::Workspace(format!(
                "path_escapes_workspace: {raw}"
            )));
        }
        Ok(canon)
    }

    /// Resolve a target path for write/create, rejecting `..` traversal or symlink escapes.
    ///
    /// Prefer [`WorkspaceJail::write_file_confined`] for writes so directory traversal and rename
    /// happen relative to verified `O_NOFOLLOW` directory descriptors without a pathname TOCTOU window.
    pub fn resolve_for_write(&self, raw: &str) -> Result<PathBuf> {
        let joined = self.join_checked(raw)?;
        if raw.ends_with('/')
            || raw.ends_with(std::path::MAIN_SEPARATOR)
            || raw == "."
            || raw.ends_with("/.")
            || Path::new(raw).file_name().is_none()
        {
            return Err(HarnessError::Workspace(format!("not_a_file: {raw}")));
        }
        if joined.exists() {
            return self.resolve_existing(raw);
        }
        if let Ok(meta) = fs::symlink_metadata(&joined)
            && meta.file_type().is_symlink()
        {
            return Err(HarnessError::Workspace(format!(
                "refusing_symlink_target: {raw}"
            )));
        }

        let mut cursor = joined.as_path();
        let mut missing = Vec::new();
        while !cursor.exists() {
            let Some(name) = cursor.file_name() else {
                return Err(HarnessError::Workspace(format!(
                    "invalid_target_path: {raw}"
                )));
            };
            missing.push(name.to_os_string());
            cursor = cursor
                .parent()
                .ok_or_else(|| HarnessError::Workspace(format!("invalid_target_path: {raw}")))?;
        }
        let canon_ancestor = fs::canonicalize(cursor)
            .map_err(|e| HarnessError::Workspace(format!("ancestor_invalid ({raw}): {e}")))?;
        if !canon_ancestor.starts_with(&self.root) {
            return Err(HarnessError::Workspace(format!(
                "path_escapes_workspace: {raw}"
            )));
        }
        let mut resolved = canon_ancestor;
        for seg in missing.into_iter().rev() {
            resolved.push(seg);
        }
        Ok(resolved)
    }

    /// Open an existing regular file strictly via `O_NOFOLLOW | O_DIRECTORY` descriptor walk
    /// rooted at `self.root`, preventing pathname symlink-swap TOCTOU races on read/edit (`H-01`).
    #[cfg(unix)]
    pub fn open_file_confined(&self, raw: &str) -> Result<fs::File> {
        use std::ffi::CString;
        use std::os::fd::{AsRawFd, FromRawFd, OwnedFd};
        use std::os::unix::ffi::OsStrExt;

        let raw_path = Self::validate_raw_path(raw)?;
        if raw.ends_with('/')
            || raw.ends_with(std::path::MAIN_SEPARATOR)
            || raw == "."
            || raw.ends_with("/.")
            || raw_path.file_name().is_none()
        {
            return Err(HarnessError::Workspace(format!("not_a_file: {raw}")));
        }
        let rel = if raw_path.is_absolute() {
            raw_path
                .strip_prefix(&self.root)
                .or_else(|_| {
                    self.raw_root
                        .as_deref()
                        .ok_or(())
                        .and_then(|r| raw_path.strip_prefix(r).map_err(|_| ()))
                })
                .map_err(|_| HarnessError::Workspace(format!("path_escapes_workspace: {raw}")))?
        } else {
            raw_path
        };
        let components: Vec<std::ffi::OsString> = rel
            .components()
            .filter_map(|c| match c {
                Component::Normal(s) => Some(s.to_os_string()),
                _ => None,
            })
            .collect();
        let (file_os, dir_segs) = components
            .split_last()
            .ok_or_else(|| HarnessError::Workspace(format!("not_a_file: {raw}")))?;

        let root_c = CString::new(self.root.as_os_str().as_bytes())
            .map_err(|_| HarnessError::Workspace("invalid NUL in workspace root".into()))?;
        // SAFETY: `root_c` is NUL-terminated; descriptor checked >= 0 before wrapping.
        let root_raw = unsafe {
            libc::open(
                root_c.as_ptr(),
                libc::O_RDONLY | libc::O_DIRECTORY | libc::O_NOFOLLOW | libc::O_CLOEXEC,
            )
        };
        if root_raw < 0 {
            return Err(std::io::Error::last_os_error().into());
        }
        // SAFETY: unique ownership of new fd.
        let mut dir_fd = unsafe { OwnedFd::from_raw_fd(root_raw) };

        for seg in dir_segs {
            let seg_c = CString::new(seg.as_bytes())
                .map_err(|_| HarnessError::Workspace("invalid NUL in path segment".into()))?;
            // SAFETY: `dir_fd` is live and `seg_c` is NUL-terminated.
            let next_raw = unsafe {
                libc::openat(
                    dir_fd.as_raw_fd(),
                    seg_c.as_ptr(),
                    libc::O_RDONLY | libc::O_DIRECTORY | libc::O_NOFOLLOW | libc::O_CLOEXEC,
                )
            };
            if next_raw < 0 {
                let err = std::io::Error::last_os_error();
                if err.raw_os_error() == Some(libc::ELOOP) {
                    return Err(HarnessError::Workspace(format!(
                        "symlink_escape_refused: {raw}"
                    )));
                }
                return Err(err.into());
            }
            // SAFETY: unique ownership of new fd.
            dir_fd = unsafe { OwnedFd::from_raw_fd(next_raw) };
        }

        let file_c = CString::new(file_os.as_bytes())
            .map_err(|_| HarnessError::Workspace("invalid NUL in file name".into()))?;
        // SAFETY: `dir_fd` is live, `file_c` is NUL-terminated; O_NOFOLLOW | O_NONBLOCK refuse symlinks and FIFO stalls.
        let file_raw = unsafe {
            libc::openat(
                dir_fd.as_raw_fd(),
                file_c.as_ptr(),
                libc::O_RDONLY | libc::O_NOFOLLOW | libc::O_CLOEXEC | libc::O_NONBLOCK,
            )
        };
        if file_raw < 0 {
            let err = std::io::Error::last_os_error();
            if err.raw_os_error() == Some(libc::ELOOP) {
                return Err(HarnessError::Workspace(format!(
                    "symlink_escape_refused: {raw}"
                )));
            }
            return Err(err.into());
        }
        // SAFETY: unique ownership of new fd.
        Ok(unsafe { fs::File::from_raw_fd(file_raw) })
    }

    /// Atomically write `bytes` to `raw` relative to verified `O_NOFOLLOW | O_DIRECTORY` descriptors
    /// rooted at `self.root`, eliminating pathname symlink-swap TOCTOU races between check and write.
    #[cfg(unix)]
    pub fn write_file_confined(&self, raw: &str, bytes: &[u8]) -> Result<()> {
        use std::ffi::CString;
        use std::os::fd::{AsRawFd, FromRawFd, OwnedFd};
        use std::os::unix::ffi::OsStrExt;
        use std::os::unix::fs::PermissionsExt;

        let raw_path = Self::validate_raw_path(raw)?;
        if raw.ends_with('/')
            || raw.ends_with(std::path::MAIN_SEPARATOR)
            || raw == "."
            || raw.ends_with("/.")
            || raw_path.file_name().is_none()
        {
            return Err(HarnessError::Workspace(format!("not_a_file: {raw}")));
        }
        // Preserve requested components below the workspace root (no canonicalize)
        // so the O_NOFOLLOW descriptor walk enforces the same link policy on
        // absolute and relative paths alike.
        let rel = if raw_path.is_absolute() {
            raw_path
                .strip_prefix(&self.root)
                .or_else(|_| {
                    self.raw_root
                        .as_deref()
                        .ok_or(())
                        .and_then(|r| raw_path.strip_prefix(r).map_err(|_| ()))
                })
                .map_err(|_| HarnessError::Workspace(format!("path_escapes_workspace: {raw}")))?
        } else {
            raw_path
        };
        let components: Vec<std::ffi::OsString> = rel
            .components()
            .filter_map(|c| match c {
                std::path::Component::Normal(s) => Some(s.to_os_string()),
                _ => None,
            })
            .collect();
        let (file_os, dir_segs) = components
            .split_last()
            .ok_or_else(|| HarnessError::Workspace(format!("not_a_file: {raw}")))?;

        let root_c = CString::new(self.root.as_os_str().as_bytes())
            .map_err(|_| HarnessError::Workspace("invalid NUL in workspace root".into()))?;
        // SAFETY: `root_c` is a valid NUL-terminated path; returned fd is checked >= 0 before wrapping in OwnedFd.
        let root_raw = unsafe {
            libc::open(
                root_c.as_ptr(),
                libc::O_RDONLY | libc::O_DIRECTORY | libc::O_NOFOLLOW | libc::O_CLOEXEC,
            )
        };
        if root_raw < 0 {
            return Err(std::io::Error::last_os_error().into());
        }
        // SAFETY: `root_raw` is a newly opened, uniquely owned file descriptor.
        let mut dir_fd = unsafe { OwnedFd::from_raw_fd(root_raw) };

        for seg in dir_segs {
            let seg_c = CString::new(seg.as_bytes())
                .map_err(|_| HarnessError::Workspace("invalid NUL in path segment".into()))?;
            // SAFETY: `dir_fd` is a valid live directory fd and `seg_c` is NUL-terminated.
            let next_raw = unsafe {
                libc::openat(
                    dir_fd.as_raw_fd(),
                    seg_c.as_ptr(),
                    libc::O_RDONLY | libc::O_DIRECTORY | libc::O_NOFOLLOW | libc::O_CLOEXEC,
                )
            };
            if next_raw < 0 {
                let err = std::io::Error::last_os_error();
                if err.raw_os_error() == Some(libc::ENOENT) {
                    // SAFETY: `dir_fd` is live and `seg_c` is NUL-terminated.
                    if unsafe { libc::mkdirat(dir_fd.as_raw_fd(), seg_c.as_ptr(), 0o755) } != 0 {
                        let mk_err = std::io::Error::last_os_error();
                        if mk_err.raw_os_error() != Some(libc::EEXIST) {
                            return Err(mk_err.into());
                        }
                    }
                    // SAFETY: reopen strictly with O_NOFOLLOW | O_DIRECTORY so a symlink race fails closed.
                    let retry_raw = unsafe {
                        libc::openat(
                            dir_fd.as_raw_fd(),
                            seg_c.as_ptr(),
                            libc::O_RDONLY | libc::O_DIRECTORY | libc::O_NOFOLLOW | libc::O_CLOEXEC,
                        )
                    };
                    if retry_raw < 0 {
                        return Err(std::io::Error::last_os_error().into());
                    }
                    // SAFETY: `retry_raw` is a newly opened, uniquely owned fd.
                    dir_fd = unsafe { OwnedFd::from_raw_fd(retry_raw) };
                } else {
                    return Err(HarnessError::Workspace(format!(
                        "symlink_or_dir_escape ({raw}): {err}"
                    )));
                }
            } else {
                // SAFETY: `next_raw` is a newly opened, uniquely owned fd.
                dir_fd = unsafe { OwnedFd::from_raw_fd(next_raw) };
            }
        }

        let file_c = CString::new(file_os.as_bytes())
            .map_err(|_| HarnessError::Workspace("invalid NUL in filename".into()))?;
        let mut existing_mode: Option<libc::mode_t> = None;
        let mut st = std::mem::MaybeUninit::<libc::stat>::uninit();
        // SAFETY: `dir_fd` is live, `file_c` is NUL-terminated, and `st.as_mut_ptr()` points to writable storage for `libc::stat`.
        let stat_rc = unsafe {
            libc::fstatat(
                dir_fd.as_raw_fd(),
                file_c.as_ptr(),
                st.as_mut_ptr(),
                libc::AT_SYMLINK_NOFOLLOW,
            )
        };
        if stat_rc == 0 {
            // SAFETY: `fstatat` returned 0, so it initialized the `libc::stat` value in `st`.
            let st = unsafe { st.assume_init() };
            if (st.st_mode & libc::S_IFMT) != libc::S_IFREG {
                return Err(HarnessError::Workspace(format!("not_a_file: {raw}")));
            }
            existing_mode = Some(st.st_mode & 0o777);
        } else {
            let err = std::io::Error::last_os_error();
            if err.raw_os_error() != Some(libc::ENOENT) {
                return Err(err.into());
            }
        }
        let create_mode: libc::mode_t = existing_mode.unwrap_or(0o666);

        let mut tmp_file_and_name = None;
        for _ in 0..64 {
            let seq = ATOMIC_WRITE_SEQ.fetch_add(1, Ordering::Relaxed);
            let tmp_name = format!(".symbiotic-tmp-{}-{seq}", std::process::id());
            let tmp_c = CString::new(tmp_name.as_str()).expect("no NUL in tmp name");
            // SAFETY: `dir_fd` is live, `tmp_c` is NUL-terminated; O_CREAT|O_EXCL|O_NOFOLLOW prevents following links.
            let fd = unsafe {
                libc::openat(
                    dir_fd.as_raw_fd(),
                    tmp_c.as_ptr(),
                    libc::O_WRONLY
                        | libc::O_CREAT
                        | libc::O_EXCL
                        | libc::O_NOFOLLOW
                        | libc::O_CLOEXEC,
                    create_mode as libc::c_uint,
                )
            };
            if fd >= 0 {
                // SAFETY: `fd` is newly opened and uniquely owned.
                tmp_file_and_name = Some((unsafe { File::from_raw_fd(fd) }, tmp_c));
                break;
            }
            let err = std::io::Error::last_os_error();
            if err.raw_os_error() != Some(libc::EEXIST) {
                return Err(err.into());
            }
        }
        let (mut file, tmp_c) = tmp_file_and_name.ok_or_else(|| {
            HarnessError::Io(std::io::Error::new(
                std::io::ErrorKind::AlreadyExists,
                "exhausted unique temporary filenames",
            ))
        })?;
        struct DirTmpGuard<'a> {
            dir_fd: &'a OwnedFd,
            name: Option<CString>,
        }
        impl Drop for DirTmpGuard<'_> {
            fn drop(&mut self) {
                if let Some(name) = self.name.take() {
                    // SAFETY: `dir_fd` outlives guard and `name` is NUL-terminated.
                    let _ = unsafe { libc::unlinkat(self.dir_fd.as_raw_fd(), name.as_ptr(), 0) };
                }
            }
        }
        let mut guard = DirTmpGuard {
            dir_fd: &dir_fd,
            name: Some(tmp_c),
        };
        file.write_all(bytes)?;
        file.sync_all()?;
        if let Some(mode) = existing_mode {
            #[allow(clippy::unnecessary_cast)] // libc::mode_t is u16 on macOS, u32 on Linux
            file.set_permissions(fs::Permissions::from_mode(mode as u32))?;
        }
        drop(file);

        let name_ref = guard.name.as_ref().expect("tmp name alive");
        // SAFETY: `dir_fd` is live and both names are NUL-terminated single segments within `dir_fd`.
        if unsafe {
            libc::renameat(
                dir_fd.as_raw_fd(),
                name_ref.as_ptr(),
                dir_fd.as_raw_fd(),
                file_c.as_ptr(),
            )
        } != 0
        {
            return Err(std::io::Error::last_os_error().into());
        }
        guard.name = None;
        Ok(())
    }

    fn validate_raw_path(raw: &str) -> Result<&Path> {
        if raw.is_empty() || raw.bytes().any(|b| b == 0) {
            return Err(HarnessError::Workspace("invalid_or_empty_path".into()));
        }
        let p = Path::new(raw);
        if p.components()
            .any(|c| matches!(c, Component::ParentDir | Component::Prefix(_)))
        {
            return Err(HarnessError::Workspace(format!(
                "parent_dir_forbidden: {raw}"
            )));
        }
        Ok(p)
    }

    fn join_checked(&self, raw: &str) -> Result<PathBuf> {
        let p = Self::validate_raw_path(raw)?;
        if p.is_absolute() {
            let canon_or_lex = if p.exists() {
                fs::canonicalize(p).unwrap_or_else(|_| p.to_path_buf())
            } else {
                p.to_path_buf()
            };
            let within_alias = self
                .raw_root
                .as_deref()
                .is_some_and(|r| canon_or_lex.starts_with(r));
            if !canon_or_lex.starts_with(&self.root) && !within_alias {
                return Err(HarnessError::Workspace(format!(
                    "path_escapes_workspace: {raw}"
                )));
            }
            return Ok(canon_or_lex);
        }
        Ok(self.root.join(p))
    }
}

/// Worker-local MCP server exposing workspace tools over JSON-RPC 2.0 payloads.
#[derive(Clone)]
pub struct WorkerMcpServer {
    jail: WorkspaceJail,
    file_lock: Arc<Mutex<()>>,
    cmd_lock: Arc<Mutex<()>>,
    allow_shell: bool,
}

impl WorkerMcpServer {
    /// Construct a file-only worker MCP server (`run_command` disabled by default).
    pub fn new(jail: WorkspaceJail) -> Self {
        Self::with_shell(jail, false)
    }

    /// Construct a worker MCP server with explicit opt-in shell execution.
    pub fn with_shell(jail: WorkspaceJail, allow_shell: bool) -> Self {
        Self {
            jail,
            file_lock: Arc::new(Mutex::new(())),
            cmd_lock: Arc::new(Mutex::new(())),
            allow_shell,
        }
    }

    /// Advertised default tool names (file-only) sent in `InvokeRequest::mcp_tools`.
    pub fn tool_names() -> Vec<String> {
        Self::tool_names_for(false)
    }

    /// Advertised tool names with optional `run_command`.
    pub fn tool_names_for(allow_shell: bool) -> Vec<String> {
        let mut names = vec![
            "read_file".into(),
            "write_file".into(),
            "edit_file".into(),
            "list_dir".into(),
            "search_files".into(),
        ];
        if allow_shell {
            names.push("run_command".into());
        }
        names
    }

    /// Handle a single MCP JSON-RPC request and return `(http_status, response_json)`.
    pub async fn handle_rpc(&self, rpc: &Value) -> (u16, Value) {
        let id = rpc.get("id").cloned();
        let method = rpc.get("method").and_then(Value::as_str).unwrap_or("");
        let params = rpc.get("params").unwrap_or(&Value::Null);

        let Some(id) = id else {
            return (202, Value::Null);
        };
        if method.starts_with("notifications/") {
            return (202, Value::Null);
        }
        let result = match method {
            "initialize" => Ok(json!({
                "protocolVersion": "2024-11-05",
                "capabilities": { "tools": {} },
                "serverInfo": {
                    "name": "symbiotic-worker-mcp",
                    "version": env!("CARGO_PKG_VERSION"),
                }
            })),
            "tools/list" => Ok(json!({ "tools": tool_definitions(self.allow_shell) })),
            "tools/call" => {
                let name = params.get("name").and_then(Value::as_str).unwrap_or("");
                let args = params.get("arguments").unwrap_or(&Value::Null);
                match self.call_tool(name, args).await {
                    Ok(text) => Ok(json!({
                        "content": [{ "type": "text", "text": text }],
                        "isError": false,
                    })),
                    Err(HarnessError::ResponseTooLarge) => {
                        Err((-32000, "tool_response_too_large".to_string()))
                    }
                    Err(err) => Ok(json!({
                        "content": [{ "type": "text", "text": err.to_string() }],
                        "isError": true,
                    })),
                }
            }
            "ping" => Ok(json!({})),
            other => Err((-32601, format!("method not found: {other}"))),
        };

        let body = match result {
            Ok(res) => json!({ "jsonrpc": "2.0", "id": id, "result": res }),
            Err((code, msg)) => json!({
                "jsonrpc": "2.0",
                "id": id,
                "error": { "code": code, "message": msg },
            }),
        };
        (200, body)
    }

    async fn call_tool(&self, name: &str, args: &Value) -> Result<String> {
        match name {
            "read_file" => self.tool_read_file(args),
            "write_file" => self.tool_write_file(args).await,
            "edit_file" => self.tool_edit_file(args).await,
            "list_dir" => self.tool_list_dir(args),
            "search_files" => self.tool_search_files(args),
            "run_command" => self.tool_run_command(args).await,
            other => Err(HarnessError::Workspace(format!("unknown_tool: {other}"))),
        }
    }

    fn tool_read_file(&self, args: &Value) -> Result<String> {
        let raw = args
            .get("path")
            .and_then(Value::as_str)
            .ok_or_else(|| HarnessError::Workspace("read_file requires 'path'".into()))?;
        let start = parse_positive_line_bound(args, "start_line")?;
        let end = parse_positive_line_bound(args, "end_line")?;
        if let (Some(s), Some(e)) = (start, end)
            && s > e
        {
            return Err(HarnessError::Workspace(
                "read_file 'start_line' must be <= 'end_line'".into(),
            ));
        }
        #[cfg(unix)]
        let file = self.jail.open_file_confined(raw)?;
        #[cfg(not(unix))]
        let file = fs::File::open(self.jail.resolve_existing(raw)?)?;
        let meta = file.metadata()?;
        if !meta.is_file() {
            return Err(HarnessError::Workspace(format!("not_a_file: {raw}")));
        }
        if meta.len() > MAX_FILE_READ_BYTES {
            return Err(HarnessError::Workspace(format!("file_too_large: {raw}")));
        }
        let content =
            read_bounded_utf8_from(file, MAX_FILE_READ_BYTES).map_err(|err| match err {
                BoundedReadError::TooLarge => {
                    HarnessError::Workspace(format!("file_too_large: {raw}"))
                }
                BoundedReadError::Io(io_err) => HarnessError::Io(io_err),
                BoundedReadError::InvalidUtf8 => HarnessError::Io(std::io::Error::new(
                    std::io::ErrorKind::InvalidData,
                    "stream did not contain valid UTF-8",
                )),
            })?;
        if start.is_none() && end.is_none() {
            return Ok(content);
        }
        let s = start.unwrap_or(1);
        let e = end.unwrap_or(usize::MAX);
        let sliced: Vec<&str> = content
            .lines()
            .enumerate()
            .filter_map(|(i, line)| {
                let ln = i + 1;
                if ln >= s && ln <= e { Some(line) } else { None }
            })
            .collect();
        Ok(sliced.join("\n"))
    }

    async fn tool_write_file(&self, args: &Value) -> Result<String> {
        let raw = args
            .get("path")
            .and_then(Value::as_str)
            .ok_or_else(|| HarnessError::Workspace("write_file requires 'path'".into()))?;
        let content = args
            .get("content")
            .and_then(Value::as_str)
            .ok_or_else(|| HarnessError::Workspace("write_file requires 'content'".into()))?;
        if content.len() > MAX_FILE_WRITE_BYTES {
            return Err(HarnessError::Workspace(
                "write_file exceeds 2 MiB cap".into(),
            ));
        }
        let _lock = self.file_lock.lock().await;
        let len = content.len();
        let write_bytes = content.as_bytes().to_vec();
        let jail = self.jail.clone();
        let raw_owned = raw.to_string();
        tokio::task::spawn_blocking(move || jail.write_file_confined(&raw_owned, &write_bytes))
            .await
            .map_err(|e| HarnessError::Workspace(format!("write_task_failed: {e}")))??;
        Ok(format!("wrote {len} bytes to {raw}"))
    }

    async fn tool_edit_file(&self, args: &Value) -> Result<String> {
        let raw = args
            .get("path")
            .and_then(Value::as_str)
            .ok_or_else(|| HarnessError::Workspace("edit_file requires 'path'".into()))?;
        let target = args
            .get("target")
            .and_then(Value::as_str)
            .ok_or_else(|| HarnessError::Workspace("edit_file requires 'target'".into()))?;
        if target.is_empty() {
            return Err(HarnessError::Workspace(
                "edit_file requires non-empty 'target'".into(),
            ));
        }
        let replacement = args
            .get("replacement")
            .and_then(Value::as_str)
            .ok_or_else(|| HarnessError::Workspace("edit_file requires 'replacement'".into()))?;
        let _lock = self.file_lock.lock().await;
        let jail = self.jail.clone();
        let raw_name = raw.to_string();
        let content = tokio::task::spawn_blocking(move || -> Result<String> {
            #[cfg(unix)]
            let file = jail.open_file_confined(&raw_name)?;
            #[cfg(not(unix))]
            let file = fs::File::open(jail.resolve_existing(&raw_name)?)?;
            let meta = file.metadata()?;
            if !meta.is_file() {
                return Err(HarnessError::Workspace(format!("not_a_file: {raw_name}")));
            }
            if meta.len() > MAX_FILE_READ_BYTES {
                return Err(HarnessError::Workspace(format!(
                    "file_too_large: {raw_name}"
                )));
            }
            read_bounded_utf8_from(file, MAX_FILE_READ_BYTES).map_err(|err| match err {
                BoundedReadError::TooLarge => {
                    HarnessError::Workspace(format!("file_too_large: {raw_name}"))
                }
                BoundedReadError::Io(io_err) => HarnessError::Io(io_err),
                BoundedReadError::InvalidUtf8 => HarnessError::Io(std::io::Error::new(
                    std::io::ErrorKind::InvalidData,
                    "stream did not contain valid UTF-8",
                )),
            })
        })
        .await
        .map_err(|e| HarnessError::Workspace(format!("edit_task_failed: {e}")))??;
        let Some(first_idx) = content.find(target) else {
            return Err(HarnessError::Workspace(format!(
                "target_not_found in {raw}"
            )));
        };
        let next_start = first_idx
            + content[first_idx..]
                .chars()
                .next()
                .map_or(1, char::len_utf8);
        if content[next_start..].contains(target) {
            return Err(HarnessError::Workspace(format!(
                "target_ambiguous (multiple matches) in {raw}"
            )));
        }
        let updated = format!(
            "{}{}{}",
            &content[..first_idx],
            replacement,
            &content[first_idx + target.len()..]
        );
        if updated.len() > MAX_FILE_WRITE_BYTES {
            return Err(HarnessError::Workspace(
                "edit_file exceeds 2 MiB cap".into(),
            ));
        }
        let write_bytes = updated.into_bytes();
        let jail = self.jail.clone();
        let raw_owned = raw.to_string();
        tokio::task::spawn_blocking(move || jail.write_file_confined(&raw_owned, &write_bytes))
            .await
            .map_err(|e| HarnessError::Workspace(format!("edit_task_failed: {e}")))??;
        Ok(format!("edited {raw}"))
    }

    fn tool_list_dir(&self, args: &Value) -> Result<String> {
        let raw = parse_optional_path(args, "list_dir")?;
        let path = self.jail.resolve_existing(raw)?;
        if !path.is_dir() {
            return Err(HarnessError::Workspace(format!("not_a_directory: {raw}")));
        }
        let mut entries = Vec::new();
        let mut encoded_bytes = 2usize; // Outer JSON array delimiters `[` and `]`
        let mut raw_bytes = 2usize;
        for entry in fs::read_dir(&path)? {
            let entry = entry?;
            let mut name = entry.file_name().into_string().map_err(|_| {
                HarnessError::Workspace(format!(
                    "non_utf8_filename: directory '{raw}' contains an entry whose filename is not valid UTF-8"
                ))
            })?;
            if entry.file_type()?.is_dir() {
                name.push('/');
            }
            let sep_bytes = usize::from(!entries.is_empty());
            let item_json = serde_json::to_string(&name).map_err(HarnessError::Json)?;
            let add_encoded = sep_bytes + json_escaped_len(&item_json);
            encoded_bytes = encoded_bytes.saturating_add(add_encoded);
            if encoded_bytes > MAX_SEARCH_ENCODED_BYTES {
                return Err(HarnessError::ResponseTooLarge);
            }
            raw_bytes = raw_bytes.saturating_add(sep_bytes + item_json.len());
            entries.push(name);
        }
        entries.sort();
        let mut out = String::with_capacity(raw_bytes);
        out.push('[');
        for (i, item) in entries.iter().enumerate() {
            if i > 0 {
                out.push(',');
            }
            let item_json = serde_json::to_string(item).map_err(HarnessError::Json)?;
            out.push_str(&item_json);
        }
        out.push(']');
        Ok(out)
    }

    fn tool_search_files(&self, args: &Value) -> Result<String> {
        let pattern = args
            .get("pattern")
            .and_then(Value::as_str)
            .ok_or_else(|| HarnessError::Workspace("search_files requires 'pattern'".into()))?;
        if pattern.is_empty() {
            return Err(HarnessError::Workspace(
                "search_files requires non-empty 'pattern'".into(),
            ));
        }
        let raw = parse_optional_path(args, "search_files")?;
        let base = self.jail.resolve_existing(raw)?;
        let mut writer = OuterJsonBoundedWriter::new(MAX_SEARCH_ENCODED_BYTES - 2);
        writer.write_bytes(b"{\"matches\":[")?;
        let mut stats = SearchStats::default();
        self.search_walk(&base, pattern, 0, &mut writer, &mut stats)?;
        writer.set_limit(MAX_SEARCH_ENCODED_BYTES);
        if stats.hit_match_limit
            || stats.hit_file_limit
            || stats.hit_dir_entry_limit
            || stats.skipped_files > 0
            || stats.skipped_non_utf8_paths > 0
        {
            writer.write_bytes(b"],\"incomplete\":")?;
            let meta = SearchIncomplete {
                matches: stats.match_count,
                files_scanned: stats.scanned_files,
                hit_match_limit: stats.hit_match_limit,
                hit_file_limit: stats.hit_file_limit,
                hit_dir_entry_limit: stats.hit_dir_entry_limit,
                skipped_files: stats.skipped_files,
                skipped_non_utf8_paths: stats.skipped_non_utf8_paths,
                excluded_dirs_skipped: stats.skipped_excluded_dirs,
            };
            serialize_bounded(&mut writer, &meta)?;
            writer.write_bytes(b"}")?;
        } else if stats.skipped_excluded_dirs > 0 {
            writer.write_bytes(b"],\"scope_note\":")?;
            let note = SearchScopeNote {
                excluded_dirs_skipped: stats.skipped_excluded_dirs,
                excluded_dirs: [".git", "target"],
            };
            serialize_bounded(&mut writer, &note)?;
            writer.write_bytes(b"}")?;
        } else {
            writer.write_bytes(b"]}")?;
        }
        writer.into_string()
    }

    fn search_walk(
        &self,
        dir: &Path,
        pattern: &str,
        depth: usize,
        writer: &mut OuterJsonBoundedWriter,
        stats: &mut SearchStats,
    ) -> Result<()> {
        if depth > MAX_SEARCH_DEPTH
            || stats.hit_match_limit
            || stats.hit_file_limit
            || stats.hit_dir_entry_limit
        {
            if depth > MAX_SEARCH_DEPTH {
                stats.hit_dir_entry_limit = true;
            }
            return Ok(());
        }
        let mut entries = Vec::new();
        for item in fs::read_dir(dir)? {
            let Ok(entry) = item else {
                stats.skipped_files += 1;
                continue;
            };
            if entries.len() >= MAX_SEARCH_DIR_ENTRIES {
                stats.hit_dir_entry_limit = true;
                return Ok(());
            }
            entries.push(entry);
        }
        entries.sort_by_key(|e| e.file_name());
        for entry in entries {
            if stats.hit_match_limit || stats.hit_file_limit || stats.hit_dir_entry_limit {
                break;
            }
            let Ok(ft) = entry.file_type() else {
                stats.skipped_files += 1;
                continue;
            };
            if ft.is_symlink() {
                stats.skipped_files += 1;
                continue;
            }
            let name = entry.file_name();
            let Some(name_str) = name.to_str() else {
                stats.skipped_non_utf8_paths += 1;
                continue;
            };
            let path = entry.path();
            if ft.is_dir() {
                if name_str == ".git" || name_str == "target" {
                    stats.skipped_excluded_dirs += 1;
                    continue;
                }
                self.search_walk(&path, pattern, depth + 1, writer, stats)?;
            } else if ft.is_file() {
                if stats.scanned_files >= MAX_SEARCH_FILES {
                    stats.hit_file_limit = true;
                    break;
                }
                stats.scanned_files += 1;
                let rel = path.strip_prefix(&self.jail.root).unwrap_or(&path);
                let Some(rel_str) = rel.to_str() else {
                    stats.skipped_non_utf8_paths += 1;
                    continue;
                };
                let Ok(meta) = entry.metadata() else {
                    stats.skipped_files += 1;
                    continue;
                };
                if !meta.is_file() || meta.len() > MAX_FILE_READ_BYTES {
                    stats.skipped_files += 1;
                    continue;
                }
                let Ok(text) = read_bounded_utf8_file(&path, MAX_FILE_READ_BYTES) else {
                    stats.skipped_files += 1;
                    continue;
                };
                if pattern.contains(['\n', '\r']) {
                    let mut search_from = 0usize;
                    let mut cur_pos = 0usize;
                    let mut cur_line = 1usize;
                    let mut last_reported_line = 0usize;
                    while let Some(rel_idx) = text[search_from..].find(pattern) {
                        let byte_idx = search_from + rel_idx;
                        cur_line += text[cur_pos..byte_idx]
                            .bytes()
                            .filter(|&b| b == b'\n')
                            .count();
                        cur_pos = byte_idx;
                        if cur_line != last_reported_line {
                            let line_start = text[..byte_idx].rfind('\n').map_or(0, |p| p + 1);
                            let line_text = match text[line_start..].find('\n') {
                                Some(rel_end) => {
                                    let raw_line = &text[line_start..line_start + rel_end];
                                    raw_line.strip_suffix('\r').unwrap_or(raw_line)
                                }
                                None => &text[line_start..],
                            };
                            if !append_search_match(writer, stats, rel_str, cur_line, line_text)? {
                                stats.hit_match_limit = true;
                                return Ok(());
                            }
                            last_reported_line = cur_line;
                        }
                        match text[byte_idx..].find('\n') {
                            Some(nl_rel) => search_from = byte_idx + nl_rel + 1,
                            None => break,
                        }
                    }
                } else {
                    for (idx, line) in text.lines().enumerate() {
                        if line.contains(pattern)
                            && !append_search_match(writer, stats, rel_str, idx + 1, line)?
                        {
                            stats.hit_match_limit = true;
                            return Ok(());
                        }
                    }
                }
            }
        }
        Ok(())
    }

    async fn tool_run_command(&self, args: &Value) -> Result<String> {
        if !self.allow_shell {
            return Err(HarnessError::Workspace("shell_tool_disabled".into()));
        }
        let (command, timeout_secs) = parse_run_command_args(args)?;
        let deadline = tokio::time::Instant::now() + Duration::from_secs(timeout_secs);

        let _lock = tokio::time::timeout_at(deadline, self.cmd_lock.lock())
            .await
            .map_err(|_| HarnessError::Workspace("command_timed_out".into()))?;
        let mut cmd = tokio::process::Command::new("/bin/sh");
        cmd.arg("-c")
            .arg(command)
            .current_dir(&self.jail.root)
            .stdin(Stdio::null())
            .stdout(Stdio::piped())
            .stderr(Stdio::piped())
            .kill_on_drop(true);
        #[cfg(unix)]
        cmd.process_group(0);
        for key in [
            "ANTHROPIC_API_KEY",
            "OPENAI_API_KEY",
            "GEMINI_API_KEY",
            "GOOGLE_API_KEY",
            "CLAUDE_CODE_OAUTH_TOKEN",
            "SYMBIOTIC_VAULT_KEY",
        ] {
            cmd.env_remove(key);
        }
        let mut child = cmd.spawn()?;
        let pid = child.id();
        let mut pg_guard = ProcessGroupGuard::new(pid);

        let stdout_pipe = child.stdout.take();
        let stderr_pipe = child.stderr.take();

        struct AbortOnDrop<T>(Option<tokio::task::JoinHandle<T>>);
        impl<T> AbortOnDrop<T> {
            async fn join(&mut self) -> Option<std::result::Result<T, tokio::task::JoinError>> {
                let res = match self.0.as_mut() {
                    Some(handle) => Some(handle.await),
                    None => None,
                };
                self.0 = None;
                res
            }
        }
        impl<T> Drop for AbortOnDrop<T> {
            fn drop(&mut self) {
                if let Some(handle) = self.0.take() {
                    handle.abort();
                }
            }
        }

        let mut stdout_guard = AbortOnDrop(Some(tokio::spawn(async move {
            let mut pipe = stdout_pipe;
            read_bounded_stream(&mut pipe, MAX_CMD_OUTPUT_BYTES).await
        })));
        let mut stderr_guard = AbortOnDrop(Some(tokio::spawn(async move {
            let mut pipe = stderr_pipe;
            read_bounded_stream(&mut pipe, MAX_CMD_OUTPUT_BYTES).await
        })));

        let wait_fut = async {
            #[cfg(unix)]
            let maybe_status = if let Some(raw_pid) = pid {
                wait_child_exited_no_reap(raw_pid).await?;
                None
            } else {
                Some(child.wait().await?)
            };
            #[cfg(not(unix))]
            let maybe_status = Some(child.wait().await?);

            // Kill any remaining processes in `-pgid` immediately on shell exit (closing
            // any inherited pipe FDs held by background children) BEFORE reaping `child`
            // so `pgid` cannot be recycled and background children never stall pipe EOF.
            pg_guard.kill_and_drain_before_reap().await;
            let status = match maybe_status {
                Some(status) => status,
                None => child.wait().await?,
            };
            let (stdout_res, stderr_res) = tokio::join!(stdout_guard.join(), stderr_guard.join());
            let (out_bytes, out_trunc) = stdout_res
                .ok_or_else(|| std::io::Error::other("stdout task missing"))?
                .map_err(|e| std::io::Error::other(format!("stdout join: {e}")))??;
            let (err_bytes, err_trunc) = stderr_res
                .ok_or_else(|| std::io::Error::other("stderr task missing"))?
                .map_err(|e| std::io::Error::other(format!("stderr join: {e}")))??;
            Ok::<_, std::io::Error>((status, out_bytes, out_trunc, err_bytes, err_trunc))
        };

        let result = tokio::time::timeout_at(deadline, wait_fut).await;
        match result {
            Ok(Ok((status, out_bytes, out_trunc, err_bytes, err_trunc))) => {
                let stdout = format_capped_utf8(&out_bytes, out_trunc);
                let stderr = format_capped_utf8(&err_bytes, err_trunc);
                let code = status.code().unwrap_or(-1);
                Ok(format!(
                    "exit_code={code}\n--- stdout ---\n{stdout}\n--- stderr ---\n{stderr}"
                ))
            }
            Ok(Err(e)) => {
                pg_guard.kill_and_drain_before_reap().await;
                let _ = tokio::time::timeout(Duration::from_secs(2), async {
                    let _ = tokio::join!(child.wait(), stdout_guard.join(), stderr_guard.join());
                })
                .await;
                Err(e.into())
            }
            Err(_) => {
                pg_guard.kill_and_drain_before_reap().await;
                let _ = tokio::time::timeout(Duration::from_secs(2), async {
                    let _ = tokio::join!(child.wait(), stdout_guard.join(), stderr_guard.join());
                })
                .await;
                Err(HarnessError::Workspace("command_timed_out".into()))
            }
        }
    }
}

/// Parse and validate `run_command` tool arguments without spawning a subprocess.
pub fn parse_run_command_args(args: &Value) -> Result<(&str, u64)> {
    let command = args
        .get("command")
        .and_then(Value::as_str)
        .ok_or_else(|| HarnessError::Workspace("run_command requires 'command'".into()))?;
    let timeout_secs = match args.get("timeout_secs") {
        None => DEFAULT_CMD_TIMEOUT_SECS,
        Some(raw) => {
            let secs = raw.as_u64().ok_or_else(|| {
                HarnessError::Workspace(format!(
                    "run_command 'timeout_secs' must be an integer between 1 and {MAX_CMD_TIMEOUT_SECS}"
                ))
            })?;
            if !(1..=MAX_CMD_TIMEOUT_SECS).contains(&secs) {
                return Err(HarnessError::Workspace(format!(
                    "run_command 'timeout_secs' must be between 1 and {MAX_CMD_TIMEOUT_SECS}"
                )));
            }
            secs
        }
    };
    Ok((command, timeout_secs))
}

#[derive(Debug)]
enum BoundedReadError {
    TooLarge,
    Io(std::io::Error),
    InvalidUtf8,
}

fn read_bounded_utf8_from<R: Read>(
    reader: R,
    max_bytes: u64,
) -> std::result::Result<String, BoundedReadError> {
    let cap = usize::try_from(max_bytes)
        .unwrap_or(usize::MAX)
        .min(64 * 1024);
    let mut buf = Vec::with_capacity(cap);
    reader
        .take(max_bytes.saturating_add(1))
        .read_to_end(&mut buf)
        .map_err(BoundedReadError::Io)?;
    if (buf.len() as u64) > max_bytes {
        return Err(BoundedReadError::TooLarge);
    }
    String::from_utf8(buf).map_err(|_| BoundedReadError::InvalidUtf8)
}

fn read_bounded_utf8_file(
    path: &Path,
    max_bytes: u64,
) -> std::result::Result<String, BoundedReadError> {
    let file = fs::File::open(path).map_err(BoundedReadError::Io)?;
    read_bounded_utf8_from(file, max_bytes)
}

#[allow(dead_code)]
fn read_workspace_utf8_file(path: &Path, raw: &str, max_bytes: u64) -> Result<String> {
    read_bounded_utf8_file(path, max_bytes).map_err(|err| match err {
        BoundedReadError::TooLarge => HarnessError::Workspace(format!("file_too_large: {raw}")),
        BoundedReadError::Io(io_err) => HarnessError::Io(io_err),
        BoundedReadError::InvalidUtf8 => HarnessError::Io(std::io::Error::new(
            std::io::ErrorKind::InvalidData,
            "stream did not contain valid UTF-8",
        )),
    })
}

static ATOMIC_WRITE_SEQ: AtomicU64 = AtomicU64::new(0);

fn parse_optional_path<'a>(args: &'a Value, tool: &str) -> Result<&'a str> {
    match args.get("path") {
        None => Ok("."),
        Some(Value::String(s)) => Ok(s.as_str()),
        Some(_) => Err(HarnessError::Workspace(format!(
            "{tool} 'path' must be a string"
        ))),
    }
}

fn parse_positive_line_bound(args: &Value, key: &str) -> Result<Option<usize>> {
    match args.get(key) {
        None => Ok(None),
        Some(raw) => {
            let n = raw.as_u64().ok_or_else(|| {
                HarnessError::Workspace(format!(
                    "read_file '{key}' must be a positive integer (>= 1)"
                ))
            })?;
            if n == 0 {
                return Err(HarnessError::Workspace(format!(
                    "read_file '{key}' must be a positive integer (>= 1)"
                )));
            }
            let bound = usize::try_from(n).map_err(|_| {
                HarnessError::Workspace(format!("read_file '{key}' exceeds supported usize range"))
            })?;
            Ok(Some(bound))
        }
    }
}

#[derive(Default)]
struct SearchStats {
    scanned_files: usize,
    match_count: usize,
    hit_match_limit: bool,
    hit_file_limit: bool,
    hit_dir_entry_limit: bool,
    skipped_files: usize,
    skipped_non_utf8_paths: usize,
    skipped_excluded_dirs: usize,
}

#[derive(Serialize)]
struct SearchMatch<'a> {
    path: &'a str,
    line: usize,
    text: &'a str,
}

#[derive(Serialize)]
struct SearchIncomplete {
    matches: usize,
    files_scanned: usize,
    hit_match_limit: bool,
    hit_file_limit: bool,
    hit_dir_entry_limit: bool,
    skipped_files: usize,
    skipped_non_utf8_paths: usize,
    excluded_dirs_skipped: usize,
}

#[derive(Serialize)]
struct SearchScopeNote {
    excluded_dirs_skipped: usize,
    excluded_dirs: [&'static str; 2],
}

fn json_escaped_bytes(bytes: &[u8]) -> usize {
    let mut len = 0usize;
    for &b in bytes {
        len += match b {
            b'"' | b'\\' | 0x08 | 0x0c | b'\n' | b'\r' | b'\t' => 2,
            0x00..=0x1f => 6,
            _ => 1,
        };
    }
    len
}

fn json_escaped_len(s: &str) -> usize {
    json_escaped_bytes(s.as_bytes())
}

struct OuterJsonBoundedWriter {
    buf: Vec<u8>,
    encoded_bytes: usize,
    limit: usize,
}

impl OuterJsonBoundedWriter {
    fn new(limit: usize) -> Self {
        Self {
            buf: Vec::new(),
            encoded_bytes: 0,
            limit,
        }
    }

    fn set_limit(&mut self, limit: usize) {
        self.limit = limit;
    }

    fn write_bytes(&mut self, data: &[u8]) -> Result<()> {
        self.write_all(data).map_err(|err| {
            if err.kind() == std::io::ErrorKind::WriteZero {
                HarnessError::ResponseTooLarge
            } else {
                HarnessError::Io(err)
            }
        })
    }

    fn into_string(self) -> Result<String> {
        String::from_utf8(self.buf)
            .map_err(|e| HarnessError::Protocol(format!("invalid_search_utf8: {e}")))
    }
}

impl std::io::Write for OuterJsonBoundedWriter {
    fn write(&mut self, data: &[u8]) -> std::io::Result<usize> {
        let add_encoded = json_escaped_bytes(data);
        let Some(next_encoded) = self.encoded_bytes.checked_add(add_encoded) else {
            return Err(std::io::Error::new(
                std::io::ErrorKind::WriteZero,
                "tool_response_too_large",
            ));
        };
        if next_encoded > self.limit {
            return Err(std::io::Error::new(
                std::io::ErrorKind::WriteZero,
                "tool_response_too_large",
            ));
        }
        let Some(required) = self.buf.len().checked_add(data.len()) else {
            return Err(std::io::Error::new(
                std::io::ErrorKind::WriteZero,
                "tool_response_too_large",
            ));
        };
        if required > self.buf.capacity() {
            let doubled = self.buf.capacity().saturating_mul(2).max(64);
            let target = doubled.max(required).min(self.limit);
            self.buf.reserve_exact(target - self.buf.len());
        }
        self.buf.extend_from_slice(data);
        self.encoded_bytes = next_encoded;
        Ok(data.len())
    }

    fn flush(&mut self) -> std::io::Result<()> {
        Ok(())
    }
}

fn serialize_bounded<T: Serialize + ?Sized>(
    writer: &mut OuterJsonBoundedWriter,
    value: &T,
) -> Result<()> {
    serde_json::to_writer(writer, value).map_err(|err| {
        if err.io_error_kind() == Some(std::io::ErrorKind::WriteZero) {
            HarnessError::ResponseTooLarge
        } else {
            HarnessError::Json(err)
        }
    })
}

fn append_search_match(
    writer: &mut OuterJsonBoundedWriter,
    stats: &mut SearchStats,
    rel_str: &str,
    line_no: usize,
    line_text: &str,
) -> Result<bool> {
    if stats.match_count >= MAX_SEARCH_MATCHES {
        return Ok(false);
    }
    if stats.match_count > 0 {
        writer.write_bytes(b",")?;
    }
    serialize_bounded(
        writer,
        &SearchMatch {
            path: rel_str,
            line: line_no,
            text: line_text,
        },
    )?;
    stats.match_count += 1;
    Ok(true)
}

#[cfg(unix)]
async fn wait_child_exited_no_reap(pid: u32) -> std::io::Result<()> {
    let id = pid as libc::id_t;
    tokio::task::spawn_blocking(move || {
        loop {
            let mut info: libc::siginfo_t = unsafe { std::mem::zeroed() };
            // SAFETY: `info` is valid writable storage for `siginfo_t`; `WEXITED | WNOWAIT`
            // waits for child `pid` to exit without reaping it so its PGID cannot be recycled
            // before `ProcessGroupGuard::kill_now` signals `-pgid`.
            let rc =
                unsafe { libc::waitid(libc::P_PID, id, &mut info, libc::WEXITED | libc::WNOWAIT) };
            if rc == 0 {
                return Ok(());
            }
            let err = std::io::Error::last_os_error();
            if err.raw_os_error() == Some(libc::EINTR) {
                continue;
            }
            return Err(err);
        }
    })
    .await
    .map_err(|e| std::io::Error::other(format!("waitid task failed: {e}")))?
}

struct ProcessGroupGuard {
    pid: Option<u32>,
}

impl ProcessGroupGuard {
    fn new(pid: Option<u32>) -> Self {
        Self { pid }
    }

    fn kill_now(&mut self) {
        #[cfg(unix)]
        if let Some(pid) = self.pid.take()
            && let Ok(pgid) = i32::try_from(pid)
            && pgid > 0
        {
            // SAFETY: `pgid` came from a child spawned with `process_group(0)` that has
            // not yet been reaped (`waitid(..., WNOWAIT)` leaves it un-reaped until after
            // this call), so sending `SIGKILL` to `-pgid` kills its process group cleanly.
            unsafe {
                libc::kill(-pgid, libc::SIGKILL);
            }
        }
    }

    async fn kill_and_drain_before_reap(&mut self) {
        #[cfg(all(unix, not(target_os = "linux")))]
        {
            if let Some(pid) = self.pid.take()
                && let Ok(pgid) = i32::try_from(pid)
                && pgid > 0
            {
                let mut saw_live = false;
                let deadline = tokio::time::Instant::now() + Duration::from_millis(500);
                while tokio::time::Instant::now() < deadline {
                    // SAFETY: `pgid` came from a child spawned with `process_group(0)` that has
                    // not yet been reaped (`waitid(..., WNOWAIT)` keeps it un-reaped until this
                    // method returns), so `pgid` cannot be recycled during this drain loop.
                    let rc = unsafe { libc::kill(-pgid, libc::SIGKILL) };
                    if rc == 0 {
                        saw_live = true;
                        tokio::time::sleep(Duration::from_millis(5)).await;
                    } else if saw_live {
                        // Brief grace check in case a descendant was mid-fork (`SIDL`) on XNU/BSD.
                        tokio::time::sleep(Duration::from_millis(10)).await;
                        if unsafe { libc::kill(-pgid, libc::SIGKILL) } == 0 {
                            continue;
                        }
                        break;
                    } else {
                        break;
                    }
                }
            }
        }
        #[cfg(not(all(unix, not(target_os = "linux"))))]
        self.kill_now();
    }
}

impl Drop for ProcessGroupGuard {
    fn drop(&mut self) {
        self.kill_now();
    }
}

async fn read_bounded_stream<R: tokio::io::AsyncRead + Unpin>(
    pipe: &mut Option<R>,
    limit: usize,
) -> std::io::Result<(Vec<u8>, bool)> {
    let Some(pipe) = pipe.as_mut() else {
        return Ok((Vec::new(), false));
    };
    let mut kept = Vec::new();
    let mut truncated = false;
    let mut scratch = [0u8; 8192];
    loop {
        let n = pipe.read(&mut scratch).await?;
        if n == 0 {
            break;
        }
        if kept.len() < limit {
            let take = (limit - kept.len()).min(n);
            kept.extend_from_slice(&scratch[..take]);
            if take < n {
                truncated = true;
            }
        } else {
            truncated = true;
        }
    }
    Ok((kept, truncated))
}

fn format_capped_utf8(bytes: &[u8], truncated: bool) -> String {
    let mut text = String::from_utf8_lossy(bytes).into_owned();
    if truncated {
        text.push_str("\n...[truncated]");
    }
    text
}

fn tool_definitions(allow_shell: bool) -> Value {
    let mut tools = vec![
        json!({
            "name": "read_file",
            "description": "Read a file inside the worker workspace.",
            "inputSchema": {
                "type": "object",
                "properties": {
                    "path": { "type": "string" },
                    "start_line": { "type": "integer", "minimum": 1 },
                    "end_line": { "type": "integer", "minimum": 1 }
                },
                "required": ["path"]
            }
        }),
        json!({
            "name": "write_file",
            "description": "Write or create a file inside the worker workspace.",
            "inputSchema": {
                "type": "object",
                "properties": {
                    "path": { "type": "string" },
                    "content": { "type": "string" }
                },
                "required": ["path", "content"]
            }
        }),
        json!({
            "name": "edit_file",
            "description": "Replace a unique target snippet inside a workspace file.",
            "inputSchema": {
                "type": "object",
                "properties": {
                    "path": { "type": "string" },
                    "target": { "type": "string" },
                    "replacement": { "type": "string" }
                },
                "required": ["path", "target", "replacement"]
            }
        }),
        json!({
            "name": "list_dir",
            "description": "List UTF-8 entries in a directory inside the workspace as a JSON array of strings (directories end with '/'; rejects non-UTF-8 entry names with `non_utf8_filename`).",
            "inputSchema": {
                "type": "object",
                "properties": {
                    "path": { "type": "string" }
                }
            }
        }),
        json!({
            "name": "search_files",
            "description": "Search workspace text files for an exact single-line or overlapping multiline literal substring pattern, returning a JSON object {\"matches\":[{\"path\",\"line\",\"text\"},...]} (plus optional \"incomplete\" or \"scope_note\" metadata). Non-UTF-8 paths are skipped and reported via `incomplete.skipped_non_utf8_paths`; recursive discovery skips `.git/` and `target/` directories (while still searching regular files of those names), whereas an explicit `path` selection searches the chosen directory or subtree directly.",
            "inputSchema": {
                "type": "object",
                "properties": {
                    "pattern": { "type": "string" },
                    "path": { "type": "string" }
                },
                "required": ["pattern"]
            }
        }),
    ];
    if allow_shell {
        tools.push(json!({
            "name": "run_command",
            "description": "Run a shell command inside the workspace root.",
            "inputSchema": {
                "type": "object",
                "properties": {
                    "command": { "type": "string" },
                    "timeout_secs": { "type": "integer", "minimum": 1, "maximum": 120 }
                },
                "required": ["command"]
            }
        }));
    }
    Value::Array(tools)
}

/// Exit code returned by `symbiotic-harness run --mode native` when a local or gateway
/// error occurs before or during invocation (distinct from normal program exit codes
/// `0..=124` and signal codes `128 + signal`).
pub const NATIVE_GATEWAY_ERROR_EXIT_CODE: u8 = 125;

/// Final invocation result returned to the harness caller.
#[derive(Clone, Debug, Serialize, Deserialize)]
pub struct HarnessResult {
    pub run_id: String,
    pub family: String,
    pub account_id: String,
    pub driver: String,
    pub status: String,
    pub response: String,
    pub structured_output: Option<Value>,
    pub usage: UsageReport,
}

/// Final child process exit result returned by `HarnessClient::invoke_native`.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct NativeExitStatus {
    pub run_id: String,
    pub family: String,
    pub account_id: String,
    pub driver: String,
    pub code: Option<i32>,
    pub signal: Option<i32>,
}

impl NativeExitStatus {
    /// Convert the child exit status into a process exit byte: normal exit code as-is,
    /// or `128 + signal` when a signal ended the program.
    pub fn process_exit_code(&self) -> u8 {
        if let Some(code) = self.code {
            u8::try_from(code).unwrap_or((code & 0xff) as u8)
        } else if let Some(sig) = self.signal {
            u8::try_from(128i32.saturating_add(sig)).unwrap_or(1)
        } else {
            1
        }
    }
}

/// Client connecting from a worker sandbox over HTTP/2 `h2c` to `harness.sock` or `cli.sock`.
pub struct HarnessClient;

struct BoundedVecWriter {
    buf: Vec<u8>,
    limit: usize,
}

impl BoundedVecWriter {
    fn reserve_bounded(&mut self, additional: usize) -> std::io::Result<()> {
        let Some(required) = self.buf.len().checked_add(additional) else {
            return Err(std::io::Error::new(
                std::io::ErrorKind::WriteZero,
                "frame_limit_exceeded",
            ));
        };
        if required > self.limit {
            return Err(std::io::Error::new(
                std::io::ErrorKind::WriteZero,
                "frame_limit_exceeded",
            ));
        }
        let cap_bound = self.limit.saturating_add(1);
        if required > self.buf.capacity() {
            let doubled = self.buf.capacity().saturating_mul(2).max(64);
            let target = doubled.max(required).min(cap_bound);
            self.buf.reserve_exact(target - self.buf.len());
        }
        Ok(())
    }

    fn push_newline(&mut self) {
        if self.buf.capacity() == self.buf.len() {
            self.buf.reserve_exact(1);
        }
        self.buf.push(b'\n');
    }
}

impl std::io::Write for BoundedVecWriter {
    fn write(&mut self, data: &[u8]) -> std::io::Result<usize> {
        self.reserve_bounded(data.len())?;
        self.buf.extend_from_slice(data);
        Ok(data.len())
    }

    fn flush(&mut self) -> std::io::Result<()> {
        Ok(())
    }
}

/// Serialize a frame once into an NDJSON line (with trailing `\n`), stopping before
/// exceeding `MAX_NDJSON_FRAME_BYTES` (excluding `\n`) without allocating past the bound.
#[doc(hidden)]
pub fn encode_ndjson_line<T: serde::Serialize + ?Sized>(frame: &T) -> Result<Bytes> {
    let mut writer = BoundedVecWriter {
        buf: Vec::new(),
        limit: MAX_NDJSON_FRAME_BYTES,
    };
    serde_json::to_writer(&mut writer, frame).map_err(|err| {
        if err.io_error_kind() == Some(std::io::ErrorKind::WriteZero) {
            HarnessError::InvalidInput(format!(
                "encoded frame exceeds {} MiB limit",
                MAX_NDJSON_FRAME_BYTES / (1024 * 1024)
            ))
        } else {
            HarnessError::Json(err)
        }
    })?;
    writer.push_newline();
    Ok(Bytes::from(writer.buf))
}

/// An open call: the gateway's answer, and the sender for further frames of the caller.
struct OpenCall {
    tx: mpsc::Sender<Bytes>,
    reader: NdjsonReader,
    connection: tokio::task::JoinHandle<hyper::Result<()>>,
}

impl OpenCall {
    async fn start(
        socket_path: &Path,
        run_id_header: Option<&str>,
        invoke_line: Bytes,
        cancel: std::pin::Pin<&mut impl std::future::Future<Output = ()>>,
    ) -> Result<Self> {
        let stream = UnixStream::connect(socket_path).await.map_err(|e| {
            HarnessError::Protocol(format!("connect {}: {e}", socket_path.display()))
        })?;
        let (mut sender, conn) =
            hyper::client::conn::http2::handshake(TokioExecutor::new(), TokioIo::new(stream))
                .await
                .map_err(|e| HarnessError::Protocol(format!("h2c handshake failed: {e}")))?;
        let connection = tokio::spawn(conn);

        let (tx, mut rx) = mpsc::channel::<Bytes>(64);
        let body_stream = poll_fn(move |cx| match rx.poll_recv(cx) {
            std::task::Poll::Ready(Some(line)) => {
                std::task::Poll::Ready(Some(Ok::<_, std::io::Error>(Frame::data(line))))
            }
            std::task::Poll::Ready(None) => std::task::Poll::Ready(None),
            std::task::Poll::Pending => std::task::Poll::Pending,
        });

        let mut builder = Request::builder()
            .method(Method::POST)
            .uri(protocol::ROUTE)
            .header(header::HOST, "localhost")
            .header("content-type", "application/x-ndjson");
        if let Some(run) = run_id_header {
            builder = builder.header(protocol::RUN, run);
        }
        let http_req = builder
            .body(StreamBody::new(body_stream))
            .map_err(|e| HarnessError::Protocol(format!("build_request: {e}")))?;

        tx.send(invoke_line)
            .await
            .map_err(|_| HarnessError::Protocol("send_invoke_failed".into()))?;

        let response = tokio::select! {
            biased;
            () = cancel => Err(HarnessError::Protocol("cancelled".into())),
            res = sender.send_request(http_req) => {
                res.map_err(|e| HarnessError::Protocol(format!("send_request_failed: {e}")))
            }
        };
        let response = match response {
            Ok(response) => response,
            Err(err) => {
                connection.abort();
                return Err(err);
            }
        };
        if response.status() != StatusCode::OK {
            let reason = response
                .headers()
                .get(protocol::ERROR)
                .and_then(|v| v.to_str().ok())
                .unwrap_or("harness_rejected")
                .to_string();
            connection.abort();
            return Err(HarnessError::Protocol(format!(
                "http {}: {reason}",
                response.status()
            )));
        }
        Ok(Self {
            tx,
            reader: NdjsonReader::new(response.into_body(), MAX_NDJSON_FRAME_BYTES),
            connection,
        })
    }

    async fn end(self) {
        drop(self.tx);
        self.connection.abort();
        let _ = self.connection.await;
    }
}

/// Answers the tool requests of one call from the worker's folder.
struct ToolAnswers {
    server: WorkerMcpServer,
    tx: mpsc::Sender<Bytes>,
    places: Arc<Semaphore>,
    running: tokio::task::JoinSet<()>,
}

impl ToolAnswers {
    fn new(server: WorkerMcpServer, tx: mpsc::Sender<Bytes>) -> Self {
        Self {
            server,
            tx,
            places: Arc::new(Semaphore::new(MAX_CONCURRENT_MCP_TASKS)),
            running: tokio::task::JoinSet::new(),
        }
    }

    fn start(&mut self, id: String, body: Value) {
        while self.running.try_join_next().is_some() {}
        let Ok(place) = self.places.clone().try_acquire_owned() else {
            let rpc_id = match body.get("id") {
                Some(Value::Number(n)) => Value::Number(n.clone()),
                Some(Value::String(s)) if s.len() <= 256 => Value::String(s.clone()),
                _ => Value::Null,
            };
            drop(body);
            let overload = json!({
                "jsonrpc": "2.0",
                "id": rpc_id,
                "error": {
                    "code": -32000,
                    "message": "worker_too_many_pending_mcp_calls"
                }
            });
            if let Ok(line) = encode_ndjson_line(&ClientFrame::McpResponse {
                id,
                status: 429,
                body: overload,
            }) {
                let _ = self.tx.try_send(line);
            }
            return;
        };
        let server = self.server.clone();
        let tx = self.tx.clone();
        self.running.spawn(async move {
            let _place = place;
            let rpc_id = body.get("id").cloned();
            let (status, resp_body) = server.handle_rpc(&body).await;
            let line = match encode_ndjson_line(&ClientFrame::McpResponse {
                id: id.clone(),
                status,
                body: resp_body,
            }) {
                Ok(bytes) => bytes,
                Err(_) => {
                    let fallback = json!({
                        "jsonrpc": "2.0",
                        "id": rpc_id.unwrap_or(Value::Null),
                        "error": {
                            "code": -32000,
                            "message": "tool_response_too_large"
                        }
                    });
                    let Ok(bytes) = encode_ndjson_line(&ClientFrame::McpResponse {
                        id,
                        status: 200,
                        body: fallback,
                    }) else {
                        return;
                    };
                    bytes
                }
            };
            let _ = tx.send(line).await;
        });
    }

    /// End every running tool, also a shell command and its children.
    async fn stop(mut self) {
        self.running.abort_all();
        while self.running.join_next().await.is_some() {}
    }
}

impl HarnessClient {
    /// Execute one invocation end-to-end with file-only workspace tools (`allow_shell = false`).
    pub async fn invoke(
        socket_path: &Path,
        workspace_root: &Path,
        run_id_header: Option<&str>,
        request: InvokeRequest,
    ) -> Result<HarnessResult> {
        Self::invoke_with_shell(socket_path, workspace_root, run_id_header, false, request).await
    }

    /// Execute one invocation end-to-end, optionally enabling the `run_command` shell tool.
    pub async fn invoke_with_shell(
        socket_path: &Path,
        workspace_root: &Path,
        run_id_header: Option<&str>,
        allow_shell: bool,
        request: InvokeRequest,
    ) -> Result<HarnessResult> {
        Self::invoke_with_shell_until(
            socket_path,
            workspace_root,
            run_id_header,
            allow_shell,
            request,
            std::future::pending(),
        )
        .await
    }

    /// Execute one invocation end-to-end, cancelling active worker tasks and killing spawned
    /// shell process groups before returning if `cancel` completes.
    pub async fn invoke_with_shell_until<F: std::future::Future<Output = ()>>(
        socket_path: &Path,
        workspace_root: &Path,
        run_id_header: Option<&str>,
        allow_shell: bool,
        mut request: InvokeRequest,
        cancel: F,
    ) -> Result<HarnessResult> {
        if request.mode == Mode::Native {
            return Err(HarnessError::InvalidInput(
                "native mode requires HarnessClient::invoke_native".into(),
            ));
        }
        if request.mcp_tools.is_empty() && request.mode == Mode::McpBridge {
            request.mcp_tools = WorkerMcpServer::tool_names_for(allow_shell);
        }
        request.validate()?;
        let invoke_line = encode_ndjson_line(&ClientFrame::Invoke(request))?;
        let jail = WorkspaceJail::new(workspace_root)?;
        let mcp_server = WorkerMcpServer::with_shell(jail, allow_shell);

        tokio::pin!(cancel);
        let mut open =
            OpenCall::start(socket_path, run_id_header, invoke_line, cancel.as_mut()).await?;
        let mut run_id = run_id_header.unwrap_or("unknown").to_string();
        let mut family = String::new();
        let mut account_id = String::new();
        let mut driver = String::new();
        let mut answers = ToolAnswers::new(mcp_server, open.tx.clone());

        let final_outcome = loop {
            let next_line = tokio::select! {
                biased;
                _ = &mut cancel => {
                    break Err(HarnessError::Protocol("cancelled".into()));
                }
                line = open.reader.next_line() => match line {
                    Ok(line) => line,
                    Err(err) => break Err(err),
                },
            };
            let Some(line) = next_line else {
                break Err(HarnessError::Protocol(
                    "stream_closed_before_completed".into(),
                ));
            };
            let frame: ServerFrame = match serde_json::from_str(&line) {
                Ok(frame) => frame,
                Err(err) => break Err(HarnessError::Json(err)),
            };
            match frame {
                ServerFrame::Started {
                    run_id: r,
                    family: f,
                    account_id: a,
                    driver: d,
                } => {
                    run_id = r;
                    family = f;
                    account_id = a;
                    driver = d;
                }
                ServerFrame::McpRequest { id, body } => answers.start(id, body),
                ServerFrame::Completed {
                    status,
                    response,
                    structured_output,
                    usage,
                } => {
                    break Ok(HarnessResult {
                        run_id,
                        family,
                        account_id,
                        driver,
                        status,
                        response,
                        structured_output,
                        usage,
                    });
                }
                ServerFrame::Error { code, message } => {
                    break Err(HarnessError::Remote(format!("{code}: {message}")));
                }
                ServerFrame::Waiting { .. }
                | ServerFrame::TextDelta { .. }
                | ServerFrame::ToolEvent { .. }
                | ServerFrame::Usage(_) => {}
                ServerFrame::Stdout { .. }
                | ServerFrame::Stderr { .. }
                | ServerFrame::Exit { .. } => {
                    break Err(HarnessError::Protocol("unexpected_native_frame".into()));
                }
            }
        };

        answers.stop().await;
        open.end().await;
        final_outcome
    }

    /// Execute a `Mode::Native` invocation without worker tools, forwarding raw stdout and stderr
    /// chunks byte-for-byte to `stdout` and `stderr` as they arrive.
    pub async fn invoke_native<WOut, WErr>(
        socket_path: &Path,
        run_id_header: Option<&str>,
        request: InvokeRequest,
        stdout: WOut,
        stderr: WErr,
    ) -> Result<NativeExitStatus>
    where
        WOut: Write,
        WErr: Write,
    {
        Self::invoke_native_until(
            socket_path,
            run_id_header,
            request,
            None,
            stdout,
            stderr,
            std::future::pending(),
        )
        .await
    }

    /// Execute a `Mode::Native` invocation, cancelling the remote program if `cancel`
    /// completes before `ServerFrame::Exit`. The remote program gets the tools of `worker`.
    pub async fn invoke_native_until<WOut, WErr, F>(
        socket_path: &Path,
        run_id_header: Option<&str>,
        mut request: InvokeRequest,
        worker: Option<WorkerMcpServer>,
        mut stdout: WOut,
        mut stderr: WErr,
        cancel: F,
    ) -> Result<NativeExitStatus>
    where
        WOut: Write,
        WErr: Write,
        F: std::future::Future<Output = ()>,
    {
        if request.mode != Mode::Native {
            return Err(HarnessError::InvalidInput(
                "invoke_native requires mode=native".into(),
            ));
        }
        request.mcp_tools = worker.as_ref().map_or_else(Vec::new, |worker| {
            WorkerMcpServer::tool_names_for(worker.allow_shell)
        });
        request.validate()?;
        let invoke_line = encode_ndjson_line(&ClientFrame::Invoke(request))?;

        tokio::pin!(cancel);
        let mut open =
            OpenCall::start(socket_path, run_id_header, invoke_line, cancel.as_mut()).await?;
        let mut run_id = run_id_header.unwrap_or("unknown").to_string();
        let mut family = String::new();
        let mut account_id = String::new();
        let mut driver = String::new();
        let mut answers = worker.map(|worker| ToolAnswers::new(worker, open.tx.clone()));

        let final_outcome = loop {
            let next_line = tokio::select! {
                biased;
                _ = &mut cancel => {
                    if let Ok(cancel_line) = encode_ndjson_line(&ClientFrame::Cancel {}) {
                        let _ = open.tx.try_send(cancel_line);
                    }
                    break Err(HarnessError::Protocol("cancelled".into()));
                }
                line = open.reader.next_line() => match line {
                    Ok(line) => line,
                    Err(err) => break Err(err),
                },
            };
            let Some(line) = next_line else {
                break Err(HarnessError::Protocol("stream_closed_before_exit".into()));
            };
            let frame: ServerFrame = match serde_json::from_str(&line) {
                Ok(frame) => frame,
                Err(err) => break Err(HarnessError::Json(err)),
            };
            match frame {
                ServerFrame::Started {
                    run_id: r,
                    family: f,
                    account_id: a,
                    driver: d,
                } => {
                    run_id = r;
                    family = f;
                    account_id = a;
                    driver = d;
                }
                ServerFrame::Waiting { .. } => {}
                ServerFrame::Stdout { data } => {
                    if let Err(err) = stdout.write_all(&data).and_then(|()| stdout.flush()) {
                        break Err(HarnessError::Io(err));
                    }
                }
                ServerFrame::Stderr { data } => {
                    if let Err(err) = stderr.write_all(&data).and_then(|()| stderr.flush()) {
                        break Err(HarnessError::Io(err));
                    }
                }
                ServerFrame::Exit { code, signal } => {
                    let valid = match (code, signal) {
                        (Some(_), None) => true,
                        (None, Some(sig)) => (1..=127).contains(&sig),
                        _ => false,
                    };
                    if !valid {
                        break Err(HarnessError::Protocol("invalid_exit_frame".into()));
                    }
                    break Ok(NativeExitStatus {
                        run_id,
                        family,
                        account_id,
                        driver,
                        code,
                        signal,
                    });
                }
                ServerFrame::Error { code, message } => {
                    break Err(HarnessError::Remote(format!("{code}: {message}")));
                }
                ServerFrame::McpRequest { id, body } => match &mut answers {
                    Some(answers) => answers.start(id, body),
                    None => {
                        break Err(HarnessError::Protocol("tool_request_without_worker".into()));
                    }
                },
                ServerFrame::TextDelta { .. }
                | ServerFrame::ToolEvent { .. }
                | ServerFrame::Usage(_)
                | ServerFrame::Completed { .. } => {
                    break Err(HarnessError::Protocol(
                        "unexpected_frame_in_native_mode".into(),
                    ));
                }
            }
        };

        if let Some(answers) = answers {
            answers.stop().await;
        }
        open.end().await;
        final_outcome
    }
}

#[cfg(test)]
mod tests;
