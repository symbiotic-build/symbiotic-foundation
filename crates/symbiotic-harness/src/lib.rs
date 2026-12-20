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
    fs::{self, OpenOptions},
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
}

impl WorkspaceJail {
    /// Open a jail rooted at `root` (canonicalized at construction time).
    pub fn new(root: impl AsRef<Path>) -> Result<Self> {
        let canon = fs::canonicalize(root.as_ref())
            .map_err(|e| HarnessError::Workspace(format!("workspace_root_invalid: {e}")))?;
        if !canon.is_dir() {
            return Err(HarnessError::Workspace(
                "workspace_root_not_directory".into(),
            ));
        }
        Ok(Self { root: canon })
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

    fn join_checked(&self, raw: &str) -> Result<PathBuf> {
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
        if p.is_absolute() {
            let canon_or_lex = if p.exists() {
                fs::canonicalize(p).unwrap_or_else(|_| p.to_path_buf())
            } else {
                p.to_path_buf()
            };
            if !canon_or_lex.starts_with(&self.root) {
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
        let path = self.jail.resolve_existing(raw)?;
        let meta = fs::metadata(&path)?;
        if !meta.is_file() {
            return Err(HarnessError::Workspace(format!("not_a_file: {raw}")));
        }
        if meta.len() > MAX_FILE_READ_BYTES {
            return Err(HarnessError::Workspace(format!("file_too_large: {raw}")));
        }
        let content = read_workspace_utf8_file(&path, raw, MAX_FILE_READ_BYTES)?;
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
        let path = self.jail.resolve_for_write(raw)?;
        let len = content.len();
        let write_bytes = content.as_bytes().to_vec();
        tokio::task::spawn_blocking(move || -> Result<()> {
            if let Some(parent) = path.parent() {
                fs::create_dir_all(parent)?;
            }
            write_file_atomically(&path, &write_bytes)
        })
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
        let path = self.jail.resolve_existing(raw)?;
        let read_path = path.clone();
        let raw_name = raw.to_string();
        let content = tokio::task::spawn_blocking(move || -> Result<String> {
            let meta = fs::metadata(&read_path)?;
            if !meta.is_file() {
                return Err(HarnessError::Workspace(format!("not_a_file: {raw_name}")));
            }
            if meta.len() > MAX_FILE_READ_BYTES {
                return Err(HarnessError::Workspace(format!(
                    "file_too_large: {raw_name}"
                )));
            }
            read_workspace_utf8_file(&read_path, &raw_name, MAX_FILE_READ_BYTES)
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
        tokio::task::spawn_blocking(move || write_file_atomically(&path, &write_bytes))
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
        self.search_walk(&base, pattern, &mut writer, &mut stats)?;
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
        writer: &mut OuterJsonBoundedWriter,
        stats: &mut SearchStats,
    ) -> Result<()> {
        if stats.hit_match_limit || stats.hit_file_limit || stats.hit_dir_entry_limit {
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
                self.search_walk(&path, pattern, writer, stats)?;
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

fn write_file_atomically(path: &Path, bytes: &[u8]) -> Result<()> {
    struct TempCleanup(Option<PathBuf>);
    impl Drop for TempCleanup {
        fn drop(&mut self) {
            if let Some(tmp) = self.0.take() {
                let _ = fs::remove_file(tmp);
            }
        }
    }

    let parent = path
        .parent()
        .ok_or_else(|| HarnessError::Workspace("target file has no parent directory".into()))?;
    let existing_meta = match fs::symlink_metadata(path) {
        Ok(meta) => {
            if !meta.file_type().is_file() {
                return Err(HarnessError::Workspace(format!(
                    "not_a_file: {}",
                    path.display()
                )));
            }
            Some(meta)
        }
        Err(err) if err.kind() == std::io::ErrorKind::NotFound => None,
        Err(err) => return Err(err.into()),
    };
    let existing_perms = existing_meta.map(|m| m.permissions());

    let mut file_and_path = None;
    for _ in 0..64 {
        let seq = ATOMIC_WRITE_SEQ.fetch_add(1, Ordering::Relaxed);
        let candidate = parent.join(format!(".symbiotic-tmp-{}-{seq}", std::process::id()));
        match OpenOptions::new()
            .write(true)
            .create_new(true)
            .open(&candidate)
        {
            Ok(file) => {
                file_and_path = Some((file, candidate));
                break;
            }
            Err(err) if err.kind() == std::io::ErrorKind::AlreadyExists => continue,
            Err(err) => return Err(err.into()),
        }
    }
    let (mut file, tmp_path) = file_and_path.ok_or_else(|| {
        HarnessError::Io(std::io::Error::new(
            std::io::ErrorKind::AlreadyExists,
            "exhausted unique temporary filenames",
        ))
    })?;
    let mut cleanup = TempCleanup(Some(tmp_path.clone()));

    file.write_all(bytes)?;
    file.sync_all()?;
    drop(file);

    if let Some(perms) = existing_perms {
        fs::set_permissions(&tmp_path, perms)?;
    }
    fs::rename(&tmp_path, path)?;
    cleanup.0 = None;
    Ok(())
}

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
        if request.mcp_tools.is_empty() && request.mode == Mode::McpBridge {
            request.mcp_tools = WorkerMcpServer::tool_names_for(allow_shell);
        }
        request.validate()?;
        let invoke_line = encode_ndjson_line(&ClientFrame::Invoke(request))?;
        let jail = WorkspaceJail::new(workspace_root)?;
        let mcp_server = WorkerMcpServer::with_shell(jail, allow_shell);

        let stream = UnixStream::connect(socket_path).await.map_err(|e| {
            HarnessError::Protocol(format!("connect {}: {e}", socket_path.display()))
        })?;
        let (mut sender, conn) =
            hyper::client::conn::http2::handshake(TokioExecutor::new(), TokioIo::new(stream))
                .await
                .map_err(|e| HarnessError::Protocol(format!("h2c handshake failed: {e}")))?;
        let conn_task = tokio::spawn(conn);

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

        tokio::pin!(cancel);

        tx.send(invoke_line)
            .await
            .map_err(|_| HarnessError::Protocol("send_invoke_failed".into()))?;

        let response = tokio::select! {
            biased;
            _ = &mut cancel => {
                drop(tx);
                conn_task.abort();
                let _ = conn_task.await;
                return Err(HarnessError::Protocol("cancelled".into()));
            }
            res = sender.send_request(http_req) => {
                res.map_err(|e| HarnessError::Protocol(format!("send_request_failed: {e}")))?
            }
        };
        if response.status() != StatusCode::OK {
            let reason = response
                .headers()
                .get(protocol::ERROR)
                .and_then(|v| v.to_str().ok())
                .unwrap_or("harness_rejected")
                .to_string();
            return Err(HarnessError::Protocol(format!(
                "http {}: {reason}",
                response.status()
            )));
        }

        let mut reader = NdjsonReader::new(response.into_body(), MAX_NDJSON_FRAME_BYTES);
        let mut run_id = run_id_header.unwrap_or("unknown").to_string();
        let mut family = String::new();
        let mut account_id = String::new();
        let mut driver = String::new();
        let mut mcp_tasks = tokio::task::JoinSet::new();
        let mcp_sem = Arc::new(Semaphore::new(MAX_CONCURRENT_MCP_TASKS));

        let final_outcome = loop {
            while mcp_tasks.try_join_next().is_some() {}
            let next_line = tokio::select! {
                biased;
                _ = &mut cancel => {
                    break Err(HarnessError::Protocol("cancelled".into()));
                }
                line = reader.next_line() => line?,
            };
            let Some(line) = next_line else {
                break Err(HarnessError::Protocol(
                    "stream_closed_before_completed".into(),
                ));
            };
            let frame: ServerFrame = serde_json::from_str(&line)?;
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
                ServerFrame::McpRequest { id, body } => {
                    let Ok(permit) = mcp_sem.clone().try_acquire_owned() else {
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
                            let _ = tx.try_send(line);
                        }
                        continue;
                    };
                    let srv = mcp_server.clone();
                    let reply_tx = tx.clone();
                    mcp_tasks.spawn(async move {
                        let _permit = permit;
                        let rpc_id = body.get("id").cloned();
                        let (status, resp_body) = srv.handle_rpc(&body).await;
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
                        let _ = reply_tx.send(line).await;
                    });
                }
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
                ServerFrame::TextDelta { .. }
                | ServerFrame::ToolEvent { .. }
                | ServerFrame::Usage(_) => {}
            }
        };

        mcp_tasks.abort_all();
        while mcp_tasks.join_next().await.is_some() {}
        drop(tx);
        conn_task.abort();
        let _ = conn_task.await;
        final_outcome
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn workspace_jail_blocks_traversal_symlink_escape_and_invalid_paths() {
        let dir = tempfile::tempdir().unwrap();
        let ws = dir.path().join("ws");
        let outside = dir.path().join("outside");
        fs::create_dir_all(&ws).unwrap();
        fs::create_dir_all(&outside).unwrap();
        fs::write(outside.join("secret.txt"), "top-secret").unwrap();
        fs::write(ws.join("inside.txt"), "ok").unwrap();

        #[cfg(unix)]
        std::os::unix::fs::symlink(outside.join("secret.txt"), ws.join("escape.txt")).unwrap();

        let jail = WorkspaceJail::new(&ws).unwrap();
        assert!(jail.resolve_existing("inside.txt").is_ok());
        assert!(jail.resolve_existing("a\0b").is_err());
        assert!(jail.resolve_existing("../outside/secret.txt").is_err());
        assert!(jail.resolve_for_write("../outside/new.txt").is_err());
        #[cfg(unix)]
        assert!(jail.resolve_existing("escape.txt").is_err());
        #[cfg(unix)]
        assert!(jail.resolve_for_write("escape.txt").is_err());
        assert!(jail.resolve_for_write("sub/created.txt").is_ok());
    }

    #[tokio::test]
    async fn worker_mcp_server_exercises_all_tools() {
        let dir = tempfile::tempdir().unwrap();
        fs::write(
            dir.path().join("seed.txt"),
            "seed line one\nseed line two\n",
        )
        .unwrap();
        let jail = WorkspaceJail::new(dir.path()).unwrap();
        let srv = WorkerMcpServer::new(jail);

        let seed_rpc: Value =
            serde_json::from_str(include_str!("../testdata/edit_seed.json")).unwrap();
        let seed_resp = srv.handle_rpc(&seed_rpc).await;
        assert_eq!(seed_resp.1["result"]["isError"], json!(false));
        assert_eq!(
            fs::read_to_string(dir.path().join("seed.txt")).unwrap(),
            "updated line one\nseed line two\n"
        );

        let write_resp = srv
            .handle_rpc(&json!({
                "jsonrpc": "2.0", "id": 1, "method": "tools/call",
                "params": {"name": "write_file", "arguments": {"path": "src/a.txt", "content": "alpha\nbeta\n"}}
            }))
            .await;
        assert_eq!(write_resp.0, 200);
        assert_eq!(write_resp.1["result"]["isError"], json!(false));

        let search_resp = srv
            .handle_rpc(&json!({
                "jsonrpc": "2.0", "id": 3, "method": "tools/call",
                "params": {"name": "search_files", "arguments": {"pattern": "updated line one"}}
            }))
            .await;
        let search_json: Value = serde_json::from_str(
            search_resp.1["result"]["content"][0]["text"]
                .as_str()
                .unwrap(),
        )
        .unwrap();
        assert_eq!(
            search_json,
            json!({"matches":[{"path":"seed.txt","line":1,"text":"updated line one"}]})
        );

        let empty_search = srv
            .handle_rpc(&json!({
                "jsonrpc": "2.0", "id": 4, "method": "tools/call",
                "params": {"name": "search_files", "arguments": {"pattern": ""}}
            }))
            .await;
        assert_eq!(empty_search.1["result"]["isError"], json!(true));

        let big_write = "x".repeat(MAX_FILE_WRITE_BYTES + 1);
        let big_resp = srv
            .handle_rpc(&json!({
                "jsonrpc": "2.0", "id": 5, "method": "tools/call",
                "params": {"name": "write_file", "arguments": {"path": "big.txt", "content": big_write}}
            }))
            .await;
        assert_eq!(big_resp.1["result"]["isError"], json!(true));

        let disabled_resp = srv
            .handle_rpc(&json!({
                "jsonrpc": "2.0", "id": 6, "method": "tools/call",
                "params": {"name": "run_command", "arguments": {"command": "echo hi"}}
            }))
            .await;
        assert_eq!(disabled_resp.1["result"]["isError"], json!(true));
        assert!(
            disabled_resp.1["result"]["content"][0]["text"]
                .as_str()
                .unwrap()
                .contains("shell_tool_disabled")
        );

        let list_resp = srv
            .handle_rpc(&json!({
                "jsonrpc": "2.0", "id": 7, "method": "tools/call",
                "params": {"name": "list_dir", "arguments": {"path": "src"}}
            }))
            .await;
        assert_eq!(
            list_resp.1["result"]["content"][0]["text"].as_str(),
            Some(r#"["a.txt"]"#)
        );

        let root_list = srv
            .handle_rpc(&json!({
                "jsonrpc": "2.0", "id": 71, "method": "tools/call",
                "params": {"name": "list_dir", "arguments": {"path": "."}}
            }))
            .await;
        assert_eq!(
            root_list.1["result"]["content"][0]["text"].as_str(),
            Some(r#"["seed.txt","src/"]"#)
        );

        let trailing_resp = srv
            .handle_rpc(&json!({
                "jsonrpc": "2.0", "id": 8, "method": "tools/call",
                "params": {"name": "write_file", "arguments": {"path": "report.txt ", "content": "trailing"}}
            }))
            .await;
        assert_eq!(trailing_resp.1["result"]["isError"], json!(false));
        assert!(dir.path().join("report.txt ").is_file());
        assert!(!dir.path().join("report.txt").exists());
    }

    #[tokio::test]
    async fn search_files_reports_incomplete_when_match_bound_reached() {
        let dir = tempfile::tempdir().unwrap();
        let exact_dir = dir.path().join("exact_dir");
        fs::create_dir_all(&exact_dir).unwrap();
        let mut exact_lines = String::new();
        let mut expected_exact = Vec::with_capacity(200);
        for i in 0..200 {
            exact_lines.push_str(&format!("exact line {i}\n"));
            expected_exact.push(json!({
                "path": "exact_dir/exact.txt",
                "line": i + 1,
                "text": format!("exact line {i}"),
            }));
        }
        fs::write(exact_dir.join("exact.txt"), exact_lines).unwrap();

        let over_dir = dir.path().join("over_dir");
        fs::create_dir_all(&over_dir).unwrap();
        let mut over_lines = String::new();
        let mut expected_over_prefix = Vec::with_capacity(200);
        for i in 0..201 {
            over_lines.push_str(&format!("needle line {i}\n"));
            if i < 200 {
                expected_over_prefix.push(json!({
                    "path": "over_dir/many.txt",
                    "line": i + 1,
                    "text": format!("needle line {i}"),
                }));
            }
        }
        fs::write(over_dir.join("many.txt"), over_lines).unwrap();

        let srv = WorkerMcpServer::new(WorkspaceJail::new(dir.path()).unwrap());
        let exact_resp = srv
            .handle_rpc(&json!({
                "jsonrpc": "2.0", "id": 1, "method": "tools/call",
                "params": {"name": "search_files", "arguments": {"pattern": "exact line", "path": "exact_dir"}}
            }))
            .await;
        assert_eq!(exact_resp.1["result"]["isError"], json!(false));
        let exact_json: Value = serde_json::from_str(
            exact_resp.1["result"]["content"][0]["text"]
                .as_str()
                .unwrap(),
        )
        .unwrap();
        assert_eq!(exact_json, json!({ "matches": expected_exact }));

        let resp = srv
            .handle_rpc(&json!({
                "jsonrpc": "2.0", "id": 2, "method": "tools/call",
                "params": {"name": "search_files", "arguments": {"pattern": "needle", "path": "over_dir"}}
            }))
            .await;
        assert_eq!(resp.1["result"]["isError"], json!(false));
        let text = resp.1["result"]["content"][0]["text"].as_str().unwrap();
        let parsed: Value = serde_json::from_str(text).unwrap();
        assert_eq!(parsed["matches"], Value::Array(expected_over_prefix));
        assert_eq!(
            parsed["incomplete"],
            json!({
                "matches": 200,
                "files_scanned": 1,
                "hit_match_limit": true,
                "hit_file_limit": false,
                "hit_dir_entry_limit": false,
                "skipped_files": 0,
                "skipped_non_utf8_paths": 0,
                "excluded_dirs_skipped": 0
            })
        );
    }

    #[tokio::test]
    async fn search_files_searches_regular_file_named_target_and_skips_excluded_dirs() {
        let dir = tempfile::tempdir().unwrap();
        fs::create_dir_all(dir.path().join("target")).unwrap();
        fs::write(dir.path().join("target/generated.rs"), "needle inside dir").unwrap();

        let srv = WorkerMcpServer::new(WorkspaceJail::new(dir.path()).unwrap());
        fs::create_dir_all(dir.path().join("nested")).unwrap();
        let write_resp = srv
            .handle_rpc(&json!({
                "jsonrpc": "2.0", "id": 1, "method": "tools/call",
                "params": {"name": "write_file", "arguments": {"path": "nested/target", "content": "needle inside regular file"}}
            }))
            .await;
        assert_eq!(write_resp.1["result"]["isError"], json!(false));

        let resp = srv
            .handle_rpc(&json!({
                "jsonrpc": "2.0", "id": 2, "method": "tools/call",
                "params": {"name": "search_files", "arguments": {"pattern": "needle"}}
            }))
            .await;
        let text = resp.1["result"]["content"][0]["text"].as_str().unwrap();
        let parsed: Value = serde_json::from_str(text).unwrap();
        assert_eq!(
            parsed,
            json!({
                "matches": [{
                    "path": "nested/target",
                    "line": 1,
                    "text": "needle inside regular file"
                }],
                "scope_note": {
                    "excluded_dirs_skipped": 1,
                    "excluded_dirs": [".git", "target"]
                }
            })
        );
    }

    #[tokio::test]
    async fn run_command_caps_both_stdout_and_stderr_through_tool_handler() {
        let dir = tempfile::tempdir().unwrap();
        let srv = WorkerMcpServer::with_shell(WorkspaceJail::new(dir.path()).unwrap(), true);
        let resp = srv
            .handle_rpc(&json!({
                "jsonrpc": "2.0",
                "id": 1,
                "method": "tools/call",
                "params": {
                    "name": "run_command",
                    "arguments": {
                        "command": "head -c 80000 /dev/zero | tr '\\0' 'A'; head -c 80000 /dev/zero | tr '\\0' 'B' >&2"
                    }
                }
            }))
            .await;
        assert_eq!(resp.1["result"]["isError"], json!(false));
        let text = resp.1["result"]["content"][0]["text"].as_str().unwrap();
        let (_, body) = text.split_once("--- stdout ---\n").unwrap();
        let (out_part, err_part) = body.split_once("\n--- stderr ---\n").unwrap();
        let expected_out = format!("{}\n...[truncated]", "A".repeat(65_536));
        let expected_err = format!("{}\n...[truncated]", "B".repeat(65_536));
        assert_eq!(out_part, expected_out);
        assert_eq!(err_part, expected_err);
    }

    #[tokio::test]
    async fn invoke_rejects_near_limit_request_after_attaching_default_mcp_tools_before_connect() {
        let dir = tempfile::tempdir().unwrap();
        let mut req = InvokeRequest {
            family: "agy".into(),
            model: None,
            mode: Mode::McpBridge,
            prompt: "check".into(),
            system_prompt_append: None,
            json_schema: None,
            timeout_secs: None,
            mcp_tools: vec![],
        };
        let baseline_len = serde_json::to_vec(&ClientFrame::Invoke(req.clone()))
            .unwrap()
            .len();
        let pad_len = MAX_NDJSON_FRAME_BYTES - baseline_len - 40;
        req.json_schema = Some(json!({ "pad": "x".repeat(pad_len) }));
        // Without default mcp_tools, frame fits under MAX_NDJSON_FRAME_BYTES:
        let raw_len = serde_json::to_vec(&ClientFrame::Invoke(req.clone()))
            .unwrap()
            .len();
        assert!(raw_len <= MAX_NDJSON_FRAME_BYTES, "raw_len={raw_len}");

        // Nonexistent socket proves rejection happens cleanly before UnixStream::connect.
        let missing_sock = dir.path().join("does-not-exist.sock");
        let err = HarnessClient::invoke(&missing_sock, dir.path(), None, req)
            .await
            .unwrap_err();
        assert!(
            matches!(err, HarnessError::InvalidInput(_)),
            "expected local InvalidInput before connect, got: {err}"
        );
    }

    #[tokio::test]
    async fn run_command_scrubs_inherited_secrets_and_kills_process_group_on_timeout() {
        let exe = std::env::current_exe().unwrap();
        let out = tokio::time::timeout(
            Duration::from_secs(15),
            tokio::process::Command::new(exe)
                .arg("--exact")
                .arg("tests::scrub_and_pgroup_child_entrypoint")
                .arg("--nocapture")
                .env("SYMBIOTIC_HARNESS_CHILD_CHECK", "1")
                .env("OPENAI_API_KEY", "sentinel_leak_openai")
                .env("ANTHROPIC_API_KEY", "sentinel_leak_anthropic")
                .env("SYMBIOTIC_VAULT_KEY", "sentinel_leak_vault")
                .output(),
        )
        .await
        .expect("child process timed out after 15s")
        .unwrap();
        assert!(
            out.status.success(),
            "child test failed: {}",
            String::from_utf8_lossy(&out.stderr)
        );
    }

    #[tokio::test]
    async fn scrub_and_pgroup_child_entrypoint() {
        if std::env::var_os("SYMBIOTIC_HARNESS_CHILD_CHECK").is_none() {
            return;
        }
        let dir = tempfile::tempdir().unwrap();
        let srv = WorkerMcpServer::with_shell(WorkspaceJail::new(dir.path()).unwrap(), true);
        let resp = srv
            .handle_rpc(&json!({
                "jsonrpc": "2.0", "id": 1, "method": "tools/call",
                "params": {"name": "run_command", "arguments": {"command": "printf '%s:%s:%s' \"${OPENAI_API_KEY:-unset}\" \"${ANTHROPIC_API_KEY:-unset}\" \"${SYMBIOTIC_VAULT_KEY:-unset}\""}}
            }))
            .await;
        let text = resp.1["result"]["content"][0]["text"].as_str().unwrap();
        assert!(text.contains("unset:unset:unset"), "unexpected env: {text}");

        #[cfg(unix)]
        {
            use std::io::Read;
            use std::os::unix::fs::OpenOptionsExt;

            let fifo_path = dir.path().join("alive.fifo");
            let c_fifo = std::ffi::CString::new(fifo_path.as_os_str().as_encoded_bytes()).unwrap();
            assert_eq!(unsafe { libc::mkfifo(c_fifo.as_ptr(), 0o600) }, 0);
            let mut fifo_file = std::fs::OpenOptions::new()
                .read(true)
                .custom_flags(libc::O_NONBLOCK)
                .open(&fifo_path)
                .unwrap();

            let started = std::time::Instant::now();
            let timeout_rpc = json!({
                "jsonrpc": "2.0", "id": 2, "method": "tools/call",
                "params": {
                    "name": "run_command",
                    "arguments": {
                        "command": "( exec 3>alive.fifo; printf 'R' >&3; sleep 20 ) & wait",
                        "timeout_secs": 1
                    }
                }
            });
            let mut rpc_fut = Box::pin(srv.handle_rpc(&timeout_rpc));
            let ready_deadline = tokio::time::Instant::now() + Duration::from_secs(5);
            let mut byte = [0u8; 1];
            loop {
                match fifo_file.read(&mut byte) {
                    Ok(1) => {
                        assert_eq!(byte, [b'R']);
                        break;
                    }
                    Ok(0) => {}
                    Ok(n) => panic!("unexpected byte count reading 1-byte FIFO readiness: {n}"),
                    Err(err) if err.kind() == std::io::ErrorKind::WouldBlock => {}
                    Err(err) => panic!("unexpected FIFO read error waiting for readiness: {err}"),
                }
                if tokio::time::Instant::now() >= ready_deadline {
                    panic!("timed out waiting for child to signal readiness on alive.fifo");
                }
                tokio::select! {
                    timed = &mut rpc_fut => {
                        panic!("run_command finished before child opened alive.fifo: {timed:?}");
                    }
                    _ = tokio::time::sleep(Duration::from_millis(10)) => {}
                }
            }

            let timed = tokio::time::timeout(Duration::from_secs(10), rpc_fut)
                .await
                .expect("run_command did not finish within 10s after readiness");
            assert_eq!(timed.1["result"]["isError"], json!(true));
            assert!(
                timed.1["result"]["content"][0]["text"]
                    .as_str()
                    .unwrap()
                    .contains("command_timed_out")
            );
            assert!(started.elapsed() < Duration::from_secs(5));
            // Immediately on tool return (zero sleeps or PID polling), reading the FIFO yields
            // EOF (0 bytes), proving every descendant closed its inherited write FD before return.
            let mut eof_buf = [0u8; 1];
            assert_eq!(
                fifo_file.read(&mut eof_buf).unwrap(),
                0,
                "descendant write end of FIFO must already be closed at tool timeout return"
            );
        }
    }

    #[tokio::test]
    async fn search_files_aborts_early_when_reply_exceeds_frame_budget() {
        let dir = tempfile::tempdir().unwrap();
        let line_payload = format!("needle {}\n", "x".repeat(1_950_000));
        // 15 files (~29 MiB total) exceed MAX_SEARCH_ENCODED_BYTES around the 9th file.
        for i in 0..15 {
            fs::write(dir.path().join(format!("big-{i:02}.txt")), &line_payload).unwrap();
        }
        let srv = WorkerMcpServer::new(WorkspaceJail::new(dir.path()).unwrap());
        let search_args = json!({ "pattern": "needle" });
        let err = srv.tool_search_files(&search_args).unwrap_err();
        assert!(
            matches!(err, HarnessError::ResponseTooLarge),
            "expected ResponseTooLarge when search matches exceed frame budget, got: {err}"
        );

        let rpc = srv
            .handle_rpc(&json!({
                "jsonrpc": "2.0",
                "id": 91,
                "method": "tools/call",
                "params": { "name": "search_files", "arguments": { "pattern": "needle" } }
            }))
            .await;
        assert_eq!(rpc.0, 200);
        assert_eq!(
            rpc.1,
            json!({
                "jsonrpc": "2.0",
                "id": 91,
                "error": { "code": -32000, "message": "tool_response_too_large" }
            })
        );
    }

    #[tokio::test]
    async fn edit_file_rejects_overlapping_target_ambiguity() {
        let dir = tempfile::tempdir().unwrap();
        let file = dir.path().join("blank.txt");
        fs::write(&file, "a\n\n\nb").unwrap();
        let multi = dir.path().join("utf8.txt");
        fs::write(&multi, "ééé").unwrap();
        let srv = WorkerMcpServer::new(WorkspaceJail::new(dir.path()).unwrap());

        let blank_resp = srv
            .handle_rpc(&json!({
                "jsonrpc": "2.0",
                "id": 1,
                "method": "tools/call",
                "params": {
                    "name": "edit_file",
                    "arguments": { "path": "blank.txt", "target": "\n\n", "replacement": "\n" }
                }
            }))
            .await;
        assert_eq!(blank_resp.1["result"]["isError"], json!(true));
        assert!(
            blank_resp.1["result"]["content"][0]["text"]
                .as_str()
                .unwrap()
                .contains("target_ambiguous")
        );
        assert_eq!(fs::read_to_string(&file).unwrap(), "a\n\n\nb");

        let utf8_resp = srv
            .handle_rpc(&json!({
                "jsonrpc": "2.0",
                "id": 2,
                "method": "tools/call",
                "params": {
                    "name": "edit_file",
                    "arguments": { "path": "utf8.txt", "target": "éé", "replacement": "x" }
                }
            }))
            .await;
        assert_eq!(utf8_resp.1["result"]["isError"], json!(true));
        assert!(
            utf8_resp.1["result"]["content"][0]["text"]
                .as_str()
                .unwrap()
                .contains("target_ambiguous")
        );
        assert_eq!(fs::read_to_string(&multi).unwrap(), "ééé");
    }

    #[tokio::test]
    async fn parse_run_command_args_rejects_invalid_and_out_of_range_timeouts() {
        assert_eq!(
            parse_run_command_args(&json!({ "command": "echo ok" })).unwrap(),
            ("echo ok", 30)
        );
        assert_eq!(
            parse_run_command_args(&json!({ "command": "echo ok", "timeout_secs": 1 })).unwrap(),
            ("echo ok", 1)
        );
        assert_eq!(
            parse_run_command_args(&json!({ "command": "echo ok", "timeout_secs": 120 })).unwrap(),
            ("echo ok", 120)
        );
        for bad in [
            json!(0),
            json!(121),
            json!(-1),
            json!("30"),
            json!(1.5),
            json!(true),
            json!(null),
        ] {
            assert!(
                parse_run_command_args(&json!({ "command": "echo ok", "timeout_secs": bad }))
                    .is_err(),
                "expected timeout validation error for {bad:?}"
            );
        }

        let dir = tempfile::tempdir().unwrap();
        let marker = dir.path().join("should_not_exist");
        let srv = WorkerMcpServer::with_shell(WorkspaceJail::new(dir.path()).unwrap(), true);
        let resp = srv
            .handle_rpc(&json!({
                "jsonrpc": "2.0",
                "id": 1,
                "method": "tools/call",
                "params": {
                    "name": "run_command",
                    "arguments": { "command": "touch should_not_exist", "timeout_secs": 0 }
                }
            }))
            .await;
        assert_eq!(resp.1["result"]["isError"], json!(true));
        assert!(
            !marker.exists(),
            "shell command must not run on invalid timeout"
        );
    }

    #[tokio::test]
    async fn search_files_bounds_large_directory_enumeration() {
        let dir = tempfile::tempdir().unwrap();
        for i in 0..(MAX_SEARCH_DIR_ENTRIES + 5) {
            fs::write(dir.path().join(format!("f-{i:04}.txt")), "needle").unwrap();
        }
        let srv = WorkerMcpServer::new(WorkspaceJail::new(dir.path()).unwrap());
        let resp = srv
            .handle_rpc(&json!({
                "jsonrpc": "2.0",
                "id": 1,
                "method": "tools/call",
                "params": { "name": "search_files", "arguments": { "pattern": "needle" } }
            }))
            .await;
        assert_eq!(resp.1["result"]["isError"], json!(false));
        let text = resp.1["result"]["content"][0]["text"].as_str().unwrap();
        let parsed: Value = serde_json::from_str(text).unwrap();
        assert_eq!(
            parsed,
            json!({
                "matches": [],
                "incomplete": {
                    "matches": 0,
                    "files_scanned": 0,
                    "hit_match_limit": false,
                    "hit_file_limit": false,
                    "hit_dir_entry_limit": true,
                    "skipped_files": 0,
                    "skipped_non_utf8_paths": 0,
                    "excluded_dirs_skipped": 0
                }
            })
        );
    }

    #[tokio::test]
    async fn read_file_validates_line_bounds_through_tool_handler() {
        let dir = tempfile::tempdir().unwrap();
        fs::write(dir.path().join("sample.txt"), "l1\nl2\nl3\nl4\n").unwrap();
        let srv = WorkerMcpServer::new(WorkspaceJail::new(dir.path()).unwrap());
        let srv_ref = &srv;
        let call = |args: Value| async move {
            srv_ref
                .handle_rpc(&json!({
                    "jsonrpc": "2.0",
                    "id": 1,
                    "method": "tools/call",
                    "params": { "name": "read_file", "arguments": args }
                }))
                .await
        };

        let (_, full) = call(json!({ "path": "sample.txt" })).await;
        assert_eq!(full["result"]["isError"], json!(false));
        assert_eq!(
            full["result"]["content"][0]["text"],
            json!("l1\nl2\nl3\nl4\n")
        );

        let (_, slice) =
            call(json!({ "path": "sample.txt", "start_line": 2, "end_line": 3 })).await;
        assert_eq!(slice["result"]["isError"], json!(false));
        assert_eq!(slice["result"]["content"][0]["text"], json!("l2\nl3"));

        for bad in [
            json!({ "path": "sample.txt", "start_line": "20" }),
            json!({ "path": "sample.txt", "start_line": 0 }),
            json!({ "path": "sample.txt", "end_line": -1 }),
            json!({ "path": "sample.txt", "end_line": null }),
            json!({ "path": "sample.txt", "start_line": 3, "end_line": 2 }),
        ] {
            let (_, resp) = call(bad.clone()).await;
            assert_eq!(
                resp["result"]["isError"],
                json!(true),
                "expected validation error for {bad}, got: {resp}"
            );
            let msg = resp["result"]["content"][0]["text"].as_str().unwrap();
            assert!(!msg.contains("l4"), "must not return full file for {bad}");
        }
    }

    #[tokio::test]
    async fn directory_tools_reject_non_string_path_and_default_only_when_omitted() {
        let dir = tempfile::tempdir().unwrap();
        let sub = dir.path().join("sub");
        fs::create_dir_all(&sub).unwrap();
        fs::write(dir.path().join("root.txt"), "needle\n").unwrap();
        fs::write(sub.join("nested.txt"), "needle\n").unwrap();
        let srv = WorkerMcpServer::new(WorkspaceJail::new(dir.path()).unwrap());

        for (tool, extra_args) in [
            ("list_dir", json!({})),
            ("search_files", json!({"pattern": "needle"})),
        ] {
            let mut omitted = extra_args.as_object().unwrap().clone();
            let (_, resp) = srv
                .handle_rpc(&json!({
                    "jsonrpc": "2.0",
                    "id": 1,
                    "method": "tools/call",
                    "params": { "name": tool, "arguments": Value::Object(omitted.clone()) }
                }))
                .await;
            assert_eq!(
                resp["result"]["isError"],
                json!(false),
                "{tool} omitted failed: {resp}"
            );
            let text = resp["result"]["content"][0]["text"].as_str().unwrap();
            assert!(
                text.contains("root.txt"),
                "expected root scope for {tool}, got: {text}"
            );

            omitted.insert("path".into(), json!("sub"));
            let (_, sub_resp) = srv
                .handle_rpc(&json!({
                    "jsonrpc": "2.0",
                    "id": 2,
                    "method": "tools/call",
                    "params": { "name": tool, "arguments": Value::Object(omitted.clone()) }
                }))
                .await;
            assert_eq!(
                sub_resp["result"]["isError"],
                json!(false),
                "{tool} sub failed: {sub_resp}"
            );
            let sub_text = sub_resp["result"]["content"][0]["text"].as_str().unwrap();
            assert!(
                !sub_text.contains("root.txt"),
                "{tool} sub leaked root: {sub_text}"
            );

            for bad_path in [
                json!(["sub"]),
                json!(123),
                json!(true),
                json!({}),
                json!(null),
            ] {
                let mut bad_args = extra_args.as_object().unwrap().clone();
                bad_args.insert("path".into(), bad_path.clone());
                let (_, err_resp) = srv
                    .handle_rpc(&json!({
                        "jsonrpc": "2.0",
                        "id": 3,
                        "method": "tools/call",
                        "params": { "name": tool, "arguments": Value::Object(bad_args) }
                    }))
                    .await;
                assert_eq!(
                    err_resp["result"]["isError"],
                    json!(true),
                    "{tool} must reject non-string path {bad_path}, got: {err_resp}"
                );
                let err_msg = err_resp["result"]["content"][0]["text"].as_str().unwrap();
                assert!(
                    err_msg.contains("'path' must be a string"),
                    "unexpected message for {tool} with {bad_path}: {err_msg}"
                );
            }
        }
    }

    #[tokio::test]
    async fn write_and_edit_file_replace_atomically_and_preserve_permissions() {
        #[cfg(unix)]
        use std::os::unix::fs::{MetadataExt, PermissionsExt};

        let dir = tempfile::tempdir().unwrap();
        let target = dir.path().join("target.sh");
        fs::write(&target, "v1\n").unwrap();
        #[cfg(unix)]
        fs::set_permissions(&target, fs::Permissions::from_mode(0o755)).unwrap();

        let srv = WorkerMcpServer::new(WorkspaceJail::new(dir.path()).unwrap());

        #[cfg(unix)]
        let ino_before = fs::metadata(&target).unwrap().ino();

        let (_, edit_resp) = srv
            .handle_rpc(&json!({
                "jsonrpc": "2.0",
                "id": 1,
                "method": "tools/call",
                "params": {
                    "name": "edit_file",
                    "arguments": { "path": "target.sh", "target": "v1", "replacement": "v2" }
                }
            }))
            .await;
        assert_eq!(edit_resp["result"]["isError"], json!(false), "{edit_resp}");
        assert_eq!(fs::read_to_string(&target).unwrap(), "v2\n");
        #[cfg(unix)]
        {
            let meta_after_edit = fs::metadata(&target).unwrap();
            assert_eq!(meta_after_edit.permissions().mode() & 0o777, 0o755);
            assert_ne!(
                meta_after_edit.ino(),
                ino_before,
                "edit_file must replace via rename (new inode), not in-place truncate"
            );
        }

        #[cfg(unix)]
        let ino_after_edit = fs::metadata(&target).unwrap().ino();

        let (_, write_resp) = srv
            .handle_rpc(&json!({
                "jsonrpc": "2.0",
                "id": 2,
                "method": "tools/call",
                "params": {
                    "name": "write_file",
                    "arguments": { "path": "target.sh", "content": "v3\n" }
                }
            }))
            .await;
        assert_eq!(
            write_resp["result"]["isError"],
            json!(false),
            "{write_resp}"
        );
        assert_eq!(fs::read_to_string(&target).unwrap(), "v3\n");
        #[cfg(unix)]
        {
            let meta_after_write = fs::metadata(&target).unwrap();
            assert_eq!(meta_after_write.permissions().mode() & 0o777, 0o755);
            assert_ne!(
                meta_after_write.ino(),
                ino_after_edit,
                "write_file must replace via rename (new inode), not in-place truncate"
            );
        }

        // Replacing an existing directory fails on rename without corrupting it and leaves no temp file.
        let blocked_dir = dir.path().join("blocked_dir");
        fs::create_dir_all(&blocked_dir).unwrap();
        let (_, dir_err) = srv
            .handle_rpc(&json!({
                "jsonrpc": "2.0",
                "id": 3,
                "method": "tools/call",
                "params": {
                    "name": "write_file",
                    "arguments": { "path": "blocked_dir", "content": "nope" }
                }
            }))
            .await;
        assert_eq!(dir_err["result"]["isError"], json!(true), "{dir_err}");
        assert!(blocked_dir.is_dir());

        #[cfg(unix)]
        {
            let locked = dir.path().join("locked");
            fs::create_dir_all(&locked).unwrap();
            let locked_file = locked.join("keep.txt");
            fs::write(&locked_file, "keep-content\n").unwrap();
            fs::set_permissions(&locked, fs::Permissions::from_mode(0o555)).unwrap();
            let can_write_readonly = OpenOptions::new()
                .write(true)
                .create_new(true)
                .open(locked.join("probe"))
                .is_ok();
            if !can_write_readonly {
                let (_, locked_err) = srv
                    .handle_rpc(&json!({
                        "jsonrpc": "2.0",
                        "id": 4,
                        "method": "tools/call",
                        "params": {
                            "name": "write_file",
                            "arguments": { "path": "locked/keep.txt", "content": "clobbered" }
                        }
                    }))
                    .await;
                assert_eq!(locked_err["result"]["isError"], json!(true), "{locked_err}");
                assert_eq!(fs::read_to_string(&locked_file).unwrap(), "keep-content\n");
            }
            fs::set_permissions(&locked, fs::Permissions::from_mode(0o755)).unwrap();
            let _ = fs::remove_file(locked.join("probe"));
        }

        for entry in fs::read_dir(dir.path()).unwrap() {
            let name = entry.unwrap().file_name().to_string_lossy().into_owned();
            assert!(
                !name.starts_with(".symbiotic-tmp-"),
                "stale temp file left behind: {name}"
            );
        }
    }

    #[tokio::test]
    async fn run_command_timeout_bounds_shell_lock_wait_without_spawning() {
        let dir = tempfile::tempdir().unwrap();
        let srv = WorkerMcpServer::with_shell(WorkspaceJail::new(dir.path()).unwrap(), true);
        let sentinel = dir.path().join("should-not-exist.txt");

        let hold_req = json!({
            "jsonrpc": "2.0",
            "id": 1,
            "method": "tools/call",
            "params": {
                "name": "run_command",
                "arguments": { "command": "sleep 2", "timeout_secs": 5 }
            }
        });
        let hold_fut = srv.handle_rpc(&hold_req);
        let queued_fut = async {
            tokio::time::sleep(Duration::from_millis(100)).await;
            srv.handle_rpc(&json!({
                "jsonrpc": "2.0",
                "id": 2,
                "method": "tools/call",
                "params": {
                    "name": "run_command",
                    "arguments": {
                        "command": "printf late > should-not-exist.txt",
                        "timeout_secs": 1
                    }
                }
            }))
            .await
        };

        let ((_, hold_resp), (_, queued_resp)) = tokio::join!(hold_fut, queued_fut);
        assert_eq!(hold_resp["result"]["isError"], json!(false), "{hold_resp}");
        assert_eq!(
            queued_resp["result"]["isError"],
            json!(true),
            "queued command must time out waiting on cmd_lock: {queued_resp}"
        );
        let msg = queued_resp["result"]["content"][0]["text"]
            .as_str()
            .unwrap();
        assert!(msg.contains("command_timed_out"), "unexpected error: {msg}");
        assert!(
            !sentinel.exists(),
            "timed-out queued command must not spawn after its worker budget expired"
        );
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 4)]
    async fn parallel_edits_on_same_file_preserve_both_mutations() {
        let dir = tempfile::tempdir().unwrap();
        let file = dir.path().join("shared.txt");
        let initial = format!("HEADER_A\n{}\nFOOTER_B\n", "x".repeat(256 * 1024));
        let srv = Arc::new(WorkerMcpServer::new(
            WorkspaceJail::new(dir.path()).unwrap(),
        ));

        for round in 0..15 {
            fs::write(&file, &initial).unwrap();
            let barrier = Arc::new(tokio::sync::Barrier::new(2));
            let s1 = Arc::clone(&srv);
            let b1 = Arc::clone(&barrier);
            let t1 = tokio::spawn(async move {
                b1.wait().await;
                s1.handle_rpc(&json!({
                    "jsonrpc": "2.0",
                    "id": 1,
                    "method": "tools/call",
                    "params": {
                        "name": "edit_file",
                        "arguments": {
                            "path": "shared.txt",
                            "target": "HEADER_A",
                            "replacement": "HEADER_A_DONE"
                        }
                    }
                }))
                .await
            });
            let s2 = Arc::clone(&srv);
            let b2 = Arc::clone(&barrier);
            let t2 = tokio::spawn(async move {
                b2.wait().await;
                s2.handle_rpc(&json!({
                    "jsonrpc": "2.0",
                    "id": 2,
                    "method": "tools/call",
                    "params": {
                        "name": "edit_file",
                        "arguments": {
                            "path": "shared.txt",
                            "target": "FOOTER_B",
                            "replacement": "FOOTER_B_DONE"
                        }
                    }
                }))
                .await
            });
            let (j1, j2) = tokio::join!(t1, t2);
            let (_, r1) = j1.unwrap();
            let (_, r2) = j2.unwrap();
            assert_eq!(r1["result"]["isError"], json!(false), "round {round}: {r1}");
            assert_eq!(r2["result"]["isError"], json!(false), "round {round}: {r2}");

            let final_text = fs::read_to_string(&file).unwrap();
            assert!(
                final_text.contains("HEADER_A_DONE"),
                "round {round} lost first edit"
            );
            assert!(
                final_text.contains("FOOTER_B_DONE"),
                "round {round} lost second edit"
            );
        }
    }

    #[tokio::test]
    async fn list_dir_encodes_newline_filenames_unambiguously() {
        let dir = tempfile::tempdir().unwrap();
        fs::create_dir_all(dir.path().join("one")).unwrap();
        fs::create_dir_all(dir.path().join("two")).unwrap();
        fs::create_dir_all(dir.path().join("escaped")).unwrap();
        let srv = WorkerMcpServer::new(WorkspaceJail::new(dir.path()).unwrap());

        for (rel, body) in [
            ("one/draft\nnotes.txt", "single-file-with-newline"),
            ("two/draft", "first-file"),
            ("two/notes.txt", "second-file"),
            ("escaped/draft\\nnotes.txt", "literal-backslash-n"),
        ] {
            let (_, w) = srv
                .handle_rpc(&json!({
                    "jsonrpc": "2.0",
                    "id": 1,
                    "method": "tools/call",
                    "params": {
                        "name": "write_file",
                        "arguments": { "path": rel, "content": body }
                    }
                }))
                .await;
            assert_eq!(w["result"]["isError"], json!(false), "{w}");
        }

        async fn call_list_dir(srv: &WorkerMcpServer, rel: &str) -> String {
            let (_, resp) = srv
                .handle_rpc(&json!({
                    "jsonrpc": "2.0",
                    "id": 2,
                    "method": "tools/call",
                    "params": {
                        "name": "list_dir",
                        "arguments": { "path": rel }
                    }
                }))
                .await;
            assert_eq!(resp["result"]["isError"], json!(false), "{resp}");
            resp["result"]["content"][0]["text"]
                .as_str()
                .unwrap()
                .to_string()
        }

        let one_text = call_list_dir(&srv, "one").await;
        let two_text = call_list_dir(&srv, "two").await;
        let escaped_text = call_list_dir(&srv, "escaped").await;
        assert_ne!(
            one_text, two_text,
            "single file with newline must not collide with two separate files: {one_text}"
        );
        assert_ne!(
            one_text, escaped_text,
            "single file with newline must not collide with backslash-n filename: {one_text}"
        );

        let one_entries: Vec<String> = serde_json::from_str(&one_text).unwrap();
        let two_entries: Vec<String> = serde_json::from_str(&two_text).unwrap();
        let escaped_entries: Vec<String> = serde_json::from_str(&escaped_text).unwrap();
        assert_eq!(one_entries, vec!["draft\nnotes.txt"]);
        assert_eq!(two_entries, vec!["draft", "notes.txt"]);
        assert_eq!(escaped_entries, vec!["draft\\nnotes.txt"]);

        let recovered_rel = format!("one/{}", one_entries[0]);
        let (_, read_resp) = srv
            .handle_rpc(&json!({
                "jsonrpc": "2.0",
                "id": 3,
                "method": "tools/call",
                "params": {
                    "name": "read_file",
                    "arguments": { "path": recovered_rel }
                }
            }))
            .await;
        assert_eq!(read_resp["result"]["isError"], json!(false));
        assert_eq!(
            read_resp["result"]["content"][0]["text"].as_str(),
            Some("single-file-with-newline")
        );
    }

    #[tokio::test]
    async fn search_files_matches_multiline_literal_patterns_and_reports_start_line() {
        let dir = tempfile::tempdir().unwrap();
        let multi_dir = dir.path().join("multi");
        let overlap_dir = dir.path().join("overlap");
        let crlf_dir = dir.path().join("crlf");
        let unterminated_cr_dir = dir.path().join("unterminated_cr");
        fs::create_dir_all(&multi_dir).unwrap();
        fs::create_dir_all(&overlap_dir).unwrap();
        fs::create_dir_all(&crlf_dir).unwrap();
        fs::create_dir_all(&unterminated_cr_dir).unwrap();
        fs::write(
            multi_dir.join("multi.txt"),
            "header\nalpha\nbeta\ngamma\nalpha\nbeta\n",
        )
        .unwrap();
        fs::write(overlap_dir.join("overlap.txt"), "a\na\na\n").unwrap();
        fs::write(crlf_dir.join("crlf.txt"), "a\r\na\r\na\r\n").unwrap();
        fs::write(unterminated_cr_dir.join("cr_eof.txt"), "needle\r").unwrap();
        let srv = WorkerMcpServer::new(WorkspaceJail::new(dir.path()).unwrap());

        let (_, resp) = srv
            .handle_rpc(&json!({
                "jsonrpc": "2.0",
                "id": 10,
                "method": "tools/call",
                "params": {
                    "name": "search_files",
                    "arguments": { "pattern": "alpha\nbeta", "path": "multi" }
                }
            }))
            .await;
        assert_eq!(resp["result"]["isError"], json!(false), "{resp}");
        let parsed: Value =
            serde_json::from_str(resp["result"]["content"][0]["text"].as_str().unwrap()).unwrap();
        assert_eq!(
            parsed,
            json!({
                "matches": [
                    {"path": "multi/multi.txt", "line": 2, "text": "alpha"},
                    {"path": "multi/multi.txt", "line": 5, "text": "alpha"}
                ]
            })
        );

        let (_, overlap_resp) = srv
            .handle_rpc(&json!({
                "jsonrpc": "2.0",
                "id": 11,
                "method": "tools/call",
                "params": {
                    "name": "search_files",
                    "arguments": { "pattern": "a\na", "path": "overlap" }
                }
            }))
            .await;
        assert_eq!(
            overlap_resp["result"]["isError"],
            json!(false),
            "{overlap_resp}"
        );
        let overlap_json: Value = serde_json::from_str(
            overlap_resp["result"]["content"][0]["text"]
                .as_str()
                .unwrap(),
        )
        .unwrap();
        assert_eq!(
            overlap_json,
            json!({
                "matches": [
                    {"path": "overlap/overlap.txt", "line": 1, "text": "a"},
                    {"path": "overlap/overlap.txt", "line": 2, "text": "a"}
                ]
            })
        );

        let (_, crlf_resp) = srv
            .handle_rpc(&json!({
                "jsonrpc": "2.0",
                "id": 12,
                "method": "tools/call",
                "params": {
                    "name": "search_files",
                    "arguments": { "pattern": "a\r\na", "path": "crlf" }
                }
            }))
            .await;
        assert_eq!(crlf_resp["result"]["isError"], json!(false), "{crlf_resp}");
        let crlf_json: Value =
            serde_json::from_str(crlf_resp["result"]["content"][0]["text"].as_str().unwrap())
                .unwrap();
        assert_eq!(
            crlf_json,
            json!({
                "matches": [
                    {"path": "crlf/crlf.txt", "line": 1, "text": "a"},
                    {"path": "crlf/crlf.txt", "line": 2, "text": "a"}
                ]
            })
        );

        for pattern in ["needle", "needle\r"] {
            let (_, cr_eof_resp) = srv
                .handle_rpc(&json!({
                    "jsonrpc": "2.0",
                    "id": 13,
                    "method": "tools/call",
                    "params": {
                        "name": "search_files",
                        "arguments": { "pattern": pattern, "path": "unterminated_cr" }
                    }
                }))
                .await;
            assert_eq!(
                cr_eof_resp["result"]["isError"],
                json!(false),
                "{cr_eof_resp}"
            );
            let cr_eof_json: Value = serde_json::from_str(
                cr_eof_resp["result"]["content"][0]["text"]
                    .as_str()
                    .unwrap(),
            )
            .unwrap();
            assert_eq!(
                cr_eof_json,
                json!({
                    "matches": [
                        {"path": "unterminated_cr/cr_eof.txt", "line": 1, "text": "needle\r"}
                    ]
                })
            );
        }
    }

    #[tokio::test]
    async fn search_files_encodes_newline_and_colon_paths_unambiguously() {
        let dir1 = tempfile::tempdir().unwrap();
        let dir2 = tempfile::tempdir().unwrap();
        let dir3 = tempfile::tempdir().unwrap();
        let dir4 = tempfile::tempdir().unwrap();
        let dir5 = tempfile::tempdir().unwrap();
        let srv1 = WorkerMcpServer::new(WorkspaceJail::new(dir1.path()).unwrap());
        let srv2 = WorkerMcpServer::new(WorkspaceJail::new(dir2.path()).unwrap());
        let srv3 = WorkerMcpServer::new(WorkspaceJail::new(dir3.path()).unwrap());
        let srv4 = WorkerMcpServer::new(WorkspaceJail::new(dir4.path()).unwrap());
        let srv5 = WorkerMcpServer::new(WorkspaceJail::new(dir5.path()).unwrap());

        async fn write_and_search(
            srv: &WorkerMcpServer,
            files: &[(&str, &str)],
            pattern: &str,
        ) -> (String, Value) {
            for (rel, body) in files {
                let (_, w) = srv
                    .handle_rpc(&json!({
                        "jsonrpc": "2.0",
                        "id": 1,
                        "method": "tools/call",
                        "params": {
                            "name": "write_file",
                            "arguments": { "path": rel, "content": body }
                        }
                    }))
                    .await;
                assert_eq!(w["result"]["isError"], json!(false), "{w}");
            }
            let (_, resp) = srv
                .handle_rpc(&json!({
                    "jsonrpc": "2.0",
                    "id": 2,
                    "method": "tools/call",
                    "params": {
                        "name": "search_files",
                        "arguments": { "pattern": pattern }
                    }
                }))
                .await;
            assert_eq!(resp["result"]["isError"], json!(false), "{resp}");
            let text = resp["result"]["content"][0]["text"]
                .as_str()
                .unwrap()
                .to_string();
            let parsed: Value = serde_json::from_str(&text).unwrap();
            (text, parsed)
        }

        let (nl1_raw, nl1_json) = write_and_search(&srv1, &[("a:1:q\nb", "q\n")], "q").await;
        let (nl2_raw, nl2_json) = write_and_search(&srv2, &[("a", "q\n"), ("b", "q\n")], "q").await;
        assert_ne!(nl1_raw, nl2_raw);
        assert_eq!(
            nl1_json,
            json!({"matches": [{"path": "a:1:q\nb", "line": 1, "text": "q"}]})
        );
        assert_eq!(
            nl2_json,
            json!({"matches": [
                {"path": "a", "line": 1, "text": "q"},
                {"path": "b", "line": 1, "text": "q"}
            ]})
        );

        let recovered_nl = nl1_json["matches"][0]["path"].as_str().unwrap();
        let (_, read_nl) = srv1
            .handle_rpc(&json!({
                "jsonrpc": "2.0",
                "id": 3,
                "method": "tools/call",
                "params": { "name": "read_file", "arguments": { "path": recovered_nl } }
            }))
            .await;
        assert_eq!(read_nl["result"]["isError"], json!(false));
        assert_eq!(
            read_nl["result"]["content"][0]["text"].as_str(),
            Some("q\n")
        );

        let (c1_raw, c1_json) =
            write_and_search(&srv3, &[("draft:1:notes.txt", "needle\n")], "needle").await;
        let (c2_raw, c2_json) =
            write_and_search(&srv4, &[("draft", "notes.txt:1:needle\n")], "needle").await;
        assert_ne!(c1_raw, c2_raw);
        assert_eq!(
            c1_json,
            json!({"matches": [{"path": "draft:1:notes.txt", "line": 1, "text": "needle"}]})
        );
        assert_eq!(
            c2_json,
            json!({"matches": [{"path": "draft", "line": 1, "text": "notes.txt:1:needle"}]})
        );

        let recovered_colon = c1_json["matches"][0]["path"].as_str().unwrap();
        let (_, read_colon) = srv3
            .handle_rpc(&json!({
                "jsonrpc": "2.0",
                "id": 4,
                "method": "tools/call",
                "params": { "name": "read_file", "arguments": { "path": recovered_colon } }
            }))
            .await;
        assert_eq!(read_colon["result"]["isError"], json!(false));
        assert_eq!(
            read_colon["result"]["content"][0]["text"].as_str(),
            Some("needle\n")
        );

        let special_name = "q\"\\αβγ\u{FFFD}🚀.txt";
        let special_text = "match \"\\ \t\u{0007} αβγ\n";
        let (_, special_json) =
            write_and_search(&srv5, &[(special_name, special_text)], "match").await;
        assert_eq!(
            special_json,
            json!({"matches": [{"path": special_name, "line": 1, "text": "match \"\\ \t\u{0007} αβγ"}]})
        );
        let (_, list_special) = srv5
            .handle_rpc(&json!({
                "jsonrpc": "2.0",
                "id": 5,
                "method": "tools/call",
                "params": { "name": "list_dir", "arguments": {} }
            }))
            .await;
        let listed: Vec<String> = serde_json::from_str(
            list_special["result"]["content"][0]["text"]
                .as_str()
                .unwrap(),
        )
        .unwrap();
        assert_eq!(listed, vec![special_name]);
        let (_, read_special) = srv5
            .handle_rpc(&json!({
                "jsonrpc": "2.0",
                "id": 6,
                "method": "tools/call",
                "params": { "name": "read_file", "arguments": { "path": listed[0] } }
            }))
            .await;
        assert_eq!(read_special["result"]["isError"], json!(false));
        assert_eq!(
            read_special["result"]["content"][0]["text"].as_str(),
            Some(special_text)
        );
    }

    #[cfg(target_os = "linux")]
    #[tokio::test]
    async fn list_dir_and_search_files_report_non_utf8_filenames_explicitly() {
        use std::ffi::OsStr;
        use std::os::unix::ffi::OsStrExt;

        let dir = tempfile::tempdir().unwrap();
        fs::write(dir.path().join("\u{FFFD}.txt"), "needle-valid-utf8\n").unwrap();
        fs::write(
            dir.path().join(OsStr::from_bytes(b"\xff.txt")),
            "needle-invalid-utf8\n",
        )
        .unwrap();
        let bad_dir = dir.path().join(OsStr::from_bytes(b"\xfe_dir"));
        fs::create_dir_all(&bad_dir).unwrap();
        fs::write(bad_dir.join("inside.txt"), "needle-inside-bad-dir\n").unwrap();

        let srv = WorkerMcpServer::new(WorkspaceJail::new(dir.path()).unwrap());
        let (_, list_resp) = srv
            .handle_rpc(&json!({
                "jsonrpc": "2.0",
                "id": 1,
                "method": "tools/call",
                "params": { "name": "list_dir", "arguments": {} }
            }))
            .await;
        assert_eq!(list_resp["result"]["isError"], json!(true), "{list_resp}");
        assert!(
            list_resp["result"]["content"][0]["text"]
                .as_str()
                .unwrap()
                .contains("non_utf8_filename"),
            "expected explicit non_utf8_filename error: {list_resp}"
        );

        let (_, search_resp) = srv
            .handle_rpc(&json!({
                "jsonrpc": "2.0",
                "id": 2,
                "method": "tools/call",
                "params": { "name": "search_files", "arguments": { "pattern": "needle" } }
            }))
            .await;
        assert_eq!(
            search_resp["result"]["isError"],
            json!(false),
            "{search_resp}"
        );
        let parsed: Value = serde_json::from_str(
            search_resp["result"]["content"][0]["text"]
                .as_str()
                .unwrap(),
        )
        .unwrap();
        assert_eq!(
            parsed,
            json!({
                "matches": [
                    { "path": "\u{FFFD}.txt", "line": 1, "text": "needle-valid-utf8" }
                ],
                "incomplete": {
                    "matches": 1,
                    "files_scanned": 1,
                    "hit_match_limit": false,
                    "hit_file_limit": false,
                    "hit_dir_entry_limit": false,
                    "skipped_files": 0,
                    "skipped_non_utf8_paths": 2,
                    "excluded_dirs_skipped": 0
                }
            })
        );

        let recovered_path = parsed["matches"][0]["path"].as_str().unwrap();
        let (_, read_resp) = srv
            .handle_rpc(&json!({
                "jsonrpc": "2.0",
                "id": 3,
                "method": "tools/call",
                "params": { "name": "read_file", "arguments": { "path": recovered_path } }
            }))
            .await;
        assert_eq!(read_resp["result"]["isError"], json!(false), "{read_resp}");
        assert_eq!(
            read_resp["result"]["content"][0]["text"].as_str(),
            Some("needle-valid-utf8\n")
        );
    }

    #[cfg(unix)]
    #[tokio::test]
    async fn write_file_rejects_existing_named_pipe_without_replacing_it() {
        use std::ffi::CString;
        use std::os::unix::ffi::OsStrExt;
        use std::os::unix::fs::FileTypeExt;

        let dir = tempfile::tempdir().unwrap();
        let fifo_path = dir.path().join("gate.fifo");
        let fifo_cstr = CString::new(fifo_path.as_os_str().as_bytes()).unwrap();
        let rc = unsafe { libc::mkfifo(fifo_cstr.as_ptr(), 0o600) };
        assert_eq!(rc, 0, "mkfifo failed: {}", std::io::Error::last_os_error());
        assert!(
            fs::symlink_metadata(&fifo_path)
                .unwrap()
                .file_type()
                .is_fifo(),
            "test setup must create a named pipe"
        );

        let srv = WorkerMcpServer::new(WorkspaceJail::new(dir.path()).unwrap());
        let (_, resp) = srv
            .handle_rpc(&json!({
                "jsonrpc": "2.0",
                "id": 1,
                "method": "tools/call",
                "params": {
                    "name": "write_file",
                    "arguments": { "path": "gate.fifo", "content": "overwritten\n" }
                }
            }))
            .await;

        assert_eq!(resp["result"]["isError"], json!(true), "{resp}");
        assert!(
            resp["result"]["content"][0]["text"]
                .as_str()
                .unwrap_or_default()
                .contains("not_a_file"),
            "expected not_a_file rejection: {resp}"
        );
        assert!(
            fs::symlink_metadata(&fifo_path)
                .unwrap()
                .file_type()
                .is_fifo(),
            "named pipe must remain intact after rejected write_file"
        );
    }

    #[tokio::test]
    async fn bounded_workspace_reader_stops_at_2mib_plus_one_and_tools_reject_or_skip_oversized_files()
     {
        struct FiniteCountingReader {
            remaining: usize,
            byte: u8,
            bytes_read: Arc<AtomicU64>,
        }
        impl Read for FiniteCountingReader {
            fn read(&mut self, buf: &mut [u8]) -> std::io::Result<usize> {
                let n = buf.len().min(self.remaining);
                buf[..n].fill(self.byte);
                self.remaining -= n;
                self.bytes_read.fetch_add(n as u64, Ordering::Relaxed);
                Ok(n)
            }
        }

        let counter = Arc::new(AtomicU64::new(0));
        let err = read_bounded_utf8_from(
            FiniteCountingReader {
                remaining: (MAX_FILE_READ_BYTES as usize) + 64 * 1024,
                byte: b'a',
                bytes_read: counter.clone(),
            },
            MAX_FILE_READ_BYTES,
        )
        .unwrap_err();
        assert!(matches!(err, BoundedReadError::TooLarge));
        assert_eq!(counter.load(Ordering::Relaxed), MAX_FILE_READ_BYTES + 1);

        let exact_ok = read_bounded_utf8_from(
            vec![b'x'; MAX_FILE_READ_BYTES as usize].as_slice(),
            MAX_FILE_READ_BYTES,
        )
        .unwrap();
        assert_eq!(exact_ok.len(), MAX_FILE_READ_BYTES as usize);

        let dir = tempfile::tempdir().unwrap();
        let big = dir.path().join("big.txt");
        let small = dir.path().join("small.txt");
        let mut oversized = vec![b'a'; MAX_FILE_READ_BYTES as usize + 1];
        oversized[..6].copy_from_slice(b"needle");
        fs::write(&big, &oversized).unwrap();
        fs::write(&small, "needle\n").unwrap();

        let srv = WorkerMcpServer::new(WorkspaceJail::new(dir.path()).unwrap());
        let (_, read_resp) = srv
            .handle_rpc(&json!({
                "jsonrpc": "2.0",
                "id": 1,
                "method": "tools/call",
                "params": { "name": "read_file", "arguments": { "path": "big.txt" } }
            }))
            .await;
        assert_eq!(read_resp["result"]["isError"], json!(true), "{read_resp}");
        assert!(
            read_resp["result"]["content"][0]["text"]
                .as_str()
                .unwrap_or_default()
                .contains("file_too_large")
        );

        let (_, edit_resp) = srv
            .handle_rpc(&json!({
                "jsonrpc": "2.0",
                "id": 2,
                "method": "tools/call",
                "params": {
                    "name": "edit_file",
                    "arguments": { "path": "big.txt", "target": "needle", "replacement": "pin" }
                }
            }))
            .await;
        assert_eq!(edit_resp["result"]["isError"], json!(true), "{edit_resp}");
        assert!(
            edit_resp["result"]["content"][0]["text"]
                .as_str()
                .unwrap_or_default()
                .contains("file_too_large")
        );

        let (_, search_resp) = srv
            .handle_rpc(&json!({
                "jsonrpc": "2.0",
                "id": 3,
                "method": "tools/call",
                "params": { "name": "search_files", "arguments": { "pattern": "needle" } }
            }))
            .await;
        assert_eq!(
            search_resp["result"]["isError"],
            json!(false),
            "{search_resp}"
        );
        let parsed: Value = serde_json::from_str(
            search_resp["result"]["content"][0]["text"]
                .as_str()
                .unwrap(),
        )
        .unwrap();
        assert_eq!(
            parsed["matches"],
            json!([{ "path": "small.txt", "line": 1, "text": "needle" }])
        );
        assert_eq!(parsed["incomplete"]["skipped_files"], json!(1));
    }

    #[cfg(unix)]
    #[tokio::test]
    async fn run_command_kills_detached_background_child_after_shell_exit() {
        use std::io::Read;
        use std::os::unix::fs::OpenOptionsExt;

        async fn wait_fifo_ready_then_eof(fifo_file: &mut std::fs::File) {
            let mut saw_ready = false;
            let deadline = tokio::time::Instant::now() + Duration::from_secs(2);
            let mut buf = [0u8; 8];
            loop {
                match fifo_file.read(&mut buf) {
                    Ok(0) => {
                        assert!(saw_ready, "FIFO closed before readiness byte was read");
                        break;
                    }
                    Ok(n) => {
                        assert!(buf[..n].iter().all(|&b| b == b'R'));
                        saw_ready = true;
                    }
                    Err(err) if err.kind() == std::io::ErrorKind::WouldBlock => {}
                    Err(err) => panic!("unexpected FIFO read error: {err}"),
                }
                assert!(
                    tokio::time::Instant::now() < deadline,
                    "detached background child holding FIFO FD remained alive after run_command exit"
                );
                tokio::time::sleep(Duration::from_millis(10)).await;
            }
        }

        let dir = tempfile::tempdir().unwrap();
        let fifo_path = dir.path().join("bg_alive.fifo");
        let c_fifo = std::ffi::CString::new(fifo_path.as_os_str().as_encoded_bytes()).unwrap();
        assert_eq!(unsafe { libc::mkfifo(c_fifo.as_ptr(), 0o600) }, 0);
        let mut fifo_file = std::fs::OpenOptions::new()
            .read(true)
            .custom_flags(libc::O_NONBLOCK)
            .open(&fifo_path)
            .unwrap();

        let srv = WorkerMcpServer::with_shell(WorkspaceJail::new(dir.path()).unwrap(), true);
        let (_, resp) = srv
            .handle_rpc(&json!({
                "jsonrpc": "2.0",
                "id": 1,
                "method": "tools/call",
                "params": {
                    "name": "run_command",
                    "arguments": {
                        "command": "exec 3>bg_alive.fifo; printf 'R' >&3; ( exec </dev/null >/dev/null 2>&1; sleep 5 ) &"
                    }
                }
            }))
            .await;
        assert_eq!(resp["result"]["isError"], json!(false), "{resp}");
        let text = resp["result"]["content"][0]["text"].as_str().unwrap();
        assert!(text.contains("exit_code=0"), "{text}");

        // Wait briefly for kernel process teardown; EOF on the FIFO proves the detached
        // background child holding FD 3 was killed before run_command returned.
        wait_fifo_ready_then_eof(&mut fifo_file).await;

        // Also verify a background child that inherits captured stdout/stderr pipes does not
        // hang run_command until timeout_secs and is killed immediately after shell exit.
        let inherited_fifo_path = dir.path().join("bg_inherited.fifo");
        let c_inherited =
            std::ffi::CString::new(inherited_fifo_path.as_os_str().as_encoded_bytes()).unwrap();
        assert_eq!(unsafe { libc::mkfifo(c_inherited.as_ptr(), 0o600) }, 0);
        let mut inherited_fifo = std::fs::OpenOptions::new()
            .read(true)
            .custom_flags(libc::O_NONBLOCK)
            .open(&inherited_fifo_path)
            .unwrap();

        let (_, inherited_resp) = srv
            .handle_rpc(&json!({
                "jsonrpc": "2.0",
                "id": 2,
                "method": "tools/call",
                "params": {
                    "name": "run_command",
                    "arguments": {
                        "command": "exec 3>bg_inherited.fifo; printf 'R' >&3; printf 'shell-done\\n'; sleep 20 &",
                        "timeout_secs": 2
                    }
                }
            }))
            .await;
        assert_eq!(
            inherited_resp["result"]["isError"],
            json!(false),
            "{inherited_resp}"
        );
        let inherited_text = inherited_resp["result"]["content"][0]["text"]
            .as_str()
            .unwrap();
        assert!(inherited_text.contains("exit_code=0"), "{inherited_text}");
        assert!(inherited_text.contains("shell-done"), "{inherited_text}");
        wait_fifo_ready_then_eof(&mut inherited_fifo).await;
    }

    #[tokio::test]
    async fn write_file_rejects_directory_form_path_without_overwriting_existing_file() {
        let dir = tempfile::tempdir().unwrap();
        let notes = dir.path().join("notes");
        std::fs::write(&notes, "original").unwrap();

        let srv = WorkerMcpServer::new(WorkspaceJail::new(dir.path()).unwrap());
        for bad_path in ["notes/", "notes/."] {
            let (_, resp) = srv
                .handle_rpc(&json!({
                    "jsonrpc": "2.0",
                    "id": 1,
                    "method": "tools/call",
                    "params": {
                        "name": "write_file",
                        "arguments": { "path": bad_path, "content": "overwritten" }
                    }
                }))
                .await;
            assert_eq!(
                resp["result"]["isError"],
                json!(true),
                "expected directory-form write_file({bad_path:?}) to fail: {resp}"
            );
            let msg = resp["result"]["content"][0]["text"]
                .as_str()
                .unwrap_or_default();
            assert!(
                msg.contains("not_a_file"),
                "expected not_a_file error for {bad_path:?}, got: {msg}"
            );
        }

        assert_eq!(std::fs::read_to_string(&notes).unwrap(), "original");
    }
}
