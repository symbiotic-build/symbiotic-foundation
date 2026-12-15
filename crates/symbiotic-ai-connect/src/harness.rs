//! `symbiotic-agent-harness`: thin worker-side sandboxed harness.
//!
//! Enforces a canonical `WorkspaceJail`, executes local workspace MCP tools
//! (`read_file`, `write_file`, `edit_file`, `list_dir`, `search_files`, `run_command`),
//! and connects over HTTP/2 `h2c` to `POST /agent/streams/ai-connect` (via `ai.sock` or
//! directly to `symbiotic-ai-connection-service`) to process bidirectional `McpRequest` frames.

use crate::{
    AiError, NdjsonReader, Result,
    protocol::{self, ClientFrame, InvokeRequest, Mode, ServerFrame, UsageReport},
};
use bytes::Bytes;
use futures_util::stream::poll_fn;
use http_body_util::StreamBody;
use hyper::{Method, Request, StatusCode, body::Frame, header};
use hyper_util::rt::{TokioExecutor, TokioIo};
use serde::{Deserialize, Serialize};
use serde_json::{Value, json};
use std::{
    fs,
    path::{Component, Path, PathBuf},
    process::Stdio,
    sync::Arc,
    time::Duration,
};
use tokio::{
    net::UnixStream,
    sync::{Mutex, Semaphore, mpsc},
};

const MAX_FILE_READ_BYTES: u64 = 2 * 1024 * 1024;
const MAX_FILE_WRITE_BYTES: usize = 2 * 1024 * 1024;
const MAX_SEARCH_MATCHES: usize = 200;
const MAX_SEARCH_FILES: usize = 2000;
const MAX_CMD_OUTPUT_BYTES: usize = 64 * 1024;
const MAX_SERVER_LINE_BYTES: usize = 8 * 1024 * 1024;
const MAX_CONCURRENT_MCP_TASKS: usize = 16;
const DEFAULT_CMD_TIMEOUT_SECS: u64 = 30;
const MAX_CMD_TIMEOUT_SECS: u64 = 120;

/// Canonical workspace confinement enforcing zero traversal or symlink escapes.
#[derive(Clone, Debug)]
pub struct WorkspaceJail {
    root: PathBuf,
}

impl WorkspaceJail {
    /// Open a jail rooted at `root` (canonicalized at construction time).
    pub fn new(root: impl AsRef<Path>) -> Result<Self> {
        let canon = fs::canonicalize(root.as_ref())
            .map_err(|e| AiError::Harness(format!("workspace_root_invalid: {e}")))?;
        if !canon.is_dir() {
            return Err(AiError::Harness("workspace_root_not_directory".into()));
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
            .map_err(|e| AiError::Harness(format!("path_not_accessible ({raw}): {e}")))?;
        if !canon.starts_with(&self.root) {
            return Err(AiError::Harness(format!("path_escapes_workspace: {raw}")));
        }
        Ok(canon)
    }

    /// Resolve a target path for write/create, rejecting `..` traversal or symlink escapes.
    pub fn resolve_for_write(&self, raw: &str) -> Result<PathBuf> {
        let joined = self.join_checked(raw)?;
        if joined.exists() {
            return self.resolve_existing(raw);
        }
        if let Ok(meta) = fs::symlink_metadata(&joined)
            && meta.file_type().is_symlink()
        {
            return Err(AiError::Harness(format!("refusing_symlink_target: {raw}")));
        }

        let mut cursor = joined.as_path();
        let mut missing = Vec::new();
        while !cursor.exists() {
            let Some(name) = cursor.file_name() else {
                return Err(AiError::Harness(format!("invalid_target_path: {raw}")));
            };
            missing.push(name.to_os_string());
            cursor = cursor
                .parent()
                .ok_or_else(|| AiError::Harness(format!("invalid_target_path: {raw}")))?;
        }
        let canon_ancestor = fs::canonicalize(cursor)
            .map_err(|e| AiError::Harness(format!("ancestor_invalid ({raw}): {e}")))?;
        if !canon_ancestor.starts_with(&self.root) {
            return Err(AiError::Harness(format!("path_escapes_workspace: {raw}")));
        }
        let mut resolved = canon_ancestor;
        for seg in missing.into_iter().rev() {
            resolved.push(seg);
        }
        Ok(resolved)
    }

    fn join_checked(&self, raw: &str) -> Result<PathBuf> {
        let trimmed = raw.trim();
        if trimmed.is_empty() || trimmed.bytes().any(|b| b == 0) {
            return Err(AiError::Harness("invalid_or_empty_path".into()));
        }
        let p = Path::new(trimmed);
        if p.components()
            .any(|c| matches!(c, Component::ParentDir | Component::Prefix(_)))
        {
            return Err(AiError::Harness(format!("parent_dir_forbidden: {raw}")));
        }
        if p.is_absolute() {
            let canon_or_lex = if p.exists() {
                fs::canonicalize(p).unwrap_or_else(|_| p.to_path_buf())
            } else {
                p.to_path_buf()
            };
            if !canon_or_lex.starts_with(&self.root) {
                return Err(AiError::Harness(format!("path_escapes_workspace: {raw}")));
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
    cmd_lock: Arc<Mutex<()>>,
}

impl WorkerMcpServer {
    pub fn new(jail: WorkspaceJail) -> Self {
        Self {
            jail,
            cmd_lock: Arc::new(Mutex::new(())),
        }
    }

    /// Advertised tool names sent in `InvokeRequest::mcp_tools`.
    pub fn tool_names() -> Vec<String> {
        vec![
            "read_file".into(),
            "write_file".into(),
            "edit_file".into(),
            "list_dir".into(),
            "search_files".into(),
            "run_command".into(),
        ]
    }

    /// Handle a single MCP JSON-RPC request and return `(http_status, response_json)`.
    pub async fn handle_rpc(&self, rpc: &Value) -> (u16, Value) {
        let id = rpc.get("id").cloned();
        let method = rpc.get("method").and_then(Value::as_str).unwrap_or("");
        let params = rpc.get("params").unwrap_or(&Value::Null);

        if id.is_none() || method.starts_with("notifications/") {
            return (202, Value::Null);
        }
        let id = id.unwrap();
        let result = match method {
            "initialize" => Ok(json!({
                "protocolVersion": "2024-11-05",
                "capabilities": { "tools": {} },
                "serverInfo": {
                    "name": "symbiotic-worker-mcp",
                    "version": env!("CARGO_PKG_VERSION"),
                }
            })),
            "tools/list" => Ok(json!({ "tools": tool_definitions() })),
            "tools/call" => {
                let name = params.get("name").and_then(Value::as_str).unwrap_or("");
                let args = params.get("arguments").unwrap_or(&Value::Null);
                match self.call_tool(name, args).await {
                    Ok(text) => Ok(json!({
                        "content": [{ "type": "text", "text": text }],
                        "isError": false,
                    })),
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
            "write_file" => self.tool_write_file(args),
            "edit_file" => self.tool_edit_file(args),
            "list_dir" => self.tool_list_dir(args),
            "search_files" => self.tool_search_files(args),
            "run_command" => self.tool_run_command(args).await,
            other => Err(AiError::Harness(format!("unknown_tool: {other}"))),
        }
    }

    fn tool_read_file(&self, args: &Value) -> Result<String> {
        let raw = args
            .get("path")
            .and_then(Value::as_str)
            .ok_or_else(|| AiError::Harness("read_file requires 'path'".into()))?;
        let path = self.jail.resolve_existing(raw)?;
        let meta = fs::metadata(&path)?;
        if !meta.is_file() {
            return Err(AiError::Harness(format!("not_a_file: {raw}")));
        }
        if meta.len() > MAX_FILE_READ_BYTES {
            return Err(AiError::Harness(format!("file_too_large: {raw}")));
        }
        let content = fs::read_to_string(&path)?;
        let start = args
            .get("start_line")
            .and_then(Value::as_u64)
            .map(|n| n.max(1) as usize);
        let end = args
            .get("end_line")
            .and_then(Value::as_u64)
            .map(|n| n as usize);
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

    fn tool_write_file(&self, args: &Value) -> Result<String> {
        let raw = args
            .get("path")
            .and_then(Value::as_str)
            .ok_or_else(|| AiError::Harness("write_file requires 'path'".into()))?;
        let content = args
            .get("content")
            .and_then(Value::as_str)
            .ok_or_else(|| AiError::Harness("write_file requires 'content'".into()))?;
        if content.len() > MAX_FILE_WRITE_BYTES {
            return Err(AiError::Harness("write_file exceeds 2 MiB cap".into()));
        }
        let path = self.jail.resolve_for_write(raw)?;
        if let Some(parent) = path.parent() {
            fs::create_dir_all(parent)?;
        }
        fs::write(&path, content.as_bytes())?;
        Ok(format!("wrote {} bytes to {raw}", content.len()))
    }

    fn tool_edit_file(&self, args: &Value) -> Result<String> {
        let raw = args
            .get("path")
            .and_then(Value::as_str)
            .ok_or_else(|| AiError::Harness("edit_file requires 'path'".into()))?;
        let target = args
            .get("target")
            .and_then(Value::as_str)
            .ok_or_else(|| AiError::Harness("edit_file requires 'target'".into()))?;
        if target.is_empty() {
            return Err(AiError::Harness(
                "edit_file requires non-empty 'target'".into(),
            ));
        }
        let replacement = args
            .get("replacement")
            .and_then(Value::as_str)
            .ok_or_else(|| AiError::Harness("edit_file requires 'replacement'".into()))?;
        let path = self.jail.resolve_existing(raw)?;
        let meta = fs::metadata(&path)?;
        if meta.len() > MAX_FILE_READ_BYTES {
            return Err(AiError::Harness(format!("file_too_large: {raw}")));
        }
        let content = fs::read_to_string(&path)?;
        let count = content.matches(target).count();
        if count == 0 {
            return Err(AiError::Harness(format!("target_not_found in {raw}")));
        }
        if count > 1 {
            return Err(AiError::Harness(format!(
                "target_ambiguous ({count} matches) in {raw}"
            )));
        }
        let updated = content.replacen(target, replacement, 1);
        if updated.len() > MAX_FILE_WRITE_BYTES {
            return Err(AiError::Harness("edit_file exceeds 2 MiB cap".into()));
        }
        fs::write(&path, updated.as_bytes())?;
        Ok(format!("edited {raw}"))
    }

    fn tool_list_dir(&self, args: &Value) -> Result<String> {
        let raw = args.get("path").and_then(Value::as_str).unwrap_or(".");
        let path = self.jail.resolve_existing(raw)?;
        if !path.is_dir() {
            return Err(AiError::Harness(format!("not_a_directory: {raw}")));
        }
        let mut entries = Vec::new();
        for entry in fs::read_dir(&path)? {
            let entry = entry?;
            let name = entry.file_name().to_string_lossy().into_owned();
            let is_dir = entry.file_type()?.is_dir();
            entries.push(if is_dir { format!("{name}/") } else { name });
        }
        entries.sort();
        Ok(entries.join("\n"))
    }

    fn tool_search_files(&self, args: &Value) -> Result<String> {
        let pattern = args
            .get("pattern")
            .and_then(Value::as_str)
            .ok_or_else(|| AiError::Harness("search_files requires 'pattern'".into()))?;
        if pattern.is_empty() {
            return Err(AiError::Harness(
                "search_files requires non-empty 'pattern'".into(),
            ));
        }
        let raw = args.get("path").and_then(Value::as_str).unwrap_or(".");
        let base = self.jail.resolve_existing(raw)?;
        let mut matches = Vec::new();
        let mut scanned_files = 0usize;
        self.search_walk(&base, pattern, &mut matches, &mut scanned_files)?;
        Ok(matches.join("\n"))
    }

    fn search_walk(
        &self,
        dir: &Path,
        pattern: &str,
        out: &mut Vec<String>,
        scanned_files: &mut usize,
    ) -> Result<()> {
        if out.len() >= MAX_SEARCH_MATCHES || *scanned_files >= MAX_SEARCH_FILES {
            return Ok(());
        }
        let mut entries: Vec<_> = fs::read_dir(dir)?.filter_map(|e| e.ok()).collect();
        entries.sort_by_key(|e| e.file_name());
        for entry in entries {
            if out.len() >= MAX_SEARCH_MATCHES || *scanned_files >= MAX_SEARCH_FILES {
                break;
            }
            let name = entry.file_name();
            if name == ".git" || name == "target" {
                continue;
            }
            let Ok(ft) = entry.file_type() else {
                continue;
            };
            if ft.is_symlink() {
                continue;
            }
            let path = entry.path();
            if ft.is_dir() {
                self.search_walk(&path, pattern, out, scanned_files)?;
            } else if ft.is_file() {
                *scanned_files += 1;
                let Ok(meta) = entry.metadata() else {
                    continue;
                };
                if meta.len() > MAX_FILE_READ_BYTES {
                    continue;
                }
                let Ok(text) = fs::read_to_string(&path) else {
                    continue;
                };
                let rel = path.strip_prefix(&self.jail.root).unwrap_or(&path);
                for (idx, line) in text.lines().enumerate() {
                    if line.contains(pattern) {
                        out.push(format!("{}:{}:{}", rel.display(), idx + 1, line));
                        if out.len() >= MAX_SEARCH_MATCHES {
                            break;
                        }
                    }
                }
            }
        }
        Ok(())
    }

    async fn tool_run_command(&self, args: &Value) -> Result<String> {
        let command = args
            .get("command")
            .and_then(Value::as_str)
            .ok_or_else(|| AiError::Harness("run_command requires 'command'".into()))?;
        let timeout_secs = args
            .get("timeout_secs")
            .and_then(Value::as_u64)
            .unwrap_or(DEFAULT_CMD_TIMEOUT_SECS)
            .clamp(1, MAX_CMD_TIMEOUT_SECS);

        let _lock = self.cmd_lock.lock().await;
        let mut cmd = tokio::process::Command::new("/bin/sh");
        cmd.arg("-c")
            .arg(command)
            .current_dir(&self.jail.root)
            .stdin(Stdio::null())
            .stdout(Stdio::piped())
            .stderr(Stdio::piped())
            .kill_on_drop(true);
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
        let child = cmd.spawn()?;
        let output =
            tokio::time::timeout(Duration::from_secs(timeout_secs), child.wait_with_output())
                .await
                .map_err(|_| AiError::Harness("command_timed_out".into()))??;

        let stdout = cap_utf8(&output.stdout, MAX_CMD_OUTPUT_BYTES);
        let stderr = cap_utf8(&output.stderr, MAX_CMD_OUTPUT_BYTES);
        let code = output.status.code().unwrap_or(-1);
        Ok(format!(
            "exit_code={code}\n--- stdout ---\n{stdout}\n--- stderr ---\n{stderr}"
        ))
    }
}

fn cap_utf8(bytes: &[u8], limit: usize) -> String {
    let slice = if bytes.len() > limit {
        &bytes[..limit]
    } else {
        bytes
    };
    let mut text = String::from_utf8_lossy(slice).into_owned();
    if bytes.len() > limit {
        text.push_str("\n...[truncated]");
    }
    text
}

fn tool_definitions() -> Value {
    json!([
        {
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
        },
        {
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
        },
        {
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
        },
        {
            "name": "list_dir",
            "description": "List entries in a directory inside the workspace.",
            "inputSchema": {
                "type": "object",
                "properties": {
                    "path": { "type": "string" }
                }
            }
        },
        {
            "name": "search_files",
            "description": "Search workspace text files for an exact substring pattern.",
            "inputSchema": {
                "type": "object",
                "properties": {
                    "pattern": { "type": "string" },
                    "path": { "type": "string" }
                },
                "required": ["pattern"]
            }
        },
        {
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
        }
    ])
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

/// Client connecting from a worker sandbox over HTTP/2 `h2c` to `ai.sock` or `service.sock`.
pub struct HarnessClient;

impl HarnessClient {
    /// Execute one invocation end-to-end, serving `McpRequest` calls via `server` concurrently.
    pub async fn invoke(
        socket_path: &Path,
        workspace_root: &Path,
        run_id_header: Option<&str>,
        mut request: InvokeRequest,
    ) -> Result<HarnessResult> {
        request.validate()?;
        let jail = WorkspaceJail::new(workspace_root)?;
        let mcp_server = WorkerMcpServer::new(jail);
        if request.mcp_tools.is_empty() && request.mode == Mode::McpBridge {
            request.mcp_tools = WorkerMcpServer::tool_names();
        }

        let stream = UnixStream::connect(socket_path)
            .await
            .map_err(|e| AiError::Harness(format!("connect {}: {e}", socket_path.display())))?;
        let (mut sender, conn) =
            hyper::client::conn::http2::handshake(TokioExecutor::new(), TokioIo::new(stream))
                .await
                .map_err(|e| AiError::Harness(format!("h2c handshake failed: {e}")))?;
        let conn_task = tokio::spawn(conn);

        let (tx, mut rx) = mpsc::channel::<ClientFrame>(64);
        let body_stream = poll_fn(move |cx| match rx.poll_recv(cx) {
            std::task::Poll::Ready(Some(frame)) => {
                let mut line = serde_json::to_string(&frame)
                    .map_err(|e| std::io::Error::other(e.to_string()))?;
                line.push('\n');
                std::task::Poll::Ready(Some(Ok::<_, std::io::Error>(Frame::data(Bytes::from(
                    line,
                )))))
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
            .map_err(|e| AiError::Harness(format!("build_request: {e}")))?;

        tx.send(ClientFrame::Invoke(request))
            .await
            .map_err(|_| AiError::Harness("send_invoke_failed".into()))?;

        let response = sender
            .send_request(http_req)
            .await
            .map_err(|e| AiError::Harness(format!("send_request_failed: {e}")))?;
        if response.status() != StatusCode::OK {
            let reason = response
                .headers()
                .get(protocol::ERROR)
                .and_then(|v| v.to_str().ok())
                .unwrap_or("ai_connect_rejected")
                .to_string();
            return Err(AiError::Harness(format!(
                "http {}: {reason}",
                response.status()
            )));
        }

        let mut reader = NdjsonReader::new(response.into_body(), MAX_SERVER_LINE_BYTES);
        let mut run_id = run_id_header.unwrap_or("unknown").to_string();
        let mut family = String::new();
        let mut account_id = String::new();
        let mut driver = String::new();
        let mut mcp_tasks = tokio::task::JoinSet::new();
        let mcp_sem = Arc::new(Semaphore::new(MAX_CONCURRENT_MCP_TASKS));

        let final_outcome = loop {
            let Some(line) = reader.next_line().await? else {
                return Err(AiError::Harness("stream_closed_before_completed".into()));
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
                    let srv = mcp_server.clone();
                    let reply_tx = tx.clone();
                    let sem = mcp_sem.clone();
                    mcp_tasks.spawn(async move {
                        let Ok(_permit) = sem.acquire_owned().await else {
                            return;
                        };
                        let (status, resp_body) = srv.handle_rpc(&body).await;
                        let _ = reply_tx
                            .send(ClientFrame::McpResponse {
                                id,
                                status,
                                body: resp_body,
                            })
                            .await;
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
                    break Err(AiError::Driver(format!("{code}: {message}")));
                }
                ServerFrame::TextDelta { .. }
                | ServerFrame::ToolEvent { .. }
                | ServerFrame::Usage(_) => {}
            }
        };

        mcp_tasks.abort_all();
        drop(tx);
        conn_task.abort();
        final_outcome
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::{
        drivers::DriverKind,
        service::{AccountConfig, ServiceConfig, start},
        vault::Environment,
    };
    use std::collections::BTreeMap;

    #[test]
    fn workspace_jail_blocks_traversal_symlink_escape_and_oversized_writes() {
        let dir = tempfile::tempdir().unwrap();
        let ws = dir.path().join("ws");
        let outside = dir.path().join("outside");
        fs::create_dir_all(&ws).unwrap();
        fs::create_dir_all(&outside).unwrap();
        fs::write(outside.join("secret.txt"), "top-secret").unwrap();
        fs::write(ws.join("inside.txt"), "ok").unwrap();

        std::os::unix::fs::symlink(outside.join("secret.txt"), ws.join("escape.txt")).unwrap();

        let jail = WorkspaceJail::new(&ws).unwrap();
        assert!(jail.resolve_existing("inside.txt").is_ok());
        assert!(jail.resolve_existing("a\0b").is_err());
        assert!(jail.resolve_existing("../outside/secret.txt").is_err());
        assert!(jail.resolve_for_write("../outside/new.txt").is_err());
        assert!(jail.resolve_existing("escape.txt").is_err());
        assert!(jail.resolve_for_write("escape.txt").is_err());
        assert!(jail.resolve_for_write("sub/created.txt").is_ok());
    }

    #[tokio::test]
    async fn worker_mcp_server_exercises_all_tools_and_scrubs_secrets() {
        let dir = tempfile::tempdir().unwrap();
        let jail = WorkspaceJail::new(dir.path()).unwrap();
        let srv = WorkerMcpServer::new(jail);

        let write_resp = srv
            .handle_rpc(&json!({
                "jsonrpc": "2.0", "id": 1, "method": "tools/call",
                "params": {"name": "write_file", "arguments": {"path": "src/a.txt", "content": "alpha\nbeta\n"}}
            }))
            .await;
        assert_eq!(write_resp.0, 200);
        assert_eq!(write_resp.1["result"]["isError"], json!(false));

        let edit_resp = srv
            .handle_rpc(&json!({
                "jsonrpc": "2.0", "id": 2, "method": "tools/call",
                "params": {"name": "edit_file", "arguments": {"path": "src/a.txt", "target": "beta", "replacement": "gamma"}}
            }))
            .await;
        assert_eq!(edit_resp.1["result"]["isError"], json!(false));

        let search_resp = srv
            .handle_rpc(&json!({
                "jsonrpc": "2.0", "id": 3, "method": "tools/call",
                "params": {"name": "search_files", "arguments": {"pattern": "gamma"}}
            }))
            .await;
        assert!(
            search_resp.1["result"]["content"][0]["text"]
                .as_str()
                .unwrap()
                .contains("src/a.txt:2:gamma")
        );

        let empty_search = srv
            .handle_rpc(&json!({
                "jsonrpc": "2.0", "id": 4, "method": "tools/call",
                "params": {"name": "search_files", "arguments": {"pattern": ""}}
            }))
            .await;
        assert_eq!(empty_search.1["result"]["isError"], json!(true));

        let cmd_resp = srv
            .handle_rpc(&json!({
                "jsonrpc": "2.0", "id": 5, "method": "tools/call",
                "params": {"name": "run_command", "arguments": {"command": "printf '%s' \"${OPENAI_API_KEY:-scrubbed}:${SYMBIOTIC_VAULT_KEY:-scrubbed}\""}}
            }))
            .await;
        assert!(
            cmd_resp.1["result"]["content"][0]["text"]
                .as_str()
                .unwrap()
                .contains("scrubbed:scrubbed")
        );
    }

    #[tokio::test]
    async fn full_duplex_harness_service_mcp_bridge_reads_workspace_file() {
        use std::os::unix::fs::PermissionsExt;

        let dir = tempfile::tempdir().unwrap();
        let ws = dir.path().join("workspace");
        fs::create_dir_all(&ws).unwrap();
        fs::write(ws.join("note.txt"), "BRIDGE_VERIFIED_99").unwrap();

        let fake_agy = dir.path().join("fake-agy.sh");
        let script = r#"#!/bin/sh
while IFS= read -r line; do
  case "$line" in
    *'"method":"initialize"'*)
      printf '%s\n' '{"jsonrpc":"2.0","id":1,"result":{"protocolVersion":1}}'
      ;;
    *'"method":"session/new"'*)
      MCP_URL=$(printf '%s' "$line" | sed -n 's/.*"url":"\([^"]*\)".*/\1/p')
      TOKEN=$(printf '%s' "$line" | sed -n 's/.*"value":"Bearer \([^"]*\)".*/\1/p')
      printf '%s\n' '{"jsonrpc":"2.0","id":2,"result":{"sessionId":"s1"}}'
      ;;
    *'"method":"session/set_model"'*)
      printf '%s\n' '{"jsonrpc":"2.0","id":3,"result":{}}'
      ;;
    *'"method":"session/prompt"'*)
      RESP=$(curl -sS -X POST "$MCP_URL" \
        -H "Authorization: Bearer $TOKEN" \
        -H "Content-Type: application/json" \
        -d '{"jsonrpc":"2.0","id":"mcp-1","method":"tools/call","params":{"name":"read_file","arguments":{"path":"note.txt"}}}')
      TEXT=$(printf '%s' "$RESP" | sed -n 's/.*"text":"\([^"]*\)".*/\1/p')
      printf '{"jsonrpc":"2.0","id":4,"result":{"stopReason":"end_turn","response":"%s","usage":{"inputTokens":9,"outputTokens":4,"totalTokens":13}}}\n' "$TEXT"
      ;;
  esac
done
"#;
        fs::write(&fake_agy, script).unwrap();
        fs::set_permissions(&fake_agy, fs::Permissions::from_mode(0o755)).unwrap();

        let cfg = ServiceConfig {
            listen_socket: dir.path().join("svc.sock"),
            socket_mode: 0o600,
            vault_dir: None,
            environment: Environment::Development,
            vault_key_file: None,
            runtime_root: dir.path().join("runtime"),
            ledger_path: dir.path().join("ledger.jsonl"),
            egress_proxy: None,
            accounts: vec![AccountConfig {
                id: "agy-1".into(),
                family: "agy".into(),
                driver: DriverKind::AgyAcp,
                binary: Some(fake_agy),
                home_dir: None,
                vault_secret: None,
                api_base: None,
                default_model: Some("gemini-4-carbon-low".into()),
                egress_proxy: None,
                env: BTreeMap::new(),
                max_in_flight: 1,
                cooldown_secs: 60,
                enabled: true,
            }],
        };

        let running = start(cfg, None).await.unwrap();
        let res = HarnessClient::invoke(
            running.socket_path(),
            &ws,
            Some("run-duplex-test"),
            InvokeRequest {
                family: "agy".into(),
                model: None,
                mode: Mode::McpBridge,
                prompt: "read note.txt".into(),
                system_prompt_append: None,
                json_schema: None,
                timeout_secs: Some(10),
                mcp_tools: vec![],
            },
        )
        .await
        .unwrap();

        assert_eq!(res.response, "BRIDGE_VERIFIED_99");
        assert_eq!(res.usage.total_tokens, 13);
        running.shutdown().await;
    }
}
