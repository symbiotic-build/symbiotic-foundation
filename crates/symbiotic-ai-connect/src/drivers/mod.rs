//! AI backend drivers for `symbiotic-ai-connection-service`.
//!
//! Each driver isolates host credentials and filesystem state from worker sandboxes,
//! emits normalized `ServerFrame` progress/usage events, and (for MCP-capable drivers)
//! routes all file/shell tools through the per-run loopback `McpEndpoint` back to
//! `symbiotic-agent-harness`.

pub mod agy_acp;
pub mod agy_print;
pub mod claude;
pub mod codex;
pub mod openai_compat;

use crate::{
    AiError, Result,
    mcp_bridge::McpEndpoint,
    protocol::{InvokeRequest, ServerFrame, UsageReport},
};
use serde::{Deserialize, Serialize};
use serde_json::Value;
use std::{
    collections::BTreeMap,
    fmt,
    path::{Path, PathBuf},
};
use tokio::{
    io::{AsyncBufReadExt, BufReader},
    process::{ChildStderr, Command},
    sync::{mpsc, watch},
    task::JoinHandle,
};
use zeroize::Zeroizing;

/// Driver selection for an account pool or family route.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash, Serialize, Deserialize)]
#[serde(rename_all = "kebab-case")]
pub enum DriverKind {
    AgyAcp,
    AgyPrint,
    Claude,
    Codex,
    OpenaiCompat,
}

impl DriverKind {
    /// Canonical driver identifier reported in `ServerFrame::Started` and the ledger.
    pub fn as_str(&self) -> &'static str {
        match self {
            Self::AgyAcp => "agy-acp",
            Self::AgyPrint => "agy-print",
            Self::Claude => "claude-print",
            Self::Codex => "codex-exec",
            Self::OpenaiCompat => "openai-compat",
        }
    }
}

/// Runtime inputs supplied by `service` for a single isolated driver invocation.
/// Custom `Debug` redacts `api_key` and `mcp_endpoint`.
#[derive(Clone)]
pub struct DriverContext {
    pub run_id: String,
    pub account_id: String,
    pub binary: PathBuf,
    pub runtime_dir: PathBuf,
    pub home_dir: Option<PathBuf>,
    pub api_key: Option<Zeroizing<String>>,
    pub api_base: Option<String>,
    pub env: BTreeMap<String, String>,
    pub egress_proxy: Option<String>,
    pub mcp_endpoint: Option<McpEndpoint>,
    pub default_model: Option<String>,
}

impl fmt::Debug for DriverContext {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("DriverContext")
            .field("run_id", &self.run_id)
            .field("account_id", &self.account_id)
            .field("binary", &self.binary)
            .field("runtime_dir", &self.runtime_dir)
            .field("home_dir", &self.home_dir)
            .field("api_key", &self.api_key.as_ref().map(|_| "[REDACTED]"))
            .field("api_base", &self.api_base)
            .field("egress_proxy", &self.egress_proxy)
            .field("mcp_endpoint", &self.mcp_endpoint)
            .field("default_model", &self.default_model)
            .finish()
    }
}

/// Normalized completion summary returned by every driver.
#[derive(Clone, Debug)]
pub struct DriverOutcome {
    pub status: String,
    pub response: String,
    pub structured_output: Option<Value>,
    pub usage: UsageReport,
}

/// Dispatch an invocation to the selected driver implementation.
pub async fn run_driver(
    kind: DriverKind,
    ctx: &DriverContext,
    req: &InvokeRequest,
    tx: mpsc::Sender<ServerFrame>,
    cancel: watch::Receiver<bool>,
) -> Result<DriverOutcome> {
    match kind {
        DriverKind::AgyAcp => agy_acp::run(ctx, req, tx, cancel).await,
        DriverKind::AgyPrint => agy_print::run(ctx, req, tx, cancel).await,
        DriverKind::Claude => claude::run(ctx, req, tx, cancel).await,
        DriverKind::Codex => codex::run(ctx, req, tx, cancel).await,
        DriverKind::OpenaiCompat => openai_compat::run(ctx, req, tx, cancel).await,
    }
}

/// Configure a clean, credential-scoped environment on a child CLI command.
pub(crate) fn apply_isolated_env(
    cmd: &mut Command,
    ctx: &DriverContext,
    extra_clear_vars: &[&str],
) {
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
    for key in extra_clear_vars {
        cmd.env_remove(key);
    }
    if let Some(home) = &ctx.home_dir {
        cmd.env("HOME", home);
    }
    if let Some(proxy) = &ctx.egress_proxy {
        cmd.env("HTTPS_PROXY", proxy);
        cmd.env("HTTP_PROXY", proxy);
        cmd.env("https_proxy", proxy);
        cmd.env("http_proxy", proxy);
        cmd.env("NO_PROXY", "127.0.0.1,localhost");
        cmd.env("no_proxy", "127.0.0.1,localhost");
    }
    for (k, v) in &ctx.env {
        cmd.env(k, v);
    }
}

/// Drain child stderr asynchronously so pipe buffers cannot deadlock long CLI runs.
pub(crate) fn drain_stderr(stderr: Option<ChildStderr>) -> JoinHandle<String> {
    tokio::spawn(async move {
        let mut collected = String::new();
        if let Some(err) = stderr {
            let mut lines = BufReader::new(err).lines();
            while let Ok(Some(line)) = lines.next_line().await {
                if collected.len() < 4096 {
                    if !collected.is_empty() {
                        collected.push('\n');
                    }
                    collected.push_str(&line);
                }
            }
        }
        collected
    })
}

/// Create an empty read-only directory under `runtime_dir` used as the child CLI `cwd`.
pub(crate) fn prepare_empty_cwd(runtime_dir: &Path) -> Result<PathBuf> {
    let cwd = runtime_dir.join("empty-cwd");
    std::fs::create_dir_all(&cwd)?;
    #[cfg(unix)]
    {
        use std::os::unix::fs::PermissionsExt;
        std::fs::set_permissions(&cwd, std::fs::Permissions::from_mode(0o500))?;
    }
    Ok(cwd)
}

/// Write a `0600` file inside `runtime_dir`.
pub(crate) fn write_private_file(path: &Path, bytes: &[u8]) -> Result<()> {
    if let Some(parent) = path.parent() {
        std::fs::create_dir_all(parent)?;
    }
    std::fs::write(path, bytes)?;
    #[cfg(unix)]
    {
        use std::os::unix::fs::PermissionsExt;
        std::fs::set_permissions(path, std::fs::Permissions::from_mode(0o600))?;
    }
    Ok(())
}

/// Parse structured JSON out of a text response when a schema was requested.
pub(crate) fn try_extract_structured_output(
    schema: Option<&Value>,
    response: &str,
) -> Option<Value> {
    schema?;
    let trimmed = response.trim();
    if let Ok(val) = serde_json::from_str::<Value>(trimmed) {
        return Some(val);
    }
    let stripped = trimmed
        .strip_prefix("```json")
        .or_else(|| trimmed.strip_prefix("```"))
        .and_then(|s| s.strip_suffix("```"))
        .map(str::trim)?;
    serde_json::from_str::<Value>(stripped).ok()
}

/// Append schema guidance to the prompt for CLIs that lack a native `--json-schema` flag.
pub(crate) fn prompt_with_optional_schema(prompt: &str, schema: Option<&Value>) -> String {
    match schema {
        Some(s) => {
            format!("{prompt}\n\nRespond ONLY with valid JSON conforming to this JSON Schema:\n{s}")
        }
        None => prompt.to_string(),
    }
}

/// Merge nonzero token counts from a parsed `UsageReport` update into an accumulator.
pub(crate) fn accumulate_usage(target: &mut UsageReport, update: &UsageReport) {
    if update.input_tokens > 0 {
        target.input_tokens = update.input_tokens;
    }
    if update.output_tokens > 0 {
        target.output_tokens = update.output_tokens;
    }
    if update.cache_read_tokens > 0 {
        target.cache_read_tokens = update.cache_read_tokens;
    }
    if update.cache_creation_tokens > 0 {
        target.cache_creation_tokens = update.cache_creation_tokens;
    }
    if update.thinking_tokens > 0 {
        target.thinking_tokens = update.thinking_tokens;
    }
    if update.total_tokens > 0 {
        target.total_tokens = update.total_tokens;
    }
    if update.reported_cost_usd.is_some() {
        target.reported_cost_usd = update.reported_cost_usd;
    }
    if !update.cost_basis.is_empty() {
        target.cost_basis = update.cost_basis.clone();
    }
    if update.duration_ms > 0 {
        target.duration_ms = update.duration_ms;
    }
    if update.num_turns > 0 {
        target.num_turns = update.num_turns;
    }
}

/// Format an `AiError` for subprocess launch failure.
pub(crate) fn spawn_error(binary: &Path, err: std::io::Error) -> AiError {
    AiError::Driver(format!("spawn {}: {err}", binary.display()))
}

/// Resolves only once the cancellation flag transitions to `true`.
/// If the sender is dropped without cancelling, pends forever instead of busy-looping.
pub(crate) async fn wait_cancelled(cancel: &mut watch::Receiver<bool>) {
    loop {
        if *cancel.borrow() {
            return;
        }
        if cancel.changed().await.is_err() {
            std::future::pending::<()>().await;
        }
    }
}
