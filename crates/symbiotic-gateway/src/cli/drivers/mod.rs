//! Native CLI drivers hosted by `symbiotic-gateway::cli`.

pub mod agy_acp;
pub mod agy_print;
pub mod claude;
pub mod codex;

use super::mcp_relay::McpEndpoint;
use crate::records::CliUsage;
use serde::{Deserialize, Serialize};
use serde_json::Value;
use std::{
    collections::BTreeMap,
    fmt,
    path::{Path, PathBuf},
    sync::{Arc, Mutex},
};
use symbiotic_harness::protocol::{InvokeRequest, UsageReport};
use tokio::{
    io::AsyncReadExt,
    process::{ChildStderr, Command},
    sync::watch,
    task::JoinHandle,
};
use zeroize::Zeroizing;

/// Safe process argv element limit (64 KiB) to stay well below Linux `MAX_ARG_STRLEN` (128 KiB).
pub(crate) const MAX_ARGV_ELEMENT_BYTES: usize = 64 * 1024;

/// Serialize `value` compactly once while aborting early if its UTF-8 length exceeds `max_bytes`.
pub(crate) fn encode_bounded_json_string(value: &Value, max_bytes: usize) -> Option<String> {
    struct BoundedWriter {
        buf: Vec<u8>,
        limit: usize,
    }
    impl std::io::Write for BoundedWriter {
        fn write(&mut self, data: &[u8]) -> std::io::Result<usize> {
            let next = self.buf.len().saturating_add(data.len());
            if next > self.limit {
                return Err(std::io::Error::new(
                    std::io::ErrorKind::WriteZero,
                    "json_exceeds_argv_limit",
                ));
            }
            self.buf.extend_from_slice(data);
            Ok(data.len())
        }
        fn flush(&mut self) -> std::io::Result<()> {
            Ok(())
        }
    }
    let mut writer = BoundedWriter {
        buf: Vec::new(),
        limit: max_bytes,
    };
    serde_json::to_writer(&mut writer, value).ok()?;
    String::from_utf8(writer.buf).ok()
}

/// Driver selection for a CLI account route.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash, Serialize, Deserialize)]
pub enum DriverKind {
    #[serde(rename = "agy-acp")]
    AgyAcp,
    #[serde(rename = "agy-print")]
    AgyPrint,
    #[serde(rename = "claude-print")]
    Claude,
    #[serde(rename = "codex-exec")]
    Codex,
}

impl DriverKind {
    /// Canonical driver identifier reported in `ServerFrame::Started` and configuration.
    pub fn as_str(&self) -> &'static str {
        match self {
            Self::AgyAcp => "agy-acp",
            Self::AgyPrint => "agy-print",
            Self::Claude => "claude-print",
            Self::Codex => "codex-exec",
        }
    }
}

/// Runtime inputs supplied by `cli` for a single isolated CLI invocation.
/// Custom `Debug` redacts `api_key` and `mcp_endpoint`.
#[derive(Clone)]
pub struct DriverContext {
    pub binary: PathBuf,
    pub runtime_dir: PathBuf,
    pub home_dir: Option<PathBuf>,
    pub api_key: Option<Zeroizing<String>>,
    pub env: BTreeMap<String, String>,
    pub egress_proxy: Option<String>,
    pub mcp_endpoint: Option<McpEndpoint>,
    pub default_model: Option<String>,
    pub claude_json_schema: Option<String>,
}

impl fmt::Debug for DriverContext {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("DriverContext")
            .field("binary", &self.binary)
            .field("runtime_dir", &self.runtime_dir)
            .field("home_dir", &self.home_dir)
            .field("api_key", &self.api_key.as_ref().map(|_| "[REDACTED]"))
            .field("egress_proxy", &self.egress_proxy)
            .field("mcp_endpoint", &self.mcp_endpoint)
            .field("default_model", &self.default_model)
            .finish()
    }
}

/// Normalized completion summary returned by every CLI driver.
#[derive(Clone, Debug)]
pub struct DriverOutcome {
    pub status: String,
    pub response: String,
    pub structured_output: Option<Value>,
    pub usage: UsageReport,
    pub cli_usage: CliUsage,
}

/// Shared partial-usage tracker updated as streaming usage events arrive, so cancelled or
/// timed-out invocations retain observed token consumption for Core `RequestRecord`.
pub type LatestUsage = Arc<Mutex<Option<CliUsage>>>;

pub(crate) fn record_latest_usage(tracker: &LatestUsage, cli_usage: &CliUsage) {
    let mut guard = tracker.lock().unwrap_or_else(|e| e.into_inner());
    *guard = Some(cli_usage.clone());
}

/// Dispatch an invocation to the selected native CLI driver.
pub(crate) async fn run_driver(
    kind: DriverKind,
    ctx: &DriverContext,
    req: &InvokeRequest,
    tx: crate::cli::FrameSender,
    cancel: watch::Receiver<bool>,
    latest_usage: LatestUsage,
) -> Result<DriverOutcome, String> {
    match kind {
        DriverKind::AgyAcp => agy_acp::run(ctx, req, tx, cancel, latest_usage).await,
        DriverKind::AgyPrint => agy_print::run(ctx, req, tx, cancel, latest_usage).await,
        DriverKind::Claude => claude::run(ctx, req, tx, cancel, latest_usage).await,
        DriverKind::Codex => codex::run(ctx, req, tx, cancel, latest_usage).await,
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

/// Drain child stderr asynchronously without unbounded allocation so pipe buffers cannot deadlock.
pub(crate) fn drain_stderr(stderr: Option<ChildStderr>) -> JoinHandle<()> {
    tokio::spawn(async move {
        if let Some(mut err) = stderr {
            let mut scratch = [0u8; 4096];
            while matches!(err.read(&mut scratch).await, Ok(n) if n > 0) {}
        }
    })
}

/// Create an empty read-only directory under `runtime_dir` used as the child CLI `cwd`.
pub(crate) fn prepare_empty_cwd(runtime_dir: &Path) -> Result<PathBuf, String> {
    let cwd = runtime_dir.join("empty-cwd");
    std::fs::create_dir_all(&cwd).map_err(|e| format!("create empty cwd: {e}"))?;
    use std::os::unix::fs::PermissionsExt;
    std::fs::set_permissions(&cwd, std::fs::Permissions::from_mode(0o500))
        .map_err(|e| format!("chmod empty cwd: {e}"))?;
    Ok(cwd)
}

/// Write a `0600` private file using the shared `symbiotic-model` atomic private-file writer.
pub(crate) fn write_private_file(path: &Path, bytes: &[u8]) -> Result<(), String> {
    if let Some(parent) = path.parent() {
        std::fs::create_dir_all(parent).map_err(|e| format!("mkdir: {e}"))?;
    }
    symbiotic_ai_runtime::model::private_fs::write_private_file(path, bytes)
        .map_err(|e| format!("write private file: {e}"))
}

/// Parse non-null structured JSON out of a text response when a schema was requested.
/// JSON `null` is treated as absent (`None`), matching driver event parsers and wire decoding.
pub(crate) fn try_extract_structured_output(
    schema: Option<&Value>,
    response: &str,
) -> Option<Value> {
    schema?;
    let trimmed = response.trim();
    if let Ok(val) = serde_json::from_str::<Value>(trimmed) {
        return (!val.is_null()).then_some(val);
    }
    let stripped = trimmed
        .strip_prefix("```json")
        .or_else(|| trimmed.strip_prefix("```"))
        .and_then(|s| s.strip_suffix("```"))
        .map(str::trim)?;
    serde_json::from_str::<Value>(stripped)
        .ok()
        .filter(|v| !v.is_null())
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

/// Merge an optional field-preserving `CliUsage` update into an accumulator.
pub(crate) fn accumulate_cli_usage(target: &mut CliUsage, update: &CliUsage) {
    if !update.raw_provider.is_null() {
        target.raw_provider = update.raw_provider.clone();
    }
    if let Some(v) = update.input_tokens {
        target.input_tokens = Some(v);
    }
    if let Some(v) = update.cached_input_tokens {
        target.cached_input_tokens = Some(v);
    }
    if let Some(v) = update.cache_write_tokens {
        target.cache_write_tokens = Some(v);
    }
    if let Some(v) = update.output_tokens {
        target.output_tokens = Some(v);
    }
    if let Some(v) = update.reasoning_tokens {
        target.reasoning_tokens = Some(v);
    }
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

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;

    /// Verifies [`GW-ACC-8`](../../../../../docs/architecture/boundary.md#req-gw-acc-8): fallback structured-output extraction treats JSON `null` (raw or fenced) as absent (`None`) while extracting non-null JSON values.
    #[test]
    fn try_extract_structured_output_ignores_json_null_and_extracts_non_null_json() {
        let schema = json!({"type": "object"});
        assert_eq!(
            try_extract_structured_output(Some(&schema), "null"),
            None,
            "raw JSON null must be treated as absent structured_output"
        );
        assert_eq!(
            try_extract_structured_output(Some(&schema), "```json\nnull\n```"),
            None,
            "fenced JSON null must be treated as absent structured_output"
        );
        assert_eq!(
            try_extract_structured_output(Some(&schema), "```json\n{\"ok\":true}\n```"),
            Some(json!({"ok": true}))
        );
        assert_eq!(try_extract_structured_output(None, "{\"ok\":true}"), None);
    }
}
