//! Native CLI drivers hosted by `symbiotic-gateway::cli`.

pub mod agy_acp;
pub mod agy_native;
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
    io::{AsyncBufReadExt, AsyncReadExt},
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
    #[serde(rename = "agy-native")]
    AgyNative,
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
            Self::AgyNative => "agy-native",
            Self::AgyPrint => "agy-print",
            Self::Claude => "claude-print",
            Self::Codex => "codex-exec",
        }
    }

    /// `agy` keeps tools of its own unless the marker test proved a version free of them.
    pub(crate) fn is_agy(self) -> bool {
        matches!(self, Self::AgyAcp | Self::AgyNative | Self::AgyPrint)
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
        let redacted_proxy = self
            .egress_proxy
            .as_deref()
            .map(|url| if url.contains('@') { "[REDACTED]" } else { url });
        f.debug_struct("DriverContext")
            .field("binary", &self.binary)
            .field("runtime_dir", &self.runtime_dir)
            .field("home_dir", &self.home_dir)
            .field("api_key", &self.api_key.as_ref().map(|_| "[REDACTED]"))
            .field("egress_proxy", &redacted_proxy)
            .field("mcp_endpoint", &self.mcp_endpoint)
            .field("default_model", &self.default_model)
            .finish()
    }
}

/// Raw process exit status captured by a `Mode::Native` passthrough driver.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct NativeExit {
    pub code: Option<i32>,
    pub signal: Option<i32>,
}

/// Normalized completion summary returned by every CLI driver.
#[derive(Clone, Debug)]
pub struct DriverOutcome {
    pub status: String,
    pub response: String,
    pub structured_output: Option<Value>,
    pub usage: UsageReport,
    pub cli_usage: CliUsage,
    pub native_exit: Option<NativeExit>,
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
        DriverKind::AgyNative => agy_native::run(ctx, req, tx, cancel, latest_usage).await,
        DriverKind::AgyPrint => agy_print::run(ctx, req, tx, cancel, latest_usage).await,
        DriverKind::Claude => claude::run(ctx, req, tx, cancel, latest_usage).await,
        DriverKind::Codex => codex::run(ctx, req, tx, cancel, latest_usage).await,
    }
}

/// Clear the child environment and retain only minimal non-secret OS runtime variables (G-01).
pub(crate) fn apply_minimal_env(cmd: &mut Command, keep_home: bool) {
    let mut keep: Vec<(&str, std::ffi::OsString)> = Vec::new();
    for key in [
        "PATH", "LANG", "LC_ALL", "LC_CTYPE", "TZ", "TERM", "TMPDIR", "USER", "LOGNAME", "SHELL",
    ] {
        if let Some(val) = std::env::var_os(key) {
            keep.push((key, val));
        }
    }
    if keep_home && let Some(val) = std::env::var_os("HOME") {
        keep.push(("HOME", val));
    }
    cmd.env_clear();
    for (key, val) in keep {
        cmd.env(key, val);
    }
}

/// Configure a clean, credential-scoped environment on a child CLI command.
pub(crate) fn apply_isolated_env(
    cmd: &mut Command,
    ctx: &DriverContext,
    extra_clear_vars: &[&str],
) {
    apply_minimal_env(cmd, false);
    for (k, v) in &ctx.env {
        cmd.env(k, v);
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
}

/// Maximum single NDJSON/RPC line length accepted from a child CLI stdout stream (G-02).
pub(crate) const MAX_CLI_LINE_BYTES: usize = 4 * 1024 * 1024;
/// Maximum aggregate model response text buffered in memory per invocation (G-02).
pub(crate) const MAX_CLI_RESPONSE_BYTES: usize = 8 * 1024 * 1024;

/// Notice appended once when the gateway caps its in-memory response buffer (`G-02`).
pub(crate) const CLI_RESPONSE_TRUNCATED_NOTICE: &str =
    "\n[gateway: response truncated at 8 MiB; live deltas continued]";

fn floor_char_boundary(s: &str, max_bytes: usize) -> usize {
    if max_bytes >= s.len() {
        return s.len();
    }
    let mut idx = max_bytes;
    while idx > 0 && !s.is_char_boundary(idx) {
        idx -= 1;
    }
    idx
}

/// Compute the exact extra bytes to pass to `reserve_exact` so a growing buffer doubles
/// amortized while never reserving more than `max_bytes` total capacity (`G-02`).
fn capped_reserve_delta(len: usize, cap: usize, additional: usize, max_bytes: usize) -> usize {
    let required = len.saturating_add(additional).min(max_bytes);
    if required <= cap {
        return 0;
    }
    let doubled = cap.saturating_mul(2).max(64);
    let target = doubled.max(required).min(max_bytes);
    target.saturating_sub(len)
}

/// Read the next `\n`-terminated UTF-8 line from `reader` within `max_bytes`.
///
/// If a single line exceeds `max_bytes`, drain and discard only that line up to `\n` (or EOF),
/// emit a bounded warning without line contents, and continue reading subsequent lines so gateway
/// RAM stays strictly bounded without aborting healthy runs (`G-02`).
#[cfg(test)]
pub(crate) async fn read_bounded_line<R: tokio::io::AsyncBufRead + Unpin>(
    reader: &mut R,
    max_bytes: usize,
) -> std::result::Result<Option<String>, String> {
    read_bounded_line_inner(reader, max_bytes, None).await
}

pub(crate) async fn read_bounded_line_traced<R: tokio::io::AsyncBufRead + Unpin>(
    reader: &mut R,
    max_bytes: usize,
    tx: &crate::cli::FrameSender,
) -> std::result::Result<Option<String>, String> {
    read_bounded_line_inner(reader, max_bytes, Some(tx)).await
}

async fn read_bounded_line_inner<R: tokio::io::AsyncBufRead + Unpin>(
    reader: &mut R,
    max_bytes: usize,
    tx: Option<&crate::cli::FrameSender>,
) -> std::result::Result<Option<String>, String> {
    'next_line: loop {
        let mut buf = Vec::new();
        loop {
            let avail = reader.fill_buf().await.map_err(|e| e.to_string())?;
            if avail.is_empty() {
                if buf.is_empty() {
                    return Ok(None);
                }
                break;
            }
            if let Some(pos) = avail.iter().position(|&b| b == b'\n') {
                if let Some(sender) = tx {
                    sender.observe_raw_stdout_bytes(&avail[..pos + 1]);
                }
                if buf.len().saturating_add(pos) > max_bytes {
                    let discarded = buf.len().saturating_add(pos);
                    drop(buf);
                    reader.consume(pos + 1);
                    tracing::warn!(
                        max_bytes,
                        discarded_bytes = discarded,
                        "cli stdout line exceeded cap; drained and skipped line"
                    );
                    continue 'next_line;
                }
                let extra = capped_reserve_delta(buf.len(), buf.capacity(), pos, max_bytes);
                if extra > 0 {
                    buf.reserve_exact(extra);
                }
                buf.extend_from_slice(&avail[..pos]);
                reader.consume(pos + 1);
                if buf.last() == Some(&b'\r') {
                    buf.pop();
                }
                break;
            }
            let len = avail.len();
            if let Some(sender) = tx {
                sender.observe_raw_stdout_bytes(avail);
            }
            if buf.len().saturating_add(len) > max_bytes {
                let already = buf.len().saturating_add(len);
                drop(buf);
                reader.consume(len);
                let mut discarded = already;
                loop {
                    let more = reader.fill_buf().await.map_err(|e| e.to_string())?;
                    if more.is_empty() {
                        break;
                    }
                    if let Some(nl) = more.iter().position(|&b| b == b'\n') {
                        if let Some(sender) = tx {
                            sender.observe_raw_stdout_bytes(&more[..nl + 1]);
                        }
                        discarded = discarded.saturating_add(nl);
                        reader.consume(nl + 1);
                        break;
                    }
                    if let Some(sender) = tx {
                        sender.observe_raw_stdout_bytes(more);
                    }
                    let n = more.len();
                    discarded = discarded.saturating_add(n);
                    reader.consume(n);
                }
                tracing::warn!(
                    max_bytes,
                    discarded_bytes = discarded,
                    "cli stdout line exceeded cap; drained and skipped line"
                );
                continue 'next_line;
            }
            let extra = capped_reserve_delta(buf.len(), buf.capacity(), len, max_bytes);
            if extra > 0 {
                buf.reserve_exact(extra);
            }
            buf.extend_from_slice(avail);
            reader.consume(len);
        }
        return String::from_utf8(buf).map(Some).map_err(|e| e.to_string());
    }
}

#[cfg(test)]
mod hardening_tests {
    use super::*;

    #[tokio::test]
    async fn read_bounded_line_drains_oversized_lines_and_continues() {
        let mut ok_reader = tokio::io::BufReader::new(std::io::Cursor::new(b"hello\r\nworld\n"));
        assert_eq!(
            read_bounded_line(&mut ok_reader, 16)
                .await
                .unwrap()
                .as_deref(),
            Some("hello")
        );
        assert_eq!(
            read_bounded_line(&mut ok_reader, 16)
                .await
                .unwrap()
                .as_deref(),
            Some("world")
        );
        assert_eq!(read_bounded_line(&mut ok_reader, 16).await.unwrap(), None);

        // Multi-chunk oversized line with invalid UTF-8 followed by a valid line (small BufReader).
        let mut stream = Vec::new();
        stream.extend_from_slice(b"aaaaaaaaaaaaaaaaa");
        stream.extend_from_slice(&[0xff, 0xfe]);
        stream.extend_from_slice(b"bbbbbbbbbbbbbbbb\nvalid-next\n");
        let mut multi_reader = tokio::io::BufReader::with_capacity(8, std::io::Cursor::new(stream));
        assert_eq!(
            read_bounded_line(&mut multi_reader, 16)
                .await
                .unwrap()
                .as_deref(),
            Some("valid-next")
        );
        assert_eq!(
            read_bounded_line(&mut multi_reader, 16).await.unwrap(),
            None
        );

        // Single-chunk oversized line followed by a valid line.
        let mut single_chunk =
            tokio::io::BufReader::new(std::io::Cursor::new(b"0123456789abcdefX\nok\n"));
        assert_eq!(
            read_bounded_line(&mut single_chunk, 16)
                .await
                .unwrap()
                .as_deref(),
            Some("ok")
        );

        // Oversized line ending at EOF without '\n' returns Ok(None) cleanly.
        let mut eof_reader =
            tokio::io::BufReader::with_capacity(8, std::io::Cursor::new(vec![b'x'; 40]));
        assert_eq!(read_bounded_line(&mut eof_reader, 16).await.unwrap(), None);

        // In-bounds multi-chunk line at exact cap must never reserve capacity past max_bytes.
        let exact_line = format!("{}\n", "z".repeat(MAX_CLI_LINE_BYTES));
        let mut exact_reader =
            tokio::io::BufReader::with_capacity(3 * 1024 * 1024, std::io::Cursor::new(exact_line));
        let got = read_bounded_line(&mut exact_reader, MAX_CLI_LINE_BYTES)
            .await
            .unwrap()
            .unwrap();
        assert_eq!(got.len(), MAX_CLI_LINE_BYTES);
        assert!(got.capacity() <= MAX_CLI_LINE_BYTES);
    }

    #[test]
    fn push_bounded_text_truncates_on_utf8_boundary_within_capacity() {
        const NOTICE: &str = "\n[trunc]";
        const LIMIT: usize = 16;

        // Multibyte UTF-8 boundary: "é" is 2 bytes; 5 + 12 = 17 > 16, content_budget = 16 - 8 = 8.
        let mut buf = "a".repeat(5);
        let mut truncated = false;
        push_bounded_text_with_limit(&mut buf, "éééééé", LIMIT, NOTICE, &mut truncated);
        assert!(truncated);
        assert!(buf.len() <= LIMIT);
        assert!(buf.capacity() <= LIMIT);
        assert_eq!(buf, "a".repeat(5) + "é\n[trunc]");

        // Subsequent deltas (even tiny 1-byte ones) must not append after the notice or duplicate it.
        push_bounded_text_with_limit(&mut buf, "z", LIMIT, NOTICE, &mut truncated);
        push_bounded_text_with_limit(&mut buf, "more text", LIMIT, NOTICE, &mut truncated);
        assert!(buf.len() <= LIMIT);
        assert!(buf.capacity() <= LIMIT);
        assert_eq!(buf.matches(NOTICE).count(), 1);
        assert_eq!(buf, "a".repeat(5) + "é\n[trunc]");

        // Model literally echoing the notice before any overflow must not prematurely freeze output.
        let mut spoof = String::new();
        let mut spoof_trunc = false;
        push_bounded_text_with_limit(&mut spoof, NOTICE, 32, NOTICE, &mut spoof_trunc);
        assert!(!spoof_trunc);
        push_bounded_text_with_limit(&mut spoof, "tail", 32, NOTICE, &mut spoof_trunc);
        assert!(!spoof_trunc);
        assert_eq!(spoof, format!("{NOTICE}tail"));

        // Three 3 MiB deltas must cap both len and capacity at MAX_CLI_RESPONSE_BYTES (never 12 MiB).
        let chunk_3m = "a".repeat(3 * 1024 * 1024);
        let mut three_m = String::new();
        let mut three_m_trunc = false;
        push_bounded_text(&mut three_m, &chunk_3m, &mut three_m_trunc);
        assert!(!three_m_trunc);
        push_bounded_text(&mut three_m, &chunk_3m, &mut three_m_trunc);
        assert!(!three_m_trunc);
        push_bounded_text(&mut three_m, &chunk_3m, &mut three_m_trunc);
        assert!(three_m_trunc);
        assert!(three_m.len() <= MAX_CLI_RESPONSE_BYTES);
        assert!(three_m.capacity() <= MAX_CLI_RESPONSE_BYTES);
        assert!(three_m.ends_with(CLI_RESPONSE_TRUNCATED_NOTICE));
        assert_eq!(three_m.matches(CLI_RESPONSE_TRUNCATED_NOTICE).count(), 1);

        // Buffer hitting exact cap then overflowing rolls back cleanly for the single notice.
        let mut exact = "a".repeat(MAX_CLI_RESPONSE_BYTES - 1);
        let mut exact_trunc = false;
        push_bounded_text(&mut exact, "b", &mut exact_trunc);
        assert!(!exact_trunc);
        assert_eq!(exact.len(), MAX_CLI_RESPONSE_BYTES);
        push_bounded_text(&mut exact, "c", &mut exact_trunc);
        assert!(exact_trunc);
        assert!(exact.len() <= MAX_CLI_RESPONSE_BYTES);
        assert!(exact.capacity() <= MAX_CLI_RESPONSE_BYTES);
        assert!(exact.ends_with(CLI_RESPONSE_TRUNCATED_NOTICE));
        assert_eq!(exact.matches(CLI_RESPONSE_TRUNCATED_NOTICE).count(), 1);
    }

    #[cfg(unix)]
    #[test]
    fn apply_isolated_env_clears_inherited_secrets() {
        // Re-exec this test binary with the synthetic secret in its *inherited host env*
        // (zero unsafe `set_var`, zero `cmd.env` on the probe command under test).
        const SECRET_KEY: &str = "SYMBIOTIC_TEST_UNLISTED_SECRET";
        const PROBE_FLAG: &str = "SYMBIOTIC_TEST_ISOLATION_PROBE";
        if std::env::var_os(PROBE_FLAG).is_some() {
            assert_eq!(
                std::env::var_os(SECRET_KEY).as_deref(),
                Some(std::ffi::OsStr::new("must-not-leak")),
                "wrapper process must genuinely inherit the synthetic secret"
            );
            let mut cmd = Command::new("sh");
            cmd.arg("-c")
                .arg(format!("test -z \"${{{SECRET_KEY}+x}}\""));
            let ctx = DriverContext {
                binary: std::path::PathBuf::from("sh"),
                runtime_dir: std::path::PathBuf::from("/tmp"),
                home_dir: None,
                api_key: None,
                env: BTreeMap::new(),
                egress_proxy: None,
                mcp_endpoint: None,
                default_model: Some("test".into()),
                claude_json_schema: None,
            };
            apply_isolated_env(&mut cmd, &ctx, &[]);
            let status = cmd.as_std_mut().status().expect("spawn isolated probe");
            assert!(
                status.success(),
                "inherited host secret leaked into child env"
            );
            return;
        }
        let exe = std::env::current_exe().expect("current_exe");
        let status = std::process::Command::new(exe)
            .args([
                "--exact",
                "cli::drivers::hardening_tests::apply_isolated_env_clears_inherited_secrets",
            ])
            .env(PROBE_FLAG, "1")
            .env(SECRET_KEY, "must-not-leak")
            .status()
            .expect("spawn probe test binary");
        assert!(status.success(), "isolated env subprocess probe failed");
    }
}

fn push_bounded_text_with_limit(
    dst: &mut String,
    text: &str,
    max_bytes: usize,
    notice: &str,
    truncated: &mut bool,
) {
    if text.is_empty() || *truncated {
        return;
    }
    if dst.len().saturating_add(text.len()) <= max_bytes {
        let extra = capped_reserve_delta(dst.len(), dst.capacity(), text.len(), max_bytes);
        if extra > 0 {
            dst.reserve_exact(extra);
        }
        dst.push_str(text);
        return;
    }
    let content_budget = max_bytes.saturating_sub(notice.len());
    let append_notice = notice.len() <= max_bytes;
    let notice_len = if append_notice { notice.len() } else { 0 };
    if dst.len() > content_budget {
        let cut = floor_char_boundary(dst, content_budget);
        dst.truncate(cut);
        let extra = capped_reserve_delta(dst.len(), dst.capacity(), notice_len, max_bytes);
        if extra > 0 {
            dst.reserve_exact(extra);
        }
    } else {
        let remain = content_budget - dst.len();
        let take = floor_char_boundary(text, remain);
        let extra = capped_reserve_delta(
            dst.len(),
            dst.capacity(),
            take.saturating_add(notice_len),
            max_bytes,
        );
        if extra > 0 {
            dst.reserve_exact(extra);
        }
        dst.push_str(&text[..take]);
    }
    if append_notice {
        dst.push_str(notice);
    }
    *truncated = true;
    tracing::warn!(
        max_bytes,
        "cli response buffer exceeded cap; truncating buffered response while continuing live deltas"
    );
}

/// Append `text` onto `dst`, capping buffered bytes at `MAX_CLI_RESPONSE_BYTES` on a UTF-8
/// boundary with a single truncation notice so callers keep receiving live deltas (`G-02`).
pub(crate) fn push_bounded_text(dst: &mut String, text: &str, truncated: &mut bool) {
    push_bounded_text_with_limit(
        dst,
        text,
        MAX_CLI_RESPONSE_BYTES,
        CLI_RESPONSE_TRUNCATED_NOTICE,
        truncated,
    );
}

/// Drain child stderr asynchronously without unbounded allocation so pipe buffers cannot deadlock,
/// teeing bounded credential-scrubbed bytes into `tx`'s trace collector when active.
pub(crate) fn drain_stderr_traced(
    stderr: Option<ChildStderr>,
    tx: &crate::cli::FrameSender,
    api_key: Option<&str>,
) -> JoinHandle<()> {
    let tx = tx.clone();
    let secrets: Vec<String> = api_key
        .filter(|k| !k.is_empty())
        .map(|k| vec![k.to_owned()])
        .unwrap_or_default();
    tokio::spawn(async move {
        if let Some(mut err) = stderr {
            let capture = tx.has_trace();
            let mut scrubber = if capture && !secrets.is_empty() {
                symbiotic_ai_runtime::model::CredentialScrubber::new(&secrets).ok()
            } else {
                None
            };
            let mut scratch = [0u8; 4096];
            while let Ok(n) = err.read(&mut scratch).await {
                if n == 0 {
                    break;
                }
                if capture {
                    if let Some(ref mut s) = scrubber {
                        let clean = s.feed(&scratch[..n]);
                        if !clean.is_empty() {
                            tx.observe_raw_stderr(&clean);
                        }
                    } else {
                        tx.observe_raw_stderr(&scratch[..n]);
                    }
                }
            }
            if capture && let Some(ref mut s) = scrubber {
                let tail = s.finish();
                if !tail.is_empty() {
                    tx.observe_raw_stderr(&tail);
                }
            }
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

/// Name of the agent without `agy`'s own tools. Files and commands exist only as tools of the worker.
pub(crate) const AGY_AGENT: &str = "worker-only";
const AGY_AGENT_DEFINITION: &str = include_str!("worker_only_agent.md");

/// Create the working folder of an `agy` session. It holds nothing but the agent's definition.
pub(crate) fn prepare_agy_cwd(runtime_dir: &Path) -> Result<PathBuf, String> {
    let agents = runtime_dir.join("empty-cwd/.agents/agents");
    std::fs::create_dir_all(&agents).map_err(|e| format!("create agent folder: {e}"))?;
    std::fs::write(agents.join(format!("{AGY_AGENT}.md")), AGY_AGENT_DEFINITION)
        .map_err(|e| format!("write agent: {e}"))?;
    Ok(runtime_dir.join("empty-cwd"))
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

    #[test]
    fn the_agy_folder_holds_only_the_agent_without_own_tools() {
        let dir = tempfile::tempdir().unwrap();
        let cwd = prepare_agy_cwd(dir.path()).unwrap();
        let definition =
            std::fs::read_to_string(cwd.join(format!(".agents/agents/{AGY_AGENT}.md"))).unwrap();
        let header = definition.split("---").nth(1).unwrap();
        for line in [
            "name: worker-only",
            "excludeDefaultComponents: true",
            "mainAgent: true",
        ] {
            assert!(header.lines().any(|l| l == line), "{line}");
        }
        assert_eq!(std::fs::read_dir(&cwd).unwrap().count(), 1);
    }

    #[test]
    fn apply_isolated_env_prefers_egress_proxy_over_account_env() {
        let ctx = DriverContext {
            binary: PathBuf::from("/bin/true"),
            runtime_dir: PathBuf::from("/tmp/rt"),
            home_dir: Some(PathBuf::from("/tmp/home")),
            api_key: None,
            env: BTreeMap::from([
                ("HTTPS_PROXY".to_owned(), "http://stale:3128".to_owned()),
                ("http_proxy".to_owned(), "http://stale:3128".to_owned()),
                ("NO_PROXY".to_owned(), "*".to_owned()),
                ("HOME".to_owned(), "/tmp/stale-home".to_owned()),
                ("CUSTOM_VAR".to_owned(), "kept".to_owned()),
            ]),
            egress_proxy: Some("http://sp:secret@127.0.0.1:4321".to_owned()),
            mcp_endpoint: None,
            default_model: None,
            claude_json_schema: None,
        };
        let mut cmd = Command::new("/bin/true");
        apply_isolated_env(&mut cmd, &ctx, &[]);
        let envs: BTreeMap<String, String> = cmd
            .as_std()
            .get_envs()
            .filter_map(|(k, v)| Some((k.to_str()?.to_owned(), v?.to_str()?.to_owned())))
            .collect();
        assert_eq!(
            envs.get("HTTPS_PROXY").map(String::as_str),
            Some("http://sp:secret@127.0.0.1:4321")
        );
        assert_eq!(
            envs.get("http_proxy").map(String::as_str),
            Some("http://sp:secret@127.0.0.1:4321")
        );
        assert_eq!(
            envs.get("NO_PROXY").map(String::as_str),
            Some("127.0.0.1,localhost")
        );
        assert_eq!(envs.get("HOME").map(String::as_str), Some("/tmp/home"));
        assert_eq!(envs.get("CUSTOM_VAR").map(String::as_str), Some("kept"));
    }
}
