//! Canonical gateway-side model call trace capture and hourly pack storage.
//!
//! Captures complete pre-auth caller requests, scrubbed provider responses, error bodies, and
//! CLI harness frame/tool timelines across every HTTP passthrough `StreamDialect` and every
//! native CLI `DriverKind`. Captures are strictly read-only tees: they never mutate bytes sent
//! to external model providers, never store gateway credentials, and never fail or stall live
//! model calls when storage is full or unavailable.

use crate::{
    GatewayError, cli::drivers::DriverKind, passthrough::PassthroughMethod, stream::StreamDialect,
};
use chrono::{DateTime, TimeZone, Utc};
use rusqlite::{Connection, OpenFlags, params};
use serde::{Deserialize, Serialize};
use serde_json::{Value, json};
use sha2::{Digest, Sha256};
use std::{
    fs::{self, File, OpenOptions},
    io::{Read, Seek, SeekFrom, Write},
    os::unix::fs::{MetadataExt, OpenOptionsExt, PermissionsExt},
    path::{Component, Path, PathBuf},
    sync::{
        Arc, Mutex,
        atomic::{AtomicU64, Ordering},
        mpsc::{self, SyncSender, TrySendError},
    },
    thread::{self, JoinHandle},
};
use symbiotic_harness::protocol::{InvokeRequest, ServerFrame};

/// Current canonical `CapturedTrace` schema version.
pub const TRACE_SCHEMA_VERSION: u32 = 1;
/// Default per-call capture cap (16 MiB).
pub const DEFAULT_MAX_ENTRY_BYTES: usize = 16 * 1024 * 1024;
/// Minimum allowed per-call capture cap (4 KiB).
pub const MIN_MAX_ENTRY_BYTES: usize = 4 * 1024;
/// Default sealed hourly pack rotation cap (64 MiB).
pub const DEFAULT_MAX_PACK_BYTES: u64 = 64 * 1024 * 1024;
/// Minimum allowed pack rotation cap (64 KiB).
pub const MIN_MAX_PACK_BYTES: u64 = 64 * 1024;
/// Default emergency local disk cap across `packs/` (32 GiB).
pub const DEFAULT_MAX_LOCAL_BYTES: u64 = 32 * 1024 * 1024 * 1024;

const WRITER_QUEUE_CAPACITY: usize = 256;
const PACKS_SUBDIR: &str = "packs";
const INDEX_FILENAME: &str = "index.sqlite";

fn default_max_entry_bytes() -> usize {
    DEFAULT_MAX_ENTRY_BYTES
}

fn default_max_pack_bytes() -> u64 {
    DEFAULT_MAX_PACK_BYTES
}

fn default_max_local_bytes() -> u64 {
    DEFAULT_MAX_LOCAL_BYTES
}

/// Configuration for canonical gateway-side model call trace capture.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct TraceArchiveConfig {
    /// Absolute directory storing `index.sqlite` and hourly `packs/*.jsonl` files.
    pub dir: PathBuf,
    /// When `true`, create directories with mode `0750` and files with mode `0640` so a
    /// same-group reader (such as Spaceport Control) can serve hot traces and ship sealed
    /// encrypted packs to S3 without root access. When `false`, use `0700` / `0600`.
    #[serde(default)]
    pub group_readable: bool,
    /// Maximum aggregate payload bytes captured for one call before setting `truncated = true`.
    #[serde(default = "default_max_entry_bytes")]
    pub max_entry_bytes: usize,
    /// Maximum bytes written to a single hourly pack file before rotating to `-001`, `-002`, etc.
    #[serde(default = "default_max_pack_bytes")]
    pub max_pack_bytes: u64,
    /// Emergency local disk ceiling across `packs/*.jsonl` (`0` disables the local ceiling).
    #[serde(default = "default_max_local_bytes")]
    pub max_local_bytes: u64,
}

impl TraceArchiveConfig {
    /// Validate path safety and byte bounds without touching the filesystem.
    pub fn validate(&self) -> Result<(), GatewayError> {
        if !self.dir.is_absolute()
            || self
                .dir
                .components()
                .any(|c| matches!(c, Component::ParentDir))
        {
            return Err(GatewayError::InvalidRequest);
        }
        if self.max_entry_bytes < MIN_MAX_ENTRY_BYTES || self.max_pack_bytes < MIN_MAX_PACK_BYTES {
            return Err(GatewayError::InvalidRequest);
        }
        Ok(())
    }
}

/// Transport and protocol identity for a captured model call.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(tag = "kind", rename_all = "snake_case")]
pub enum TraceTransport {
    HttpPassthrough {
        dialect: StreamDialect,
        method: PassthroughMethod,
        path: String,
    },
    CliHarness {
        driver: DriverKind,
        mode: String,
    },
}

impl TraceTransport {
    fn kind_label(&self) -> &'static str {
        match self {
            Self::HttpPassthrough { .. } => "http_passthrough",
            Self::CliHarness { .. } => "cli_harness",
        }
    }

    fn driver_or_dialect_label(&self) -> &'static str {
        match self {
            Self::HttpPassthrough { dialect, .. } => match dialect {
                StreamDialect::OpenaiResponses => "openai_responses",
                StreamDialect::OpenaiChatCompletions => "openai_chat_completions",
                StreamDialect::AnthropicMessages => "anthropic_messages",
            },
            Self::CliHarness { driver, .. } => driver.as_str(),
        }
    }
}

/// Complete canonical record written for one model call attempt.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct CapturedTrace {
    pub schema_version: u32,
    pub request_id: String,
    pub job_id: String,
    pub route: String,
    pub account: String,
    pub model: String,
    pub transport: TraceTransport,
    pub status: u16,
    pub outcome: String,
    pub began_ms: i64,
    pub ended_ms: i64,
    pub request_body: String,
    pub response_body: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub error_body: Option<String>,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub events: Vec<Value>,
    pub truncated: bool,
    pub content_sha256: String,
}

#[derive(Serialize)]
struct CanonicalDigestView<'a> {
    schema_version: u32,
    request_id: &'a str,
    job_id: &'a str,
    route: &'a str,
    account: &'a str,
    model: &'a str,
    transport: &'a TraceTransport,
    status: u16,
    outcome: &'a str,
    began_ms: i64,
    ended_ms: i64,
    request_body: &'a str,
    response_body: &'a str,
    #[serde(skip_serializing_if = "Option::is_none")]
    error_body: Option<&'a str>,
    #[serde(skip_serializing_if = "slice_is_empty")]
    events: &'a [Value],
    truncated: bool,
}

fn slice_is_empty(values: &[Value]) -> bool {
    values.is_empty()
}

impl CapturedTrace {
    /// Compute the canonical SHA-256 digest of all fields except `content_sha256`.
    pub fn compute_content_sha256(&self) -> String {
        let view = CanonicalDigestView {
            schema_version: self.schema_version,
            request_id: &self.request_id,
            job_id: &self.job_id,
            route: &self.route,
            account: &self.account,
            model: &self.model,
            transport: &self.transport,
            status: self.status,
            outcome: &self.outcome,
            began_ms: self.began_ms,
            ended_ms: self.ended_ms,
            request_body: &self.request_body,
            response_body: &self.response_body,
            error_body: self.error_body.as_deref(),
            events: &self.events,
            truncated: self.truncated,
        };
        let encoded = serde_json::to_vec(&view).unwrap_or_default();
        let digest = Sha256::digest(&encoded);
        hex::encode(digest)
    }

    fn seal(mut self) -> Self {
        self.content_sha256 = self.compute_content_sha256();
        self
    }
}

enum WriteCommand {
    Record(Box<CapturedTrace>),
    Flush(mpsc::SyncSender<()>),
    Shutdown,
}

/// Thread-safe handle to the non-blocking background trace writer.
pub struct TraceArchive {
    config: TraceArchiveConfig,
    tx: Mutex<Option<SyncSender<WriteCommand>>>,
    worker: Mutex<Option<JoinHandle<()>>>,
    dropped: AtomicU64,
}

impl TraceArchive {
    /// Open or initialize the trace archive directory, `index.sqlite`, and background writer.
    pub fn open(config: TraceArchiveConfig) -> Result<Arc<Self>, GatewayError> {
        config.validate()?;
        ensure_trace_dir(&config.dir, config.group_readable)?;
        let packs_dir = config.dir.join(PACKS_SUBDIR);
        ensure_trace_dir(&packs_dir, config.group_readable)?;

        let index_path = config.dir.join(INDEX_FILENAME);
        let conn = open_index_connection(&index_path, config.group_readable)?;
        let initial_bytes = scan_packs_total_bytes(&packs_dir).unwrap_or(0);

        let (tx, rx) = mpsc::sync_channel::<WriteCommand>(WRITER_QUEUE_CAPACITY);
        let worker_cfg = config.clone();
        let handle = thread::Builder::new()
            .name("trace-archive-writer".into())
            .spawn(move || {
                writer_loop(worker_cfg, conn, initial_bytes, rx);
            })
            .map_err(|_| GatewayError::StateUnavailable)?;

        Ok(Arc::new(Self {
            config,
            tx: Mutex::new(Some(tx)),
            worker: Mutex::new(Some(handle)),
            dropped: AtomicU64::new(0),
        }))
    }

    /// Configured per-call capture cap in bytes.
    pub fn max_entry_bytes(&self) -> usize {
        self.config.max_entry_bytes
    }

    /// Configured archive root directory.
    pub fn dir(&self) -> &Path {
        &self.config.dir
    }

    /// Number of traces dropped because the background queue was saturated.
    pub fn dropped_count(&self) -> u64 {
        self.dropped.load(Ordering::Acquire)
    }

    /// Enqueue a finalized trace without blocking the caller or failing the model call.
    pub fn submit(&self, trace: CapturedTrace) {
        let sealed = trace.seal();
        let guard = self.tx.lock().unwrap_or_else(|e| e.into_inner());
        let Some(sender) = guard.as_ref() else {
            return;
        };
        match sender.try_send(WriteCommand::Record(Box::new(sealed))) {
            Ok(()) => {}
            Err(TrySendError::Full(WriteCommand::Record(dropped_trace))) => {
                let count = self.dropped.fetch_add(1, Ordering::AcqRel) + 1;
                tracing::error!(
                    code = "trace_archive_queue_full",
                    request_id = %dropped_trace.request_id,
                    dropped_total = count,
                    "trace archive writer queue full; dropping trace rather than blocking live call"
                );
            }
            Err(TrySendError::Disconnected(_)) => {
                let count = self.dropped.fetch_add(1, Ordering::AcqRel) + 1;
                tracing::error!(
                    code = "trace_archive_writer_closed",
                    dropped_total = count,
                    "trace archive writer thread disconnected"
                );
            }
            Err(TrySendError::Full(_)) => {}
        }
    }

    /// Wait until all previously submitted traces have been written to pack + index.
    pub async fn flush(&self) {
        let (done_tx, done_rx) = mpsc::sync_channel::<()>(1);
        let sent = {
            let guard = self.tx.lock().unwrap_or_else(|e| e.into_inner());
            guard
                .as_ref()
                .is_some_and(|sender| sender.send(WriteCommand::Flush(done_tx)).is_ok())
        };
        if sent {
            let _ = tokio::task::spawn_blocking(move || {
                let _ = done_rx.recv();
            })
            .await;
        }
    }

    /// Synchronously flush all previously submitted traces (primarily for tests).
    pub fn flush_blocking(&self) {
        let (done_tx, done_rx) = mpsc::sync_channel::<()>(1);
        let sent = {
            let guard = self.tx.lock().unwrap_or_else(|e| e.into_inner());
            guard
                .as_ref()
                .is_some_and(|sender| sender.send(WriteCommand::Flush(done_tx)).is_ok())
        };
        if sent {
            let _ = done_rx.recv();
        }
    }

    /// Look up and verify one captured trace by `request_id` directly from `dir`.
    pub fn read_by_request_id(
        dir: &Path,
        request_id: &str,
    ) -> Result<Option<CapturedTrace>, GatewayError> {
        let index_path = dir.join(INDEX_FILENAME);
        if !index_path.exists() {
            return Ok(None);
        }
        let conn = Connection::open_with_flags(
            &index_path,
            OpenFlags::SQLITE_OPEN_READ_ONLY | OpenFlags::SQLITE_OPEN_NO_MUTEX,
        )
        .map_err(|_| GatewayError::StateUnavailable)?;
        let _ = conn.busy_timeout(std::time::Duration::from_secs(5));
        let mut stmt = conn
            .prepare(
                "SELECT pack_name, byte_offset, byte_len, content_sha256
                 FROM traces WHERE request_id = ?1",
            )
            .map_err(|_| GatewayError::StateUnavailable)?;
        let mut rows = stmt
            .query(params![request_id])
            .map_err(|_| GatewayError::StateUnavailable)?;
        let Some(row) = rows.next().map_err(|_| GatewayError::StateUnavailable)? else {
            return Ok(None);
        };
        let pack_name: String = row.get(0).map_err(|_| GatewayError::StateUnavailable)?;
        let byte_offset: i64 = row.get(1).map_err(|_| GatewayError::StateUnavailable)?;
        let byte_len: i64 = row.get(2).map_err(|_| GatewayError::StateUnavailable)?;
        let expected_sha: String = row.get(3).map_err(|_| GatewayError::StateUnavailable)?;

        if !valid_pack_name(&pack_name) || byte_offset < 0 || byte_len <= 0 {
            return Err(GatewayError::StateUnavailable);
        }
        let pack_path = dir.join(PACKS_SUBDIR).join(&pack_name);
        let mut file = File::open(&pack_path).map_err(|_| GatewayError::StateUnavailable)?;
        file.seek(SeekFrom::Start(byte_offset as u64))
            .map_err(|_| GatewayError::StateUnavailable)?;
        let mut buf = vec![0u8; byte_len as usize];
        file.read_exact(&mut buf)
            .map_err(|_| GatewayError::StateUnavailable)?;
        let trace: CapturedTrace =
            serde_json::from_slice(&buf).map_err(|_| GatewayError::InvalidProviderJson)?;
        if trace.content_sha256 != expected_sha
            || trace.compute_content_sha256() != trace.content_sha256
        {
            return Err(GatewayError::StateUnavailable);
        }
        Ok(Some(trace))
    }
}

impl Drop for TraceArchive {
    fn drop(&mut self) {
        if let Some(tx) = self.tx.lock().unwrap_or_else(|e| e.into_inner()).take() {
            let _ = tx.send(WriteCommand::Shutdown);
        }
        if let Some(handle) = self.worker.lock().unwrap_or_else(|e| e.into_inner()).take() {
            let _ = handle.join();
        }
    }
}

fn valid_pack_name(name: &str) -> bool {
    !name.is_empty()
        && name.ends_with(".jsonl")
        && !name.contains('/')
        && !name.contains('\\')
        && !name.contains("..")
        && name
            .bytes()
            .all(|b| b.is_ascii_alphanumeric() || matches!(b, b'-' | b'_' | b'.'))
}

fn ensure_trace_dir(path: &Path, group_readable: bool) -> Result<(), GatewayError> {
    let mode = if group_readable { 0o750 } else { 0o700 };
    if !path.exists() {
        fs::create_dir_all(path).map_err(|_| GatewayError::StateUnavailable)?;
    }
    let meta = fs::symlink_metadata(path).map_err(|_| GatewayError::StateUnavailable)?;
    if meta.file_type().is_symlink() || !meta.is_dir() {
        return Err(GatewayError::StateUnavailable);
    }
    // SAFETY: geteuid has no preconditions and retains no memory.
    let euid = unsafe { libc::geteuid() };
    if meta.uid() != euid {
        return Err(GatewayError::StateUnavailable);
    }
    fs::set_permissions(path, fs::Permissions::from_mode(mode))
        .map_err(|_| GatewayError::StateUnavailable)?;
    Ok(())
}

fn set_file_permissions(path: &Path, group_readable: bool) {
    let mode = if group_readable { 0o640 } else { 0o600 };
    let _ = fs::set_permissions(path, fs::Permissions::from_mode(mode));
}

fn open_index_connection(path: &Path, group_readable: bool) -> Result<Connection, GatewayError> {
    let conn = Connection::open(path).map_err(|_| GatewayError::StateUnavailable)?;
    set_file_permissions(path, group_readable);
    conn.busy_timeout(std::time::Duration::from_secs(5))
        .map_err(|_| GatewayError::StateUnavailable)?;
    conn.execute_batch(
        "PRAGMA journal_mode = WAL;
         PRAGMA synchronous = NORMAL;
         CREATE TABLE IF NOT EXISTS traces (
             request_id        TEXT PRIMARY KEY,
             job_id            TEXT NOT NULL,
             route             TEXT NOT NULL,
             account           TEXT NOT NULL,
             model             TEXT NOT NULL,
             transport_kind    TEXT NOT NULL,
             driver_or_dialect TEXT NOT NULL,
             status            INTEGER NOT NULL,
             outcome           TEXT NOT NULL,
             began_ms          INTEGER NOT NULL,
             ended_ms          INTEGER NOT NULL,
             pack_name         TEXT NOT NULL,
             byte_offset       INTEGER NOT NULL,
             byte_len          INTEGER NOT NULL,
             content_sha256    TEXT NOT NULL,
             truncated         INTEGER NOT NULL,
             created_unix      INTEGER NOT NULL
         );
         CREATE INDEX IF NOT EXISTS idx_traces_ended_ms ON traces(ended_ms DESC);
         CREATE INDEX IF NOT EXISTS idx_traces_pack ON traces(pack_name);",
    )
    .map_err(|_| GatewayError::StateUnavailable)?;
    set_file_permissions(path, group_readable);
    let wal = PathBuf::from(format!("{}-wal", path.display()));
    let shm = PathBuf::from(format!("{}-shm", path.display()));
    if wal.exists() {
        set_file_permissions(&wal, group_readable);
    }
    if shm.exists() {
        set_file_permissions(&shm, group_readable);
    }
    Ok(conn)
}

fn scan_packs_total_bytes(packs_dir: &Path) -> std::io::Result<u64> {
    let mut total = 0u64;
    for entry in fs::read_dir(packs_dir)? {
        let entry = entry?;
        if let Ok(meta) = entry.metadata()
            && meta.is_file()
        {
            total = total.saturating_add(meta.len());
        }
    }
    Ok(total)
}

fn select_pack_file(
    packs_dir: &Path,
    hour_prefix: &str,
    next_bytes: u64,
    max_pack_bytes: u64,
) -> String {
    let base = format!("{hour_prefix}.jsonl");
    let base_len = fs::metadata(packs_dir.join(&base))
        .map(|m| m.len())
        .unwrap_or(0);
    if base_len == 0 || base_len.saturating_add(next_bytes) <= max_pack_bytes {
        return base;
    }
    for seq in 1u32..1000 {
        let candidate = format!("{hour_prefix}-{seq:03}.jsonl");
        let len = fs::metadata(packs_dir.join(&candidate))
            .map(|m| m.len())
            .unwrap_or(0);
        if len == 0 || len.saturating_add(next_bytes) <= max_pack_bytes {
            return candidate;
        }
    }
    format!("{hour_prefix}-overflow.jsonl")
}

fn writer_loop(
    config: TraceArchiveConfig,
    conn: Connection,
    mut total_local_bytes: u64,
    rx: mpsc::Receiver<WriteCommand>,
) {
    let packs_dir = config.dir.join(PACKS_SUBDIR);
    let file_mode = if config.group_readable { 0o640 } else { 0o600 };

    while let Ok(cmd) = rx.recv() {
        match cmd {
            WriteCommand::Record(trace) => {
                let Ok(mut line) = serde_json::to_vec(&trace) else {
                    tracing::error!(
                        code = "trace_archive_encode_failed",
                        request_id = %trace.request_id,
                        "failed to encode captured trace"
                    );
                    continue;
                };
                line.push(b'\n');
                let line_len = line.len() as u64;
                if config.max_local_bytes > 0
                    && total_local_bytes.saturating_add(line_len) > config.max_local_bytes
                {
                    // Refresh from disk once in case Spaceport Control pruned confirmed packs.
                    if let Ok(actual) = scan_packs_total_bytes(&packs_dir) {
                        total_local_bytes = actual;
                    }
                    if total_local_bytes.saturating_add(line_len) > config.max_local_bytes {
                        tracing::error!(
                            code = "trace_archive_local_cap_exceeded",
                            request_id = %trace.request_id,
                            total_local_bytes,
                            max_local_bytes = config.max_local_bytes,
                            "local trace archive cap reached; skipping trace capture"
                        );
                        continue;
                    }
                }
                let dt: DateTime<Utc> = Utc
                    .timestamp_millis_opt(trace.ended_ms)
                    .single()
                    .unwrap_or_else(Utc::now);
                let hour_prefix = dt.format("%Y-%m-%dT%H").to_string();
                let pack_name =
                    select_pack_file(&packs_dir, &hour_prefix, line_len, config.max_pack_bytes);
                let pack_path = packs_dir.join(&pack_name);
                let open_res = OpenOptions::new()
                    .create(true)
                    .append(true)
                    .mode(file_mode)
                    .open(&pack_path);
                let mut file = match open_res {
                    Ok(f) => f,
                    Err(err) => {
                        tracing::error!(
                            code = "trace_archive_pack_open_failed",
                            request_id = %trace.request_id,
                            error = %err,
                            "failed to open trace pack file"
                        );
                        continue;
                    }
                };
                set_file_permissions(&pack_path, config.group_readable);
                let offset = match file.seek(SeekFrom::End(0)) {
                    Ok(pos) => pos,
                    Err(err) => {
                        tracing::error!(
                            code = "trace_archive_pack_seek_failed",
                            request_id = %trace.request_id,
                            error = %err,
                            "failed to seek trace pack file"
                        );
                        continue;
                    }
                };
                if let Err(err) = file.write_all(&line) {
                    tracing::error!(
                        code = "trace_archive_pack_write_failed",
                        request_id = %trace.request_id,
                        error = %err,
                        "failed to write trace pack line"
                    );
                    continue;
                }
                let _ = file.flush();
                total_local_bytes = total_local_bytes.saturating_add(line_len);
                let payload_len = line.len().saturating_sub(1) as i64;
                let created_unix = dt.timestamp();
                if let Err(err) = conn.execute(
                    "INSERT OR REPLACE INTO traces (
                        request_id, job_id, route, account, model,
                        transport_kind, driver_or_dialect, status, outcome,
                        began_ms, ended_ms, pack_name, byte_offset, byte_len,
                        content_sha256, truncated, created_unix
                     ) VALUES (
                        ?1, ?2, ?3, ?4, ?5,
                        ?6, ?7, ?8, ?9,
                        ?10, ?11, ?12, ?13, ?14,
                        ?15, ?16, ?17
                     )",
                    params![
                        trace.request_id,
                        trace.job_id,
                        trace.route,
                        trace.account,
                        trace.model,
                        trace.transport.kind_label(),
                        trace.transport.driver_or_dialect_label(),
                        i64::from(trace.status),
                        trace.outcome,
                        trace.began_ms,
                        trace.ended_ms,
                        pack_name,
                        offset as i64,
                        payload_len,
                        trace.content_sha256,
                        i64::from(trace.truncated),
                        created_unix,
                    ],
                ) {
                    tracing::error!(
                        code = "trace_archive_index_write_failed",
                        request_id = %trace.request_id,
                        error = %err,
                        "failed to write trace index row"
                    );
                }
                let index_path = config.dir.join(INDEX_FILENAME);
                set_file_permissions(&index_path, config.group_readable);
                let wal = PathBuf::from(format!("{}-wal", index_path.display()));
                let shm = PathBuf::from(format!("{}-shm", index_path.display()));
                if wal.exists() {
                    set_file_permissions(&wal, config.group_readable);
                }
                if shm.exists() {
                    set_file_permissions(&shm, config.group_readable);
                }
            }
            WriteCommand::Flush(done) => {
                let _ = done.send(());
            }
            WriteCommand::Shutdown => break,
        }
    }
}

fn push_bounded_bytes(
    dst: &mut Vec<u8>,
    src: &[u8],
    budget_remaining: &mut usize,
    truncated: &mut bool,
) {
    if src.is_empty() {
        return;
    }
    if *budget_remaining == 0 {
        *truncated = true;
        return;
    }
    let take = src.len().min(*budget_remaining);
    dst.extend_from_slice(&src[..take]);
    *budget_remaining -= take;
    if take < src.len() {
        *truncated = true;
    }
}

fn push_bounded_str(
    dst: &mut String,
    src: &str,
    budget_remaining: &mut usize,
    truncated: &mut bool,
) {
    if src.is_empty() {
        return;
    }
    if *budget_remaining == 0 {
        *truncated = true;
        return;
    }
    if src.len() <= *budget_remaining {
        dst.push_str(src);
        *budget_remaining -= src.len();
    } else {
        let mut cut = *budget_remaining;
        while cut > 0 && !src.is_char_boundary(cut) {
            cut -= 1;
        }
        dst.push_str(&src[..cut]);
        *budget_remaining = 0;
        *truncated = true;
    }
}

/// Request-scoped read-only trace buffer for HTTP passthrough calls.
pub(crate) struct HttpTraceCollector {
    archive: Arc<TraceArchive>,
    max_entry_bytes: usize,
    transport: TraceTransport,
    began_ms: i64,
    request_bytes: Vec<u8>,
    request_truncated: bool,
    response_bytes: Vec<u8>,
    error_bytes: Vec<u8>,
    attempt_budget_remaining: usize,
    attempt_truncated: bool,
}

impl HttpTraceCollector {
    pub(crate) fn new(
        archive: Arc<TraceArchive>,
        dialect: StreamDialect,
        method: PassthroughMethod,
        path: String,
        began_ms: i64,
        original_request: &[u8],
    ) -> Self {
        let max_entry_bytes = archive.max_entry_bytes();
        // Reserve up to half the per-call budget for the caller request body so large prompts
        // still leave room for the model's response or error body.
        let request_cap = (max_entry_bytes / 2).max(MIN_MAX_ENTRY_BYTES / 2);
        let mut request_budget = request_cap;
        let mut request_bytes = Vec::new();
        let mut request_truncated = false;
        push_bounded_bytes(
            &mut request_bytes,
            original_request,
            &mut request_budget,
            &mut request_truncated,
        );
        let attempt_budget_remaining = max_entry_bytes.saturating_sub(request_bytes.len());
        Self {
            archive,
            max_entry_bytes,
            transport: TraceTransport::HttpPassthrough {
                dialect,
                method,
                path,
            },
            began_ms,
            request_bytes,
            request_truncated,
            response_bytes: Vec::new(),
            error_bytes: Vec::new(),
            attempt_budget_remaining,
            attempt_truncated: false,
        }
    }

    pub(crate) fn reset_for_attempt(&mut self, dialect: StreamDialect, method: PassthroughMethod) {
        if let TraceTransport::HttpPassthrough {
            dialect: d,
            method: m,
            ..
        } = &mut self.transport
        {
            *d = dialect;
            *m = method;
        }
        self.response_bytes.clear();
        self.error_bytes.clear();
        self.attempt_budget_remaining = self
            .max_entry_bytes
            .saturating_sub(self.request_bytes.len());
        self.attempt_truncated = false;
    }

    pub(crate) fn push_response(&mut self, bytes: &[u8]) {
        push_bounded_bytes(
            &mut self.response_bytes,
            bytes,
            &mut self.attempt_budget_remaining,
            &mut self.attempt_truncated,
        );
    }

    pub(crate) fn push_error(&mut self, bytes: &[u8]) {
        push_bounded_bytes(
            &mut self.error_bytes,
            bytes,
            &mut self.attempt_budget_remaining,
            &mut self.attempt_truncated,
        );
    }

    #[allow(clippy::too_many_arguments)]
    pub(crate) fn emit_attempt(
        &mut self,
        request_id: String,
        job_id: String,
        route: String,
        account: String,
        model: String,
        status: u16,
        outcome: String,
        ended_ms: i64,
    ) {
        let error_body = (!self.error_bytes.is_empty())
            .then(|| String::from_utf8_lossy(&self.error_bytes).into_owned());
        let trace = CapturedTrace {
            schema_version: TRACE_SCHEMA_VERSION,
            request_id,
            job_id,
            route,
            account,
            model,
            transport: self.transport.clone(),
            status,
            outcome,
            began_ms: self.began_ms,
            ended_ms,
            request_body: String::from_utf8_lossy(&self.request_bytes).into_owned(),
            response_body: String::from_utf8_lossy(&self.response_bytes).into_owned(),
            error_body,
            events: Vec::new(),
            truncated: self.request_truncated || self.attempt_truncated,
            content_sha256: String::new(),
        };
        self.archive.submit(trace);
    }
}

/// Shared collector attached to `FrameSender` for one native CLI invocation.
pub(crate) struct CliTraceCollector {
    budget_remaining: usize,
    truncated: bool,
    response_text: String,
    stderr_text: String,
    events: Vec<Value>,
}

impl CliTraceCollector {
    pub(crate) fn new(budget_bytes: usize) -> Self {
        Self {
            budget_remaining: budget_bytes,
            truncated: false,
            response_text: String::new(),
            stderr_text: String::new(),
            events: Vec::new(),
        }
    }

    fn push_event(&mut self, value: Value) {
        let Ok(encoded) = serde_json::to_vec(&value) else {
            return;
        };
        if encoded.len() > self.budget_remaining {
            self.truncated = true;
            return;
        }
        self.budget_remaining -= encoded.len();
        self.events.push(value);
    }

    /// Observe an outbound `ServerFrame` emitted by any CLI driver or MCP relay.
    pub(crate) fn observe_server_frame(&mut self, frame: &ServerFrame) {
        match frame {
            ServerFrame::Started {
                run_id,
                family,
                account_id,
                driver,
            } => self.push_event(json!({
                "type": "started",
                "run_id": run_id,
                "family": family,
                "account_id": account_id,
                "driver": driver,
            })),
            ServerFrame::Waiting { waited_secs } => self.push_event(json!({
                "type": "waiting",
                "waited_secs": waited_secs,
            })),
            ServerFrame::TextDelta { text } => {
                push_bounded_str(
                    &mut self.response_text,
                    text,
                    &mut self.budget_remaining,
                    &mut self.truncated,
                );
            }
            ServerFrame::ToolEvent {
                name,
                status,
                summary,
            } => self.push_event(json!({
                "type": "tool_event",
                "name": name,
                "status": status,
                "summary": summary,
            })),
            ServerFrame::McpRequest { id, body } => self.push_event(json!({
                "type": "mcp_request",
                "id": id,
                "body": body,
            })),
            ServerFrame::Usage(usage) => {
                if let Ok(v) = serde_json::to_value(usage) {
                    self.push_event(json!({
                        "type": "usage",
                        "usage": v,
                    }));
                }
            }
            ServerFrame::Completed {
                status,
                response,
                structured_output,
                usage,
            } => {
                if self.response_text.is_empty() && !response.is_empty() {
                    push_bounded_str(
                        &mut self.response_text,
                        response,
                        &mut self.budget_remaining,
                        &mut self.truncated,
                    );
                }
                self.push_event(json!({
                    "type": "completed",
                    "status": status,
                    "has_structured_output": structured_output.is_some(),
                    "usage": usage,
                }));
            }
            ServerFrame::Stdout { data } => {
                let text = String::from_utf8_lossy(data);
                push_bounded_str(
                    &mut self.response_text,
                    &text,
                    &mut self.budget_remaining,
                    &mut self.truncated,
                );
            }
            ServerFrame::Stderr { data } => {
                let text = String::from_utf8_lossy(data);
                push_bounded_str(
                    &mut self.stderr_text,
                    &text,
                    &mut self.budget_remaining,
                    &mut self.truncated,
                );
            }
            ServerFrame::Exit { code, signal } => self.push_event(json!({
                "type": "exit",
                "code": code,
                "signal": signal,
            })),
            ServerFrame::Error { code, message } => self.push_event(json!({
                "type": "error",
                "code": code,
                "message": message,
            })),
        }
    }

    /// Observe pre-encoded NDJSON frame bytes emitted via `FrameSender::send_encoded`.
    pub(crate) fn observe_encoded_frame(&mut self, bytes: &[u8]) {
        let trimmed = bytes.strip_suffix(b"\n").unwrap_or(bytes);
        if let Ok(frame) = serde_json::from_slice::<ServerFrame>(trimmed) {
            self.observe_server_frame(&frame);
        }
    }

    /// Observe a worker MCP tool result returned by the caller.
    pub(crate) fn observe_mcp_response(&mut self, id: &str, status: u16, body: &Value) {
        self.push_event(json!({
            "type": "mcp_response",
            "id": id,
            "status": status,
            "body": body,
        }));
    }
}

/// Drop guard guaranteeing every dispatched CLI invocation emits a trace on success, failure,
/// timeout, or cancellation.
pub(crate) struct CliTraceGuard {
    archive: Arc<TraceArchive>,
    collector: Arc<Mutex<CliTraceCollector>>,
    request_id: String,
    job_id: String,
    route: String,
    account: String,
    model: String,
    transport: TraceTransport,
    began_ms: i64,
    request_body: String,
    request_truncated: bool,
    emitted: bool,
}

impl CliTraceGuard {
    #[allow(clippy::too_many_arguments)]
    pub(crate) fn start(
        archive: Arc<TraceArchive>,
        request_id: String,
        job_id: String,
        route: String,
        account: String,
        model: String,
        driver: DriverKind,
        invoke: &InvokeRequest,
        began_ms: i64,
    ) -> (Self, Arc<Mutex<CliTraceCollector>>) {
        let max_entry_bytes = archive.max_entry_bytes();
        let request_cap = (max_entry_bytes / 2).max(MIN_MAX_ENTRY_BYTES / 2);
        let serialized_invoke = serde_json::to_string(invoke).unwrap_or_default();
        let mut request_budget = request_cap;
        let mut request_body = String::new();
        let mut request_truncated = false;
        push_bounded_str(
            &mut request_body,
            &serialized_invoke,
            &mut request_budget,
            &mut request_truncated,
        );
        let remaining = max_entry_bytes.saturating_sub(request_body.len());
        let collector = Arc::new(Mutex::new(CliTraceCollector::new(remaining)));
        let mode = serde_json::to_value(invoke.mode)
            .ok()
            .and_then(|v| v.as_str().map(str::to_owned))
            .unwrap_or_else(|| format!("{:?}", invoke.mode));
        let guard = Self {
            archive,
            collector: Arc::clone(&collector),
            request_id,
            job_id,
            route,
            account,
            model,
            transport: TraceTransport::CliHarness { driver, mode },
            began_ms,
            request_body,
            request_truncated,
            emitted: false,
        };
        (guard, collector)
    }

    pub(crate) fn finish(
        mut self,
        status: u16,
        outcome: String,
        final_response: Option<&str>,
        structured_output: Option<&Value>,
        error_message: Option<String>,
        ended_ms: i64,
    ) {
        self.emit(
            status,
            outcome,
            final_response,
            structured_output,
            error_message,
            ended_ms,
        );
    }

    fn emit(
        &mut self,
        status: u16,
        outcome: String,
        final_response: Option<&str>,
        structured_output: Option<&Value>,
        error_message: Option<String>,
        ended_ms: i64,
    ) {
        if self.emitted {
            return;
        }
        self.emitted = true;
        let mut col_guard = self.collector.lock().unwrap_or_else(|e| e.into_inner());
        let col = &mut *col_guard;
        let mut response_body = std::mem::take(&mut col.response_text);
        if response_body.is_empty()
            && let Some(resp) = final_response
            && !resp.is_empty()
        {
            push_bounded_str(
                &mut response_body,
                resp,
                &mut col.budget_remaining,
                &mut col.truncated,
            );
        }
        if let Some(structured) = structured_output
            && let Ok(text) = serde_json::to_string(structured)
        {
            if !response_body.is_empty() {
                push_bounded_str(
                    &mut response_body,
                    "\n",
                    &mut col.budget_remaining,
                    &mut col.truncated,
                );
            }
            push_bounded_str(
                &mut response_body,
                &text,
                &mut col.budget_remaining,
                &mut col.truncated,
            );
        }
        let stderr_text = std::mem::take(&mut col.stderr_text);
        let error_body = match (error_message, stderr_text.is_empty()) {
            (Some(msg), true) => Some(msg),
            (Some(msg), false) => Some(format!("{msg}\n[stderr]\n{stderr_text}")),
            (None, false) => Some(stderr_text),
            (None, true) => None,
        };
        let trace = CapturedTrace {
            schema_version: TRACE_SCHEMA_VERSION,
            request_id: self.request_id.clone(),
            job_id: self.job_id.clone(),
            route: self.route.clone(),
            account: self.account.clone(),
            model: self.model.clone(),
            transport: self.transport.clone(),
            status,
            outcome,
            began_ms: self.began_ms,
            ended_ms,
            request_body: std::mem::take(&mut self.request_body),
            response_body,
            error_body,
            events: std::mem::take(&mut col.events),
            truncated: self.request_truncated || col.truncated,
            content_sha256: String::new(),
        };
        self.archive.submit(trace);
    }
}

impl Drop for CliTraceGuard {
    fn drop(&mut self) {
        if !self.emitted {
            let ended_ms = Utc::now().timestamp_millis();
            self.emit(499, "cancelled".into(), None, None, None, ended_ms);
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use symbiotic_harness::protocol::{Mode, UsageReport};

    fn test_config(dir: &Path, group_readable: bool) -> TraceArchiveConfig {
        TraceArchiveConfig {
            dir: dir.to_path_buf(),
            group_readable,
            max_entry_bytes: DEFAULT_MAX_ENTRY_BYTES,
            max_pack_bytes: DEFAULT_MAX_PACK_BYTES,
            max_local_bytes: DEFAULT_MAX_LOCAL_BYTES,
        }
    }

    #[test]
    fn trace_archive_permissions_roundtrip_and_integrity() {
        for group_readable in [false, true] {
            let dir = tempfile::tempdir().unwrap();
            let archive_dir = dir.path().join("traces");
            let archive = TraceArchive::open(test_config(&archive_dir, group_readable)).unwrap();

            let expected_dir_mode = if group_readable { 0o750 } else { 0o700 };
            let expected_file_mode = if group_readable { 0o640 } else { 0o600 };
            assert_eq!(
                fs::metadata(&archive_dir).unwrap().permissions().mode() & 0o777,
                expected_dir_mode
            );
            assert_eq!(
                fs::metadata(archive_dir.join(PACKS_SUBDIR))
                    .unwrap()
                    .permissions()
                    .mode()
                    & 0o777,
                expected_dir_mode
            );

            let mut http = HttpTraceCollector::new(
                Arc::clone(&archive),
                StreamDialect::AnthropicMessages,
                PassthroughMethod::Post,
                "/v1/messages".into(),
                1_767_110_400_000,
                br#"{"model":"claude-opus-5-6","messages":[{"role":"user","content":"hello"}]}"#,
            );
            http.push_response(br#"{"id":"msg_1","content":[{"type":"text","text":"world"}]}"#);
            http.emit_attempt(
                "req-perm-1".into(),
                "job-1".into(),
                "anthropic_messages".into(),
                "default/claude".into(),
                "claude-opus-5-6".into(),
                200,
                "complete".into(),
                1_767_110_401_000,
            );
            archive.flush_blocking();

            let index_mode = fs::metadata(archive_dir.join(INDEX_FILENAME))
                .unwrap()
                .permissions()
                .mode()
                & 0o777;
            assert_eq!(index_mode, expected_file_mode);

            let loaded = TraceArchive::read_by_request_id(&archive_dir, "req-perm-1")
                .unwrap()
                .expect("trace must be readable");
            assert_eq!(loaded.request_id, "req-perm-1");
            assert_eq!(loaded.status, 200);
            assert!(loaded.request_body.contains("hello"));
            assert!(loaded.response_body.contains("world"));
            assert!(!loaded.truncated);
            assert_eq!(loaded.compute_content_sha256(), loaded.content_sha256);
        }
    }

    #[test]
    fn trace_archive_truncates_oversized_entries_and_respects_local_cap() {
        let dir = tempfile::tempdir().unwrap();
        let archive_dir = dir.path().join("traces");
        let cfg = TraceArchiveConfig {
            dir: archive_dir.clone(),
            group_readable: false,
            max_entry_bytes: MIN_MAX_ENTRY_BYTES,
            max_pack_bytes: MIN_MAX_PACK_BYTES,
            max_local_bytes: 8 * 1024,
        };
        let archive = TraceArchive::open(cfg).unwrap();

        let big = vec![b'x'; MIN_MAX_ENTRY_BYTES * 2];
        let mut http = HttpTraceCollector::new(
            Arc::clone(&archive),
            StreamDialect::OpenaiChatCompletions,
            PassthroughMethod::Post,
            "/v1/chat/completions".into(),
            1_767_110_400_000,
            &big,
        );
        http.push_response(&big);
        http.emit_attempt(
            "req-trunc-1".into(),
            "job-trunc".into(),
            "deepseek".into(),
            "default/deepseek".into(),
            "deepseek-chat".into(),
            200,
            "complete".into(),
            1_767_110_401_000,
        );
        archive.flush_blocking();

        let loaded = TraceArchive::read_by_request_id(&archive_dir, "req-trunc-1")
            .unwrap()
            .expect("truncated trace must still be recorded");
        assert!(loaded.truncated);
        assert!(loaded.request_body.len() + loaded.response_body.len() <= MIN_MAX_ENTRY_BYTES);

        // Exceed local cap: writes must degrade silently without panicking.
        for idx in 0..10 {
            let mut h = HttpTraceCollector::new(
                Arc::clone(&archive),
                StreamDialect::OpenaiChatCompletions,
                PassthroughMethod::Post,
                "/v1/chat/completions".into(),
                1_767_110_400_000 + idx * 1000,
                &big,
            );
            h.push_response(&big);
            h.emit_attempt(
                format!("req-cap-{idx}"),
                "job-cap".into(),
                "deepseek".into(),
                "default/deepseek".into(),
                "deepseek-chat".into(),
                200,
                "complete".into(),
                1_767_110_401_000 + idx * 1000,
            );
        }
        archive.flush_blocking();
        let total = scan_packs_total_bytes(&archive_dir.join(PACKS_SUBDIR)).unwrap();
        assert!(total <= 8 * 1024, "local cap exceeded: {total}");
    }

    /// Anti-spec-drift guard: exhaustive match over EVERY `StreamDialect` (no wildcard `_ =>` arm).
    /// Adding a new HTTP dialect without trace capture support fails compilation or this test.
    #[test]
    fn exhaustive_stream_dialect_trace_capture_conformance() {
        let dialects = [
            StreamDialect::OpenaiResponses,
            StreamDialect::OpenaiChatCompletions,
            StreamDialect::AnthropicMessages,
        ];
        let dir = tempfile::tempdir().unwrap();
        let archive_dir = dir.path().join("traces");
        let archive = TraceArchive::open(test_config(&archive_dir, false)).unwrap();

        for dialect in dialects {
            // Exhaustive match with NO wildcard arm ensures every future dialect is audited.
            let (path, sample_req, sample_resp, sample_err) = match dialect {
                StreamDialect::OpenaiResponses => (
                    "/v1/responses",
                    br#"{"model":"gpt-6.2-sol","input":"ping"}"#.as_slice(),
                    br#"event: response.completed\ndata: {"type":"response.completed","response":{"output_text":"pong"}}\n\n"#.as_slice(),
                    br#"{"error":{"message":"rate limit"}}"#.as_slice(),
                ),
                StreamDialect::OpenaiChatCompletions => (
                    "/v1/chat/completions",
                    br#"{"model":"deepseek-chat","messages":[{"role":"user","content":"ping"}]}"#.as_slice(),
                    br#"{"choices":[{"message":{"role":"assistant","content":"pong"}}]}"#.as_slice(),
                    br#"{"error":{"message":"quota"}}"#.as_slice(),
                ),
                StreamDialect::AnthropicMessages => (
                    "/v1/messages",
                    br#"{"model":"claude-opus-5-6","messages":[{"role":"user","content":"ping"}]}"#.as_slice(),
                    br#"{"type":"message","content":[{"type":"text","text":"pong"}]}"#.as_slice(),
                    br#"{"type":"error","error":{"message":"overloaded"}}"#.as_slice(),
                ),
            };
            let label = TraceTransport::HttpPassthrough {
                dialect,
                method: PassthroughMethod::Post,
                path: path.into(),
            }
            .driver_or_dialect_label();

            // 1. Success path
            let ok_id = format!("dialect-{label}-ok");
            let mut ok = HttpTraceCollector::new(
                Arc::clone(&archive),
                dialect,
                PassthroughMethod::Post,
                path.into(),
                1_767_110_400_000,
                sample_req,
            );
            ok.push_response(sample_resp);
            ok.emit_attempt(
                ok_id.clone(),
                "job-dialect".into(),
                label.into(),
                "default/test".into(),
                "test-model".into(),
                200,
                "complete".into(),
                1_767_110_401_000,
            );

            // 2. Error path
            let err_id = format!("dialect-{label}-err");
            let mut err = HttpTraceCollector::new(
                Arc::clone(&archive),
                dialect,
                PassthroughMethod::Post,
                path.into(),
                1_767_110_402_000,
                sample_req,
            );
            err.push_error(sample_err);
            err.emit_attempt(
                err_id.clone(),
                "job-dialect".into(),
                label.into(),
                "default/test".into(),
                "test-model".into(),
                429,
                "upstream_status".into(),
                1_767_110_403_000,
            );

            // 3. Cancellation path
            let cancel_id = format!("dialect-{label}-cancel");
            let mut cancel = HttpTraceCollector::new(
                Arc::clone(&archive),
                dialect,
                PassthroughMethod::Post,
                path.into(),
                1_767_110_404_000,
                sample_req,
            );
            cancel.push_response(&sample_resp[..sample_resp.len().min(12)]);
            cancel.emit_attempt(
                cancel_id.clone(),
                "job-dialect".into(),
                label.into(),
                "default/test".into(),
                "test-model".into(),
                502,
                "cancelled".into(),
                1_767_110_405_000,
            );

            archive.flush_blocking();

            let loaded_ok = TraceArchive::read_by_request_id(&archive_dir, &ok_id)
                .unwrap()
                .expect("ok trace missing");
            assert!(loaded_ok.request_body.contains("ping"));
            assert!(loaded_ok.response_body.contains("pong"));
            assert_eq!(loaded_ok.status, 200);

            let loaded_err = TraceArchive::read_by_request_id(&archive_dir, &err_id)
                .unwrap()
                .expect("error trace missing");
            assert_eq!(loaded_err.status, 429);
            assert!(
                loaded_err
                    .error_body
                    .as_deref()
                    .is_some_and(|e| !e.is_empty())
            );

            let loaded_cancel = TraceArchive::read_by_request_id(&archive_dir, &cancel_id)
                .unwrap()
                .expect("cancelled trace missing");
            assert_eq!(loaded_cancel.outcome, "cancelled");
            assert!(!loaded_cancel.response_body.is_empty());
        }
    }

    /// Anti-spec-drift guard: exhaustive match over EVERY `DriverKind` (no wildcard `_ =>` arm).
    /// Adding a new CLI driver without trace capture support fails compilation or this test.
    #[test]
    fn exhaustive_cli_driver_trace_capture_conformance() {
        let drivers = [
            DriverKind::AgyAcp,
            DriverKind::AgyNative,
            DriverKind::AgyPrint,
            DriverKind::Claude,
            DriverKind::Codex,
        ];
        let dir = tempfile::tempdir().unwrap();
        let archive_dir = dir.path().join("traces");
        let archive = TraceArchive::open(test_config(&archive_dir, false)).unwrap();

        for driver in drivers {
            // Exhaustive match with NO wildcard arm ensures every future driver is audited.
            let (family, mode) = match driver {
                DriverKind::AgyAcp => ("agy", Mode::McpBridge),
                DriverKind::AgyNative => ("agy", Mode::Native),
                DriverKind::AgyPrint => ("agy", Mode::Stateless),
                DriverKind::Claude => ("claude", Mode::McpBridge),
                DriverKind::Codex => ("codex", Mode::McpBridge),
            };
            let invoke: InvokeRequest = serde_json::from_value(json!({
                "family": family,
                "model": "test-model",
                "mode": mode,
                "prompt": format!("prompt for {}", driver.as_str()),
            }))
            .unwrap();

            // 1. Success with tool calls + streamed text
            let ok_id = format!("cli-{}-ok", driver.as_str());
            let (guard, col) = CliTraceGuard::start(
                Arc::clone(&archive),
                ok_id.clone(),
                "job-cli".into(),
                format!("cli:{family}"),
                format!("default/{family}"),
                "test-model".into(),
                driver,
                &invoke,
                1_767_110_400_000,
            );
            {
                let mut c = col.lock().unwrap();
                c.observe_server_frame(&ServerFrame::TextDelta {
                    text: "answer-chunk ".into(),
                });
                c.observe_server_frame(&ServerFrame::McpRequest {
                    id: "m1".into(),
                    body: json!({"tool": "read_file"}),
                });
                c.observe_mcp_response("m1", 200, &json!({"ok": true}));
                c.observe_server_frame(&ServerFrame::Completed {
                    status: "success".into(),
                    response: "answer-chunk done".into(),
                    structured_output: None,
                    usage: UsageReport::default(),
                });
            }
            guard.finish(
                200,
                "success".into(),
                Some("answer-chunk done"),
                None,
                None,
                1_767_110_401_000,
            );

            // 2. Failure with stderr
            let err_id = format!("cli-{}-err", driver.as_str());
            let (guard, col) = CliTraceGuard::start(
                Arc::clone(&archive),
                err_id.clone(),
                "job-cli".into(),
                format!("cli:{family}"),
                format!("default/{family}"),
                "test-model".into(),
                driver,
                &invoke,
                1_767_110_402_000,
            );
            col.lock()
                .unwrap()
                .observe_server_frame(&ServerFrame::Stderr {
                    data: b"boom stderr".to_vec(),
                });
            guard.finish(
                502,
                "driver_failed".into(),
                None,
                None,
                Some("exit status 1".into()),
                1_767_110_403_000,
            );

            // 3. Cancellation via Drop guard
            let cancel_id = format!("cli-{}-cancel", driver.as_str());
            {
                let (_guard, col) = CliTraceGuard::start(
                    Arc::clone(&archive),
                    cancel_id.clone(),
                    "job-cli".into(),
                    format!("cli:{family}"),
                    format!("default/{family}"),
                    "test-model".into(),
                    driver,
                    &invoke,
                    1_767_110_404_000,
                );
                col.lock()
                    .unwrap()
                    .observe_server_frame(&ServerFrame::TextDelta {
                        text: "partial before cancel".into(),
                    });
            }

            archive.flush_blocking();

            let loaded_ok = TraceArchive::read_by_request_id(&archive_dir, &ok_id)
                .unwrap()
                .expect("cli ok trace missing");
            assert!(loaded_ok.request_body.contains(driver.as_str()));
            assert!(loaded_ok.response_body.contains("answer-chunk"));
            assert!(
                loaded_ok
                    .events
                    .iter()
                    .any(|e| e["type"] == "mcp_request" && e["id"] == "m1")
            );
            assert!(
                loaded_ok
                    .events
                    .iter()
                    .any(|e| e["type"] == "mcp_response" && e["id"] == "m1")
            );

            let loaded_err = TraceArchive::read_by_request_id(&archive_dir, &err_id)
                .unwrap()
                .expect("cli err trace missing");
            assert_eq!(loaded_err.status, 502);
            assert!(
                loaded_err
                    .error_body
                    .as_deref()
                    .is_some_and(|e| e.contains("exit status 1") && e.contains("boom stderr"))
            );

            let loaded_cancel = TraceArchive::read_by_request_id(&archive_dir, &cancel_id)
                .unwrap()
                .expect("cli cancel trace missing");
            assert_eq!(loaded_cancel.status, 499);
            assert_eq!(loaded_cancel.outcome, "cancelled");
            assert!(
                loaded_cancel
                    .response_body
                    .contains("partial before cancel")
            );
        }
    }
}
