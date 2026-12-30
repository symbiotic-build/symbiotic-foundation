//! Canonical gateway-side model call trace capture and hourly pack storage.
//!
//! Captures complete pre-auth caller requests, scrubbed provider responses, error bodies, raw CLI
//! stdout/stderr event streams, and `ServerFrame`/`McpRelay` timelines across every HTTP
//! passthrough `StreamDialect` and every native CLI `DriverKind`. Captures are strictly read-only
//! tees: they never mutate bytes sent to external model providers, never store gateway
//! credentials, and never fail or stall live model calls when storage is full or unavailable.

use crate::{
    GatewayError,
    cli::drivers::{DriverKind, NativeExit},
    passthrough::PassthroughMethod,
    stream::StreamDialect,
};
use base64::{Engine, engine::general_purpose::STANDARD as BASE64_STANDARD};
use chrono::{DateTime, TimeZone, Utc};
use rusqlite::{Connection, OpenFlags, params};
use serde::{Deserialize, Serialize};
use serde_json::{Value, json};
use sha2::{Digest, Sha256};
use std::{
    collections::HashMap,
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
    time::{Duration, Instant},
};
use symbiotic_harness::protocol::{InvokeRequest, ServerFrame, UsageReport};

/// Current canonical `CapturedTrace` schema version.
pub const TRACE_SCHEMA_VERSION: u32 = 1;
/// Default per-call capture cap (16 MiB). Up to half (`max_entry_bytes / 2`) is reserved for
/// request bytes so large prompts still leave budget for responses, reasoning, and errors.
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
const LOCAL_CAP_RESCAN_INTERVAL: Duration = Duration::from_secs(60);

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
    /// Up to half of this budget is reserved for the request body; the remainder covers response,
    /// raw CLI streams, tool events, and terminal diagnostics.
    #[serde(default = "default_max_entry_bytes")]
    pub max_entry_bytes: usize,
    /// Maximum bytes written to a single hourly pack file before monotonically rotating to
    /// `-001`, `-002`, etc. Any single encoded line exceeding this bound is dropped with a
    /// structured error log rather than exceeding the pack limit.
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
        #[serde(default, skip_serializing_if = "Option::is_none")]
        driver: Option<DriverKind>,
        mode: String,
    },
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
    /// Effective pre-authentication request body sent for this attempt.
    pub request_body: String,
    /// Original caller request body when a continuation retry modified `request_body`.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub original_request_body: Option<String>,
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
    #[serde(skip_serializing_if = "Option::is_none")]
    original_request_body: Option<&'a str>,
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
            original_request_body: self.original_request_body.as_deref(),
            response_body: &self.response_body,
            error_body: self.error_body.as_deref(),
            events: &self.events,
            truncated: self.truncated,
        };
        let encoded = serde_json::to_vec(&view).unwrap_or_default();
        hex::encode(Sha256::digest(&encoded))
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
    dropped: Arc<AtomicU64>,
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
        let (initial_bytes, active_packs) = recover_packs_state(&packs_dir).unwrap_or_default();

        let (tx, rx) = mpsc::sync_channel::<WriteCommand>(WRITER_QUEUE_CAPACITY);
        let dropped = Arc::new(AtomicU64::new(0));
        let worker_cfg = config.clone();
        let worker_dropped = Arc::clone(&dropped);
        let handle = thread::Builder::new()
            .name("trace-archive-writer".into())
            .spawn(move || {
                writer_loop(
                    worker_cfg,
                    conn,
                    initial_bytes,
                    active_packs,
                    worker_dropped,
                    rx,
                );
            })
            .map_err(|_| GatewayError::StateUnavailable)?;

        Ok(Arc::new(Self {
            config,
            tx: Mutex::new(Some(tx)),
            worker: Mutex::new(Some(handle)),
            dropped,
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

    /// Number of traces dropped due to queue saturation, pack/local size ceilings, or write errors.
    pub fn dropped_count(&self) -> u64 {
        self.dropped.load(Ordering::Acquire)
    }

    /// Enqueue a finalized trace without blocking the caller or failing the model call.
    pub fn submit(&self, trace: CapturedTrace) {
        let sealed = trace.seal();
        let sender = {
            let guard = self.tx.lock().unwrap_or_else(|e| e.into_inner());
            guard.clone()
        };
        let Some(sender) = sender else {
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

    /// Processing barrier: waits until all previously submitted traces have been processed by the
    /// background writer without holding the submission mutex while waiting. Any individual trace
    /// rejected for local disk caps, pack size bounds, or I/O errors is reported through structured
    /// `tracing::error!` diagnostics and reflected in [`Self::dropped_count`].
    pub async fn flush(&self) {
        let sender = {
            let guard = self.tx.lock().unwrap_or_else(|e| e.into_inner());
            guard.clone()
        };
        if let Some(sender) = sender {
            let _ = tokio::task::spawn_blocking(move || {
                let (done_tx, done_rx) = mpsc::sync_channel::<()>(1);
                if sender.send(WriteCommand::Flush(done_tx)).is_ok() {
                    let _ = done_rx.recv();
                }
            })
            .await;
        }
    }

    /// Synchronous processing barrier (primarily for unit tests).
    pub fn flush_blocking(&self) {
        let sender = {
            let guard = self.tx.lock().unwrap_or_else(|e| e.into_inner());
            guard.clone()
        };
        if let Some(sender) = sender {
            let (done_tx, done_rx) = mpsc::sync_channel::<()>(1);
            if sender.send(WriteCommand::Flush(done_tx)).is_ok() {
                let _ = done_rx.recv();
            }
        }
    }

    /// Look up and verify the latest captured trace for `request_id` directly from `dir`.
    pub fn read_by_request_id(
        dir: &Path,
        request_id: &str,
    ) -> Result<Option<CapturedTrace>, GatewayError> {
        let mut all = Self::read_all_by_request_id(dir, request_id)?;
        Ok(all.pop())
    }

    /// Look up and verify all captured traces matching `request_id` in capture order.
    pub fn read_all_by_request_id(
        dir: &Path,
        request_id: &str,
    ) -> Result<Vec<CapturedTrace>, GatewayError> {
        let index_path = dir.join(INDEX_FILENAME);
        if !index_path.exists() {
            return Ok(Vec::new());
        }
        let conn = Connection::open_with_flags(
            &index_path,
            OpenFlags::SQLITE_OPEN_READ_ONLY | OpenFlags::SQLITE_OPEN_NO_MUTEX,
        )
        .map_err(|_| GatewayError::StateUnavailable)?;
        let _ = conn.busy_timeout(Duration::from_secs(5));
        let mut stmt = conn
            .prepare(
                "SELECT pack_name, byte_offset, byte_len, content_sha256
                 FROM traces WHERE request_id = ?1 ORDER BY seq ASC",
            )
            .map_err(|_| GatewayError::StateUnavailable)?;
        let mut rows = stmt
            .query(params![request_id])
            .map_err(|_| GatewayError::StateUnavailable)?;
        let mut results = Vec::new();
        while let Some(row) = rows.next().map_err(|_| GatewayError::StateUnavailable)? {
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
            results.push(trace);
        }
        Ok(results)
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

fn pack_name_for(hour_prefix: &str, segment: u32) -> String {
    if segment == 0 {
        format!("{hour_prefix}.jsonl")
    } else {
        format!("{hour_prefix}-{segment:03}.jsonl")
    }
}

fn parse_pack_segment(name: &str) -> Option<(&str, u32)> {
    let stem = name.strip_suffix(".jsonl")?;
    if stem.len() == 13 {
        return Some((stem, 0));
    }
    let (prefix, suffix) = stem.split_at_checked(13)?;
    let seg_str = suffix.strip_prefix('-')?;
    let seg = seg_str.parse::<u32>().ok()?;
    Some((prefix, seg))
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
    conn.busy_timeout(Duration::from_secs(5))
        .map_err(|_| GatewayError::StateUnavailable)?;
    conn.execute_batch(
        "PRAGMA journal_mode = WAL;
         PRAGMA synchronous = NORMAL;
         CREATE TABLE IF NOT EXISTS traces (
             seq            INTEGER PRIMARY KEY AUTOINCREMENT,
             request_id     TEXT NOT NULL,
             pack_name      TEXT NOT NULL,
             byte_offset    INTEGER NOT NULL,
             byte_len       INTEGER NOT NULL,
             content_sha256 TEXT NOT NULL
         );
         CREATE INDEX IF NOT EXISTS idx_traces_request_id ON traces(request_id, seq);",
    )
    .map_err(|_| GatewayError::StateUnavailable)?;
    set_file_permissions(path, group_readable);
    for suffix in ["-wal", "-shm"] {
        let sidecar = PathBuf::from(format!("{}{suffix}", path.display()));
        if sidecar.exists() {
            set_file_permissions(&sidecar, group_readable);
        }
    }
    Ok(conn)
}

type ActiveHourPacks = HashMap<String, (u32, u64)>;

fn recover_packs_state(packs_dir: &Path) -> std::io::Result<(u64, ActiveHourPacks)> {
    let mut total = 0u64;
    let mut active: HashMap<String, (u32, u64)> = HashMap::new();
    for entry in fs::read_dir(packs_dir)? {
        let entry = entry?;
        let Ok(meta) = entry.metadata() else {
            continue;
        };
        if !meta.is_file() {
            continue;
        }
        let len = meta.len();
        total = total.saturating_add(len);
        if let Ok(name) = entry.file_name().into_string()
            && let Some((prefix, seg)) = parse_pack_segment(&name)
        {
            active
                .entry(prefix.to_owned())
                .and_modify(|(cur_seg, cur_len)| {
                    if seg > *cur_seg {
                        *cur_seg = seg;
                        *cur_len = len;
                    }
                })
                .or_insert((seg, len));
        }
    }
    Ok((total, active))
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

fn writer_loop(
    config: TraceArchiveConfig,
    conn: Connection,
    mut total_local_bytes: u64,
    mut active_packs: HashMap<String, (u32, u64)>,
    dropped: Arc<AtomicU64>,
    rx: mpsc::Receiver<WriteCommand>,
) {
    let packs_dir = config.dir.join(PACKS_SUBDIR);
    let file_mode = if config.group_readable { 0o640 } else { 0o600 };
    let mut last_cap_rescan: Option<Instant> = None;

    while let Ok(cmd) = rx.recv() {
        match cmd {
            WriteCommand::Record(trace) => {
                let Ok(mut line) = serde_json::to_vec(&trace) else {
                    dropped.fetch_add(1, Ordering::AcqRel);
                    tracing::error!(
                        code = "trace_archive_encode_failed",
                        request_id = %trace.request_id,
                        "failed to encode captured trace"
                    );
                    continue;
                };
                line.push(b'\n');
                let line_len = line.len() as u64;
                if line_len > config.max_pack_bytes {
                    dropped.fetch_add(1, Ordering::AcqRel);
                    tracing::error!(
                        code = "trace_archive_entry_exceeds_pack_limit",
                        request_id = %trace.request_id,
                        line_len,
                        max_pack_bytes = config.max_pack_bytes,
                        "encoded trace exceeds configured max_pack_bytes; skipping write"
                    );
                    continue;
                }
                if config.max_local_bytes > 0
                    && total_local_bytes.saturating_add(line_len) > config.max_local_bytes
                {
                    let allow_rescan = last_cap_rescan
                        .is_none_or(|prev| prev.elapsed() >= LOCAL_CAP_RESCAN_INTERVAL);
                    if allow_rescan {
                        last_cap_rescan = Some(Instant::now());
                        if let Ok(actual) = scan_packs_total_bytes(&packs_dir) {
                            total_local_bytes = actual;
                        }
                    }
                    if total_local_bytes.saturating_add(line_len) > config.max_local_bytes {
                        dropped.fetch_add(1, Ordering::AcqRel);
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
                // Monotonic per-hour rotation: once a segment rotates, never append back to it.
                let (seg, seg_len) = active_packs.entry(hour_prefix.clone()).or_insert((0, 0));
                if *seg_len > 0 && seg_len.saturating_add(line_len) > config.max_pack_bytes {
                    *seg = seg.saturating_add(1);
                    *seg_len = 0;
                }
                let pack_name = pack_name_for(&hour_prefix, *seg);
                let pack_path = packs_dir.join(&pack_name);
                let open_res = OpenOptions::new()
                    .create(true)
                    .append(true)
                    .mode(file_mode)
                    .open(&pack_path);
                let mut file = match open_res {
                    Ok(f) => f,
                    Err(err) => {
                        dropped.fetch_add(1, Ordering::AcqRel);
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
                        dropped.fetch_add(1, Ordering::AcqRel);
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
                    dropped.fetch_add(1, Ordering::AcqRel);
                    tracing::error!(
                        code = "trace_archive_pack_write_failed",
                        request_id = %trace.request_id,
                        error = %err,
                        "failed to write trace pack line"
                    );
                    continue;
                }
                let _ = file.flush();
                *seg_len = offset.saturating_add(line_len);
                total_local_bytes = total_local_bytes.saturating_add(line_len);
                let payload_len = line.len().saturating_sub(1) as i64;
                if let Err(err) = conn.execute(
                    "INSERT INTO traces (
                        request_id, pack_name, byte_offset, byte_len, content_sha256
                     ) VALUES (?1, ?2, ?3, ?4, ?5)",
                    params![
                        trace.request_id,
                        pack_name,
                        offset as i64,
                        payload_len,
                        trace.content_sha256,
                    ],
                ) {
                    dropped.fetch_add(1, Ordering::AcqRel);
                    tracing::error!(
                        code = "trace_archive_index_write_failed",
                        request_id = %trace.request_id,
                        error = %err,
                        "failed to write trace index row"
                    );
                }
                let index_path = config.dir.join(INDEX_FILENAME);
                set_file_permissions(&index_path, config.group_readable);
                for suffix in ["-wal", "-shm"] {
                    let sidecar = PathBuf::from(format!("{}{suffix}", index_path.display()));
                    if sidecar.exists() {
                        set_file_permissions(&sidecar, config.group_readable);
                    }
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
    original_request_bytes: Vec<u8>,
    original_request_truncated: bool,
    attempt_request_bytes: Vec<u8>,
    attempt_request_differs: bool,
    attempt_request_truncated: bool,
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
        let request_cap = (max_entry_bytes / 2).max(MIN_MAX_ENTRY_BYTES / 2);
        let mut req_budget = request_cap;
        let mut original_request_bytes = Vec::new();
        let mut original_request_truncated = false;
        push_bounded_bytes(
            &mut original_request_bytes,
            original_request,
            &mut req_budget,
            &mut original_request_truncated,
        );
        let attempt_budget_remaining = max_entry_bytes.saturating_sub(original_request_bytes.len());
        Self {
            archive,
            max_entry_bytes,
            transport: TraceTransport::HttpPassthrough {
                dialect,
                method,
                path,
            },
            began_ms,
            attempt_request_bytes: original_request_bytes.clone(),
            original_request_bytes,
            original_request_truncated,
            attempt_request_differs: false,
            attempt_request_truncated: original_request_truncated,
            response_bytes: Vec::new(),
            error_bytes: Vec::new(),
            attempt_budget_remaining,
            attempt_truncated: false,
        }
    }

    /// Prepare for a new upstream attempt, capturing the effective pre-auth request body and start time.
    pub(crate) fn prepare_attempt(
        &mut self,
        dialect: StreamDialect,
        method: PassthroughMethod,
        began_ms: i64,
        effective_body: &[u8],
    ) {
        if let TraceTransport::HttpPassthrough {
            dialect: d,
            method: m,
            ..
        } = &mut self.transport
        {
            *d = dialect;
            *m = method;
        }
        self.began_ms = began_ms;
        self.response_bytes.clear();
        self.error_bytes.clear();
        self.attempt_truncated = false;

        let differs = effective_body != self.original_request_bytes.as_slice()
            || self.original_request_truncated;
        if differs {
            let request_cap = (self.max_entry_bytes / 2).max(MIN_MAX_ENTRY_BYTES / 2);
            let mut req_budget = request_cap;
            self.attempt_request_bytes.clear();
            self.attempt_request_truncated = false;
            push_bounded_bytes(
                &mut self.attempt_request_bytes,
                effective_body,
                &mut req_budget,
                &mut self.attempt_request_truncated,
            );
            self.attempt_request_differs =
                self.attempt_request_bytes != self.original_request_bytes;
        } else {
            self.attempt_request_bytes = self.original_request_bytes.clone();
            self.attempt_request_truncated = self.original_request_truncated;
            self.attempt_request_differs = false;
        }
        let provenance_bytes = if self.attempt_request_differs {
            self.original_request_bytes.len()
        } else {
            0
        };
        self.attempt_budget_remaining = self
            .max_entry_bytes
            .saturating_sub(self.attempt_request_bytes.len())
            .saturating_sub(provenance_bytes);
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

    pub(crate) fn has_error(&self) -> bool {
        !self.error_bytes.is_empty()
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
        let original_request_body = self
            .attempt_request_differs
            .then(|| String::from_utf8_lossy(&self.original_request_bytes).into_owned());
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
            request_body: String::from_utf8_lossy(&self.attempt_request_bytes).into_owned(),
            original_request_body,
            response_body: String::from_utf8_lossy(&self.response_bytes).into_owned(),
            error_body,
            events: Vec::new(),
            truncated: self.original_request_truncated
                || self.attempt_request_truncated
                || self.attempt_truncated,
            content_sha256: String::new(),
        };
        self.archive.submit(trace);
    }
}

/// Shared collector attached to `FrameSender` for one native CLI invocation.
pub(crate) struct CliTraceCollector {
    budget_remaining: usize,
    truncated: bool,
    streamed_text: String,
    raw_stdout: Vec<u8>,
    raw_stderr: Vec<u8>,
    events: Vec<Value>,
}

impl CliTraceCollector {
    pub(crate) fn new(budget_bytes: usize) -> Self {
        Self {
            budget_remaining: budget_bytes,
            truncated: false,
            streamed_text: String::new(),
            raw_stdout: Vec::new(),
            raw_stderr: Vec::new(),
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

    /// Observe raw scrubbed stdout bytes (NDJSON lines including reasoning/thinking events, or
    /// native byte chunks) emitted by any CLI child process.
    pub(crate) fn observe_raw_stdout(&mut self, bytes: &[u8]) {
        push_bounded_bytes(
            &mut self.raw_stdout,
            bytes,
            &mut self.budget_remaining,
            &mut self.truncated,
        );
    }

    /// Observe raw scrubbed stderr bytes emitted by any CLI child process.
    pub(crate) fn observe_raw_stderr(&mut self, bytes: &[u8]) {
        push_bounded_bytes(
            &mut self.raw_stderr,
            bytes,
            &mut self.budget_remaining,
            &mut self.truncated,
        );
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
                    &mut self.streamed_text,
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
                if self.streamed_text.is_empty() && !response.is_empty() {
                    push_bounded_str(
                        &mut self.streamed_text,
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
                self.observe_raw_stdout(data);
            }
            ServerFrame::Stderr { data } => {
                self.observe_raw_stderr(data);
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

    /// Observe the exact MCP tool response delivered to the model after relay limit/timeout/cancel handling.
    pub(crate) fn observe_mcp_response(&mut self, id: &str, status: u16, body: &Value) {
        self.push_event(json!({
            "type": "mcp_response",
            "id": id,
            "status": status,
            "body": body,
        }));
    }
}

/// Terminal CLI outcome details recorded when finalizing [`CliTraceGuard`].
#[derive(Default)]
pub(crate) struct CliTerminalDetail<'a> {
    pub(crate) final_response: Option<&'a str>,
    pub(crate) structured_output: Option<&'a Value>,
    pub(crate) usage: Option<&'a UsageReport>,
    pub(crate) native_exit: Option<NativeExit>,
    pub(crate) error_message: Option<String>,
}

/// Drop guard guaranteeing every validated CLI invocation emits a trace on success, refusal,
/// failure, timeout, or cancellation.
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
    secrets: Vec<String>,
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
        driver: Option<DriverKind>,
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
            secrets: Vec::new(),
            emitted: false,
        };
        (guard, collector)
    }

    /// Register a gateway-injected secret (API key or local MCP bearer token) so it is scrubbed
    /// from every captured CLI response, error, and event field before persistence.
    pub(crate) fn add_secret(&mut self, secret: &str) {
        if !secret.is_empty() && !self.secrets.iter().any(|s| s == secret) {
            self.secrets.push(secret.to_owned());
        }
    }

    /// Attach the selected account, resolved model, and driver once a pool lease is acquired.
    pub(crate) fn set_selected(&mut self, account: String, model: String, driver: DriverKind) {
        self.account = account;
        self.model = model;
        if let TraceTransport::CliHarness {
            driver: ref mut d, ..
        } = self.transport
        {
            *d = Some(driver);
        }
    }

    pub(crate) fn finish(
        mut self,
        status: u16,
        outcome: String,
        detail: CliTerminalDetail<'_>,
        ended_ms: i64,
    ) {
        self.emit(status, outcome, detail, ended_ms);
    }

    fn emit(&mut self, status: u16, outcome: String, detail: CliTerminalDetail<'_>, ended_ms: i64) {
        if self.emitted {
            return;
        }
        self.emitted = true;
        let mut col_guard = self.collector.lock().unwrap_or_else(|e| e.into_inner());
        let col = &mut *col_guard;

        let is_native = matches!(
            self.transport,
            TraceTransport::CliHarness {
                driver: Some(DriverKind::AgyNative),
                ..
            }
        );
        let streamed_text = std::mem::take(&mut col.streamed_text);
        let raw_stdout = std::mem::take(&mut col.raw_stdout);
        let raw_stderr = std::mem::take(&mut col.raw_stderr);

        // Build canonical response_body while preserving both final response and distinct streamed/raw output.
        let mut response_body = String::new();
        if is_native {
            match String::from_utf8(raw_stdout) {
                Ok(text) => response_body = text,
                Err(err) => {
                    let bytes = err.into_bytes();
                    let encoded_b64 = BASE64_STANDARD.encode(&bytes);
                    col.push_event(json!({
                        "type": "native_stdout_b64",
                        "data": encoded_b64,
                    }));
                    response_body = String::from_utf8_lossy(&bytes).into_owned();
                }
            }
        } else {
            if let Some(final_resp) = detail.final_response.filter(|s| !s.is_empty()) {
                push_bounded_str(
                    &mut response_body,
                    final_resp,
                    &mut col.budget_remaining,
                    &mut col.truncated,
                );
                if !streamed_text.is_empty() && streamed_text != final_resp {
                    col.push_event(json!({
                        "type": "streamed_text",
                        "text": streamed_text,
                    }));
                }
            } else {
                response_body = streamed_text;
            }
            if !raw_stdout.is_empty() {
                match String::from_utf8(raw_stdout) {
                    Ok(raw_text) => {
                        col.push_event(json!({
                            "type": "raw_stdout",
                            "text": raw_text,
                        }));
                    }
                    Err(err) => {
                        let bytes = err.into_bytes();
                        col.push_event(json!({
                            "type": "raw_stdout_b64",
                            "data": BASE64_STANDARD.encode(&bytes),
                        }));
                    }
                }
            }
        }

        if let Some(structured) = detail.structured_output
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

        if let Some(exit) = detail.native_exit
            && !col.events.iter().any(|e| e["type"] == "exit")
        {
            col.push_event(json!({
                "type": "exit",
                "code": exit.code,
                "signal": exit.signal,
            }));
        }
        if let Some(usage) = detail.usage
            && !col.events.iter().any(|e| e["type"] == "completed")
            && let Ok(v) = serde_json::to_value(usage)
        {
            col.push_event(json!({
                "type": "terminal_usage",
                "usage": v,
            }));
        }

        // Assemble error_body strictly within the remaining capture budget.
        let mut error_buf = String::new();
        if let Some(msg) = detail.error_message.as_deref().filter(|s| !s.is_empty()) {
            push_bounded_str(
                &mut error_buf,
                msg,
                &mut col.budget_remaining,
                &mut col.truncated,
            );
        }
        if !raw_stderr.is_empty() {
            let stderr_text = match String::from_utf8(raw_stderr) {
                Ok(text) => text,
                Err(err) => {
                    let bytes = err.into_bytes();
                    col.push_event(json!({
                        "type": "native_stderr_b64",
                        "data": BASE64_STANDARD.encode(&bytes),
                    }));
                    String::from_utf8_lossy(&bytes).into_owned()
                }
            };
            if !error_buf.is_empty() {
                push_bounded_str(
                    &mut error_buf,
                    "\n[stderr]\n",
                    &mut col.budget_remaining,
                    &mut col.truncated,
                );
            }
            push_bounded_str(
                &mut error_buf,
                &stderr_text,
                &mut col.budget_remaining,
                &mut col.truncated,
            );
        }
        if !self.secrets.is_empty() {
            response_body = scrub_str_secrets(&response_body, &self.secrets);
            if !error_buf.is_empty() {
                error_buf = scrub_str_secrets(&error_buf, &self.secrets);
            }
            for ev in &mut col.events {
                scrub_value_secrets(ev, &self.secrets);
            }
        }
        let error_body = (!error_buf.is_empty()).then_some(error_buf);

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
            original_request_body: None,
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
            self.emit(
                499,
                "cancelled".into(),
                CliTerminalDetail::default(),
                ended_ms,
            );
        }
    }
}

fn scrub_str_secrets(input: &str, secrets: &[String]) -> String {
    let mut out = input.to_owned();
    for secret in secrets {
        if !secret.is_empty() && out.contains(secret.as_str()) {
            out = out.replace(secret.as_str(), "[REDACTED]");
        }
    }
    out
}

fn scrub_value_secrets(value: &mut Value, secrets: &[String]) {
    match value {
        Value::String(s) => {
            if secrets
                .iter()
                .any(|sec| !sec.is_empty() && s.contains(sec.as_str()))
            {
                *s = scrub_str_secrets(s, secrets);
            }
        }
        Value::Array(items) => {
            for item in items {
                scrub_value_secrets(item, secrets);
            }
        }
        Value::Object(map) => {
            for v in map.values_mut() {
                scrub_value_secrets(v, secrets);
            }
        }
        _ => {}
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use symbiotic_harness::protocol::Mode;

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
    fn permissions_duplicate_request_ids_and_integrity_roundtrip() {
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

            for reply in ["first", "second"] {
                let mut http = HttpTraceCollector::new(
                    Arc::clone(&archive),
                    StreamDialect::AnthropicMessages,
                    PassthroughMethod::Post,
                    "/v1/messages".into(),
                    1_767_110_400_000,
                    br#"{"messages":[{"role":"user","content":"hi"}]}"#,
                );
                http.push_response(reply.as_bytes());
                http.emit_attempt(
                    "dup-req-id".into(),
                    "job-1".into(),
                    "anthropic_messages".into(),
                    "default/claude".into(),
                    "claude-opus-5-6".into(),
                    200,
                    "complete".into(),
                    1_767_110_401_000,
                );
            }
            archive.flush_blocking();

            assert_eq!(
                fs::metadata(archive_dir.join(INDEX_FILENAME))
                    .unwrap()
                    .permissions()
                    .mode()
                    & 0o777,
                expected_file_mode
            );
            let all = TraceArchive::read_all_by_request_id(&archive_dir, "dup-req-id").unwrap();
            assert_eq!(all.len(), 2);
            assert_eq!(all[0].response_body, "first");
            assert_eq!(all[1].response_body, "second");
            let latest = TraceArchive::read_by_request_id(&archive_dir, "dup-req-id")
                .unwrap()
                .unwrap();
            assert_eq!(latest.response_body, "second");
            assert_eq!(latest.compute_content_sha256(), latest.content_sha256);
        }
    }

    #[test]
    fn monotonic_pack_rotation_pack_limit_and_local_cap() {
        let dir = tempfile::tempdir().unwrap();
        let archive_dir = dir.path().join("traces");
        let cfg = TraceArchiveConfig {
            dir: archive_dir.clone(),
            group_readable: false,
            max_entry_bytes: 128 * 1024,
            max_pack_bytes: MIN_MAX_PACK_BYTES, // 64 KiB
            max_local_bytes: 140 * 1024,
        };
        let archive = TraceArchive::open(cfg).unwrap();

        // 1. Single entry > max_pack_bytes must be dropped rather than violating pack limit.
        let oversized = vec![b'z'; 90 * 1024];
        let mut big = HttpTraceCollector::new(
            Arc::clone(&archive),
            StreamDialect::OpenaiChatCompletions,
            PassthroughMethod::Post,
            "/v1/chat/completions".into(),
            1_767_110_400_000,
            &oversized,
        );
        big.push_response(&oversized);
        big.emit_attempt(
            "too-big".into(),
            "job".into(),
            "deepseek".into(),
            "default/deepseek".into(),
            "deepseek-chat".into(),
            200,
            "complete".into(),
            1_767_110_401_000,
        );
        archive.flush_blocking();
        assert!(
            TraceArchive::read_by_request_id(&archive_dir, "too-big")
                .unwrap()
                .is_none()
        );
        assert_eq!(archive.dropped_count(), 1);

        // 2. Monotonic rotation: once segment 0 rotates to segment 1, a smaller entry must stay in segment 1.
        let medium = vec![b'a'; 36 * 1024];
        for id in ["seg0-a", "seg1-b"] {
            let mut h = HttpTraceCollector::new(
                Arc::clone(&archive),
                StreamDialect::OpenaiChatCompletions,
                PassthroughMethod::Post,
                "/v1/chat/completions".into(),
                1_767_110_400_000,
                &medium,
            );
            h.emit_attempt(
                id.into(),
                "job".into(),
                "deepseek".into(),
                "default/deepseek".into(),
                "deepseek-chat".into(),
                200,
                "complete".into(),
                1_767_110_401_000,
            );
        }
        let mut small = HttpTraceCollector::new(
            Arc::clone(&archive),
            StreamDialect::OpenaiChatCompletions,
            PassthroughMethod::Post,
            "/v1/chat/completions".into(),
            1_767_110_400_000,
            b"small-after-rotate",
        );
        small.emit_attempt(
            "seg1-small".into(),
            "job".into(),
            "deepseek".into(),
            "default/deepseek".into(),
            "deepseek-chat".into(),
            200,
            "complete".into(),
            1_767_110_401_000,
        );
        archive.flush_blocking();

        let seg0 = archive_dir.join("packs/2025-12-30T16.jsonl");
        let seg1 = archive_dir.join("packs/2025-12-30T16-001.jsonl");
        assert!(seg0.exists() && seg1.exists());
        assert!(fs::read_to_string(&seg1).unwrap().contains("seg1-small"));
        assert!(!fs::read_to_string(&seg0).unwrap().contains("seg1-small"));
        assert!(fs::metadata(&seg0).unwrap().len() <= MIN_MAX_PACK_BYTES);
        assert!(fs::metadata(&seg1).unwrap().len() <= MIN_MAX_PACK_BYTES);
    }

    #[test]
    fn native_cli_preserves_split_utf8_non_utf8_and_bounds_terminal_errors() {
        let dir = tempfile::tempdir().unwrap();
        let archive_dir = dir.path().join("traces");
        let cfg = TraceArchiveConfig {
            dir: archive_dir.clone(),
            group_readable: false,
            max_entry_bytes: MIN_MAX_ENTRY_BYTES,
            max_pack_bytes: MIN_MAX_PACK_BYTES,
            max_local_bytes: DEFAULT_MAX_LOCAL_BYTES,
        };
        let archive = TraceArchive::open(cfg).unwrap();
        let invoke: InvokeRequest = serde_json::from_value(json!({
            "family": "agy",
            "model": "gemini",
            "mode": Mode::Native,
            "prompt": "hi",
        }))
        .unwrap();

        // Split multi-byte UTF-8 ("€" = [0xE2, 0x82, 0xAC]) across two Stdout frames.
        let (guard, col) = CliTraceGuard::start(
            Arc::clone(&archive),
            "utf8-split".into(),
            "job".into(),
            "cli:agy".into(),
            "default/agy".into(),
            "gemini".into(),
            Some(DriverKind::AgyNative),
            &invoke,
            1_767_110_400_000,
        );
        {
            let mut c = col.lock().unwrap();
            c.observe_server_frame(&ServerFrame::Stdout {
                data: vec![b'a', 0xE2],
            });
            c.observe_server_frame(&ServerFrame::Stdout {
                data: vec![0x82, 0xAC, b'b'],
            });
        }
        guard.finish(
            200,
            "success".into(),
            CliTerminalDetail {
                native_exit: Some(NativeExit {
                    code: Some(0),
                    signal: None,
                }),
                ..Default::default()
            },
            1_767_110_401_000,
        );

        // Non-UTF-8 bytes + oversized terminal diagnostic must be reversible and bounded.
        let (guard2, col2) = CliTraceGuard::start(
            Arc::clone(&archive),
            "raw-bytes".into(),
            "job".into(),
            "cli:agy".into(),
            "default/agy".into(),
            "gemini".into(),
            Some(DriverKind::AgyNative),
            &invoke,
            1_767_110_402_000,
        );
        col2.lock()
            .unwrap()
            .observe_server_frame(&ServerFrame::Stdout {
                data: vec![0xFF, 0xFE, 0x00, b'x'],
            });
        guard2.finish(
            502,
            "driver_failed".into(),
            CliTerminalDetail {
                error_message: Some("E".repeat(MIN_MAX_ENTRY_BYTES * 2)),
                ..Default::default()
            },
            1_767_110_403_000,
        );
        archive.flush_blocking();

        let split = TraceArchive::read_by_request_id(&archive_dir, "utf8-split")
            .unwrap()
            .unwrap();
        assert_eq!(split.response_body, "a€b");
        assert!(
            split
                .events
                .iter()
                .any(|e| e["type"] == "exit" && e["code"] == 0)
        );

        let raw = TraceArchive::read_by_request_id(&archive_dir, "raw-bytes")
            .unwrap()
            .unwrap();
        assert!(raw.truncated);
        assert!(raw.error_body.as_deref().unwrap().len() <= MIN_MAX_ENTRY_BYTES);
        let b64 = raw
            .events
            .iter()
            .find(|e| e["type"] == "native_stdout_b64")
            .and_then(|e| e["data"].as_str())
            .expect("reversible base64 event missing");
        assert_eq!(
            BASE64_STANDARD.decode(b64).unwrap(),
            vec![0xFF, 0xFE, 0x00, b'x']
        );
    }
}
