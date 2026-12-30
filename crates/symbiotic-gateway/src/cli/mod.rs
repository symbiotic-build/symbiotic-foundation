//! Native CLI session server and reverse MCP bridge for `symbiotic-gateway`.
//!
//! Accepts duplex HTTP/2 (`h2c`) `/agent/streams/harness` requests from `symbiotic-harness`
//! (direct or tunneled through a control relay), delegates account concurrency and durable
//! cooldowns to `symbiotic-ai-runtime` (`AccountAdmission`), runs unmodified native CLIs
//! (`agy acp`, `agy -p`, `claude -p`, `codex exec`), tunnels workspace tool calls via `McpRelay`,
//! and records token/usage telemetry into `symbiotic-gateway`'s durable `outbox.sqlite` (`RequestRecord`).

pub mod drivers;
pub mod egress_bridge;
pub mod mcp_relay;
mod tested_binary;

use crate::{
    Gateway, GatewayConfig, GatewayError,
    records::{Meter, Records, RequestRecord, Usage},
    secrets::SecretSource,
};
use bytes::Bytes;
use drivers::{DriverContext, DriverKind, LatestUsage, MAX_ARGV_ELEMENT_BYTES};
use futures_util::stream::poll_fn;
use http_body_util::StreamBody;
use hyper::{
    Method, Request, Response, StatusCode,
    body::{Frame, Incoming},
    service::service_fn,
};
use hyper_util::rt::{TokioExecutor, TokioIo};
use mcp_relay::{McpEndpoint, McpRelay, McpRelayHandle};
use serde::{Deserialize, Serialize};
use std::{
    collections::{BTreeMap, HashMap, HashSet},
    fs,
    future::Future,
    os::unix::fs::PermissionsExt,
    path::{Path, PathBuf},
    sync::{
        Arc, Mutex,
        atomic::{AtomicBool, AtomicUsize, Ordering},
    },
    time::Duration,
};
use symbiotic_ai_runtime::{AccountAdmission, BindingIdentity, ModelQueueConfig, Runtime};
use symbiotic_core::QueueItemId;
use symbiotic_harness::{
    ndjson::NdjsonReader,
    protocol::{
        self, ClientFrame, InvokeRequest, MAX_NDJSON_FRAME_BYTES, Mode, ServerFrame, valid_family,
        valid_identity,
    },
};
use tokio::{
    net::{UnixListener, UnixStream},
    sync::{Notify, OwnedSemaphorePermit, Semaphore, mpsc, watch},
    task::JoinSet,
};
use zeroize::Zeroizing;

const STREAM_CHANNEL_CAPACITY: usize = 64;
const SHUTDOWN_DRAIN_GRACE: Duration = Duration::from_secs(5);
/// Every matching account is busy or on cooldown.
const ACCOUNT_UNAVAILABLE: &str = "account_unavailable";
/// A waiting call tells its caller this often that it still waits, so no connection on the way
/// takes it for dead.
const WAITING_NOTICE: Duration = Duration::from_secs(30);
/// A cooldown ends without a signal, so the first call in the line looks this often.
const COOLDOWN_POLL: Duration = Duration::from_secs(1);

type NdjsonBoxStream =
    futures_util::stream::BoxStream<'static, std::result::Result<Frame<Bytes>, std::io::Error>>;
type NdjsonBody = StreamBody<NdjsonBoxStream>;

/// Configuration for native CLI / MCP-bridged sessions hosted by `symbiotic-gateway`.
#[derive(Clone, Debug, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct CliConfig {
    /// Unix socket path served over HTTP/2 (`h2c`) at `/agent/streams/harness`.
    pub socket_path: PathBuf,
    /// When `true`, bind `0660` inside a `0750`/`02750` group directory (`server::bind_forwarder_path`);
    /// otherwise bind `0600` inside an owner-only `0700` directory (`server::bind_path`).
    #[serde(default)]
    pub group_readable: bool,
    /// Peer UID authorized to connect on `socket_path` via `SO_PEERCRED`.
    /// Required when `group_readable` is `true`; defaults to the gateway's own EUID otherwise.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub peer_uid: Option<u32>,
    /// Maximum concurrent Unix socket connections accepted by the CLI server.
    #[serde(default = "default_max_connections")]
    pub max_connections: usize,
    /// Root directory for ephemeral `0700` per-run CLI working directories and temp files.
    pub runtime_root: PathBuf,
    /// Optional outbound proxy (`http://`, `https://`, or `unix:///abs/path` Unix socket) inherited by CLI accounts unless overridden.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub egress_proxy: Option<String>,
    /// How long a call waits when every matching account is busy or on cooldown. `0` refuses it at once.
    /// Calls that the same accounts can serve start in the order in which they came.
    #[serde(default)]
    pub max_queue_wait_seconds: u64,
    /// Configured native CLI account pool entries.
    #[serde(default)]
    pub accounts: Vec<CliAccountConfig>,
}

/// Configured native CLI account route.
#[derive(Clone, Debug, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct CliAccountConfig {
    /// Tenant scope shared with `Records` and `symbiotic-ai-runtime` admission (`default`).
    #[serde(default = "default_tenant")]
    pub tenant: String,
    pub id: String,
    pub family: String,
    pub driver: DriverKind,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub binary: Option<PathBuf>,
    /// SHA-256 of the `binary` that passed the marker test. An `agy` driver refuses every other content.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub tested_binary_sha256: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub home_dir: Option<PathBuf>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub api_key_file: Option<PathBuf>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub default_model: Option<String>,
    /// Optional per-account outbound proxy (`http://`, `https://`, or `unix:///abs/path`), overriding `cli.egress_proxy` and `account.env`.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub egress_proxy: Option<String>,
    #[serde(default)]
    pub env: BTreeMap<String, String>,
    #[serde(default = "default_max_in_flight")]
    pub max_in_flight: usize,
    #[serde(default = "default_cooldown_secs")]
    pub cooldown_secs: u64,
    #[serde(default = "default_enabled")]
    pub enabled: bool,
}

impl CliAccountConfig {
    /// Canonical `tenant/account` scope matching `passthrough` routes in `Records` and Core.
    pub fn record_account(&self) -> String {
        format!("{}/{}", self.tenant, self.id)
    }

    /// Runtime admission identity (`cli:<family>`) for this configured account.
    pub(crate) fn identity(&self) -> BindingIdentity {
        BindingIdentity::new(
            &self.tenant,
            format!("cli:{}", self.family),
            "cli-v1",
            &self.id,
        )
    }
}

fn default_max_connections() -> usize {
    64
}

fn default_tenant() -> String {
    "default".into()
}

fn default_max_in_flight() -> usize {
    1
}

fn default_cooldown_secs() -> u64 {
    60
}

fn default_enabled() -> bool {
    true
}

pub(crate) fn validate(
    config: &GatewayConfig,
    cli: &CliConfig,
    passthrough_policies: &crate::passthrough::ScopePolicyMap,
) -> Result<(), GatewayError> {
    if !cli.socket_path.is_absolute()
        || !cli.runtime_root.is_absolute()
        || (cli.group_readable && cli.peer_uid.is_none())
        || cli.max_connections == 0
        || cli.max_connections > Semaphore::MAX_PERMITS
        || config.core_socket_path.is_none()
        || config.core_socket_path.as_deref() == Some(cli.socket_path.as_path())
        || cli.socket_path == config.passthrough.socket_path
        || config
            .passthrough
            .forwarder
            .as_ref()
            .is_some_and(|f| f.socket_path == cli.socket_path)
        || cli.accounts.is_empty()
    {
        return Err(GatewayError::InvalidRequest);
    }
    if let Some(ref proxy) = cli.egress_proxy
        && egress_bridge::parse_unix_proxy_url(proxy).is_err()
    {
        return Err(GatewayError::InvalidRequest);
    }

    let mut seen_ids = HashSet::new();
    for acc in &cli.accounts {
        if !valid_identity(&acc.tenant)
            || !valid_identity(&acc.id)
            || !seen_ids.insert(acc.id.as_str())
            || !valid_family(&acc.family)
            || acc.max_in_flight == 0
            || acc.max_in_flight > Semaphore::MAX_PERMITS
            || chrono::Duration::from_std(Duration::from_secs(acc.cooldown_secs)).is_err()
        {
            return Err(GatewayError::InvalidRequest);
        }
        if acc.driver.is_agy()
            && (acc.api_key_file.is_some() || acc.enabled && acc.binary.is_none())
        {
            return Err(GatewayError::InvalidRequest);
        }
        if let Some(ref key_file) = acc.api_key_file
            && !key_file.is_absolute()
        {
            return Err(GatewayError::InvalidRequest);
        }
        if let Some(ref proxy) = acc.egress_proxy
            && egress_bridge::parse_unix_proxy_url(proxy).is_err()
        {
            return Err(GatewayError::InvalidRequest);
        }
        // Co-hosting a native CLI account with a passthrough route sharing the same
        // unshared `(tenant, account)` is supported only when both use matching unpaced policies.
        let cli_identity = acc.identity();
        let scope = symbiotic_ai_runtime::account_scope(&cli_identity, None)
            .map_err(|_| GatewayError::InvalidRequest)?;
        if let Some(&(max_in_flight, rpm, burst)) = passthrough_policies.get(&scope)
            && (rpm.is_some() || burst != 0 || max_in_flight != acc.max_in_flight)
        {
            return Err(GatewayError::InvalidRequest);
        }
    }
    Ok(())
}

struct CooldownGuard {
    local_until: Mutex<Option<chrono::DateTime<chrono::Utc>>>,
}

impl CooldownGuard {
    fn new() -> Self {
        Self {
            local_until: Mutex::new(None),
        }
    }

    fn note_local_until(&self, target: chrono::DateTime<chrono::Utc>) {
        let mut guard = self.local_until.lock().unwrap_or_else(|e| e.into_inner());
        *guard = Some(match *guard {
            Some(existing) if existing > target => existing,
            _ => target,
        });
    }

    fn is_active(&self, now: chrono::DateTime<chrono::Utc>) -> bool {
        self.local_until
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .is_some_and(|until| until > now)
    }
}

struct AccountSlot {
    config: CliAccountConfig,
    admission: AccountAdmission,
    cooldown_guard: Arc<CooldownGuard>,
}

/// Runtime-backed CLI account pool delegating concurrency slots and durable cooldowns to
/// `symbiotic-ai-runtime`'s shared `AccountAdmission` and respecting `Records` quota gates.
#[derive(Clone)]
pub(crate) struct CliPool {
    slots: Arc<Vec<AccountSlot>>,
    cursor: Arc<AtomicUsize>,
    /// Told whenever a place becomes free.
    released: Arc<Notify>,
    /// The lines of waiting calls, by the accounts that can serve them. The holder of a line is the next to get a place.
    lines: Arc<Mutex<Lines>>,
}

/// A held place of an account. It tells the waiting calls when it becomes free.
struct Place {
    permit: Option<OwnedSemaphorePermit>,
    released: Arc<Notify>,
}

impl Drop for Place {
    fn drop(&mut self) {
        drop(self.permit.take());
        self.released.notify_waiters();
    }
}

/// Active lease holding a runtime semaphore permit for a selected CLI account.
pub(crate) struct CliLease {
    pub account: CliAccountConfig,
    admission: AccountAdmission,
    cooldown_guard: Arc<CooldownGuard>,
    permit: Option<Place>,
    pub claude_json_schema: Option<String>,
}

impl CliLease {
    /// Hold the account slot across durable cooldown persistence on failure and surface
    /// storage errors so Gateway refuses further admission for the affected account until recovery.
    pub async fn finish(
        mut self,
        success: bool,
        cooldown_override: Option<Duration>,
        now: chrono::DateTime<chrono::Utc>,
    ) -> Result<(), String> {
        let mut persist_result = Ok(());
        if !success {
            let dur = cooldown_override
                .unwrap_or_else(|| Duration::from_secs(self.account.cooldown_secs));
            if !dur.is_zero() {
                match chrono::Duration::from_std(dur)
                    .ok()
                    .and_then(|delta| now.checked_add_signed(delta))
                {
                    None => {
                        let _ = self.admission.note_cooldown_write_failed().await;
                        tracing::error!(
                            account = %self.account.id,
                            cooldown_secs = dur.as_secs(),
                            "cli account cooldown duration overflow; halting admission for account"
                        );
                        persist_result = Err("cooldown_duration_overflow".to_string());
                    }
                    Some(target) => {
                        self.cooldown_guard.note_local_until(target);
                        if let Err(err) = self.admission.note_cooldown(target).await {
                            tracing::error!(
                                account = %self.account.id,
                                error = %err,
                                "failed to persist cli account cooldown; halting admission for account"
                            );
                            persist_result = Err(err.to_string());
                        }
                    }
                }
            }
        }
        self.permit.take();
        persist_result
    }
}

/// Exhausted account attribution carried out of `CliPool::acquire` on pool-level quota refusals.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct QuotaRefusalScope {
    /// Configured Core budget account scope (`<tenant>/<id>`).
    pub account: String,
    /// Configured default model of the attributed exhausted account.
    pub default_model: Option<String>,
}

fn note_exhausted_scope(
    dst: &mut Option<QuotaRefusalScope>,
    scope: String,
    default_model: &Option<String>,
) {
    if dst.is_none() {
        *dst = Some(QuotaRefusalScope {
            account: scope,
            default_model: default_model.clone(),
        });
    }
}

async fn closed_native_account(
    records: &Records,
    scope: &str,
    passthrough: Option<&crate::passthrough::Passthrough>,
) -> Result<bool, GatewayError> {
    if let Some(reader) = passthrough.and_then(|p| p.usage_reader_for_account(scope)) {
        records.closed_native_with(scope, Some(reader)).await
    } else {
        records.closed_native(scope).await
    }
}

type AcquireError = (&'static str, String, Option<QuotaRefusalScope>);
type Lines = HashMap<Vec<usize>, Arc<tokio::sync::Mutex<()>>>;

impl CliPool {
    /// Register every CLI account with the gateway's shared `Runtime`.
    pub fn open(accounts: &[CliAccountConfig], runtime: &Runtime) -> Result<Self, GatewayError> {
        let mut slots = Vec::with_capacity(accounts.len());
        for acc in accounts {
            let identity = acc.identity();
            let policy = ModelQueueConfig {
                max_in_flight: acc.max_in_flight,
                ..Default::default()
            };
            let admission = runtime
                .account_admission(&identity, None, policy)
                .map_err(|_| GatewayError::InvalidRequest)?;
            slots.push(AccountSlot {
                config: acc.clone(),
                admission,
                cooldown_guard: Arc::new(CooldownGuard::new()),
            });
        }
        Ok(Self {
            slots: Arc::new(slots),
            cursor: Arc::new(AtomicUsize::new(0)),
            released: Arc::default(),
            lines: Arc::default(),
        })
    }

    /// The accounts that can serve the request at some time, whether they are free now or not.
    fn matching(
        &self,
        req: &InvokeRequest,
        claude_schema_cache: &mut Option<Option<String>>,
    ) -> Result<Vec<usize>, AcquireError> {
        let family = &req.family;
        let mut refusal = (
            "family_not_configured",
            format!("no enabled account for family {family}"),
        );
        let mut matching: Vec<usize> = (0..self.slots.len())
            .filter(|&idx| {
                let acc = &self.slots[idx].config;
                acc.enabled && acc.family == *family
            })
            .collect();
        let mut keep = |code, reason: &str, fits: &mut dyn FnMut(DriverKind) -> bool| {
            if !matching.is_empty() {
                refusal = (
                    code,
                    format!("no enabled account for family {family} {reason}"),
                );
                matching.retain(|&idx| fits(self.slots[idx].config.driver));
            }
        };
        keep(
            "unsupported_mode",
            "supports requested mode",
            &mut |driver| driver_supports_mode(driver, req.mode),
        );
        keep(
            "unsupported_json_schema",
            "enforces json_schema",
            &mut |driver| req.json_schema.is_none() || driver_supports_json_schema(driver),
        );
        keep(
            "invalid_input",
            "takes a prompt or a schema of this length",
            &mut |driver| prompt_within_bounds(driver, req, claude_schema_cache),
        );
        if matching.is_empty() {
            return Err((refusal.0, refusal.1, None));
        }
        Ok(matching)
    }

    /// The line in which a request waits. Requests that the same accounts can serve share one line, so none waits
    /// behind a request for another account.
    fn line(&self, req: &InvokeRequest) -> Result<Arc<tokio::sync::Mutex<()>>, AcquireError> {
        let matching = self.matching(req, &mut None)?;
        let mut lines = self.lines.lock().unwrap_or_else(|e| e.into_inner());
        Ok(lines.entry(matching).or_default().clone())
    }

    /// Select an eligible account slot, checking mode, schema, length, quota gate, and cooldown.
    pub async fn acquire(
        &self,
        req: &InvokeRequest,
        records: &Records,
        passthrough: Option<&crate::passthrough::Passthrough>,
    ) -> Result<CliLease, AcquireError> {
        let mut claude_schema_cache: Option<Option<String>> = None;
        let matching = self.matching(req, &mut claude_schema_cache)?;
        let len = self.slots.len();
        let start = self.cursor.load(Ordering::Relaxed) % len;
        let now = (records.clock)();
        let mut saw_quota_open = false;
        let mut saw_non_quota_rejection = false;
        let mut saw_cooldown_persist_failed = false;
        let mut exhausted_account: Option<QuotaRefusalScope> = None;
        let mut candidates: Vec<(u8, usize, usize, bool)> = Vec::new();

        for offset in 0..len {
            let idx = (start + offset) % len;
            if !matching.contains(&idx) {
                continue;
            }
            let slot = &self.slots[idx];
            let acc = &slot.config;

            if slot.admission.is_cooldown_write_failed() {
                saw_cooldown_persist_failed = true;
                continue;
            }

            let mut refreshed_in_rank = false;
            if requires_quota_gate(acc) {
                let scope = acc.record_account();
                if records.is_closed(&scope).unwrap_or(true) {
                    refreshed_in_rank = true;
                    if closed_native_account(records, &scope, passthrough)
                        .await
                        .unwrap_or(true)
                    {
                        note_exhausted_scope(&mut exhausted_account, scope, &acc.default_model);
                        continue;
                    }
                }
            }
            saw_quota_open = true;

            if slot.cooldown_guard.is_active(now) {
                saw_non_quota_rejection = true;
                continue;
            }
            let on_cooldown = match slot.admission.cooldown_until().await {
                Ok(Some(until)) => until > now,
                Ok(None) => false,
                Err(_) => true,
            };
            if on_cooldown {
                saw_non_quota_rejection = true;
                continue;
            }
            let available = slot.admission.available().unwrap_or(0);
            if available == 0 {
                saw_non_quota_rejection = true;
                continue;
            }
            let max = slot.admission.max_in_flight();
            let in_flight = max.saturating_sub(available);
            let tier = match (req.mode, acc.driver) {
                (Mode::Stateless, DriverKind::AgyAcp) => 1,
                _ => 0,
            };
            candidates.push((tier, in_flight, idx, refreshed_in_rank));
        }

        candidates.sort_by_key(|c| (c.0, c.1));

        for (_, _, idx, refreshed_in_rank) in candidates {
            let slot = &self.slots[idx];
            let Ok(Some(permit)) = slot.admission.try_acquire() else {
                saw_non_quota_rejection = true;
                continue;
            };
            let permit = Place {
                permit: Some(permit),
                released: self.released.clone(),
            };
            if requires_quota_gate(&slot.config) && !refreshed_in_rank {
                let scope = slot.config.record_account();
                if closed_native_account(records, &scope, passthrough)
                    .await
                    .unwrap_or(true)
                {
                    note_exhausted_scope(&mut exhausted_account, scope, &slot.config.default_model);
                    drop(permit);
                    continue;
                }
            }
            if let Ok(_gate) = slot.admission.send_gate().await {
                if slot.admission.is_cooldown_write_failed() {
                    saw_cooldown_persist_failed = true;
                    drop(_gate);
                    drop(permit);
                    continue;
                }
                let check_now = (records.clock)();
                let on_cooldown = slot.cooldown_guard.is_active(check_now)
                    || match slot.admission.cooldown_until().await {
                        Ok(Some(until)) => until > check_now,
                        Ok(None) => false,
                        Err(_) => true,
                    };
                if on_cooldown {
                    saw_non_quota_rejection = true;
                    drop(_gate);
                    drop(permit);
                    continue;
                }
                if requires_quota_gate(&slot.config) {
                    let scope = slot.config.record_account();
                    if records.is_closed(&scope).unwrap_or(true) {
                        note_exhausted_scope(
                            &mut exhausted_account,
                            scope,
                            &slot.config.default_model,
                        );
                        drop(_gate);
                        drop(permit);
                        continue;
                    }
                }
            } else {
                saw_non_quota_rejection = true;
                drop(permit);
                continue;
            }
            self.cursor.store((idx + 1) % len, Ordering::Relaxed);
            let claude_json_schema = if slot.config.driver == DriverKind::Claude {
                claude_schema_cache.flatten()
            } else {
                None
            };
            return Ok(CliLease {
                account: slot.config.clone(),
                admission: slot.admission.clone(),
                cooldown_guard: slot.cooldown_guard.clone(),
                permit: Some(permit),
                claude_json_schema,
            });
        }

        if saw_cooldown_persist_failed && !saw_non_quota_rejection && exhausted_account.is_none() {
            return Err((
                "cooldown_persist_failed",
                format!(
                    "dispatch refused: durable cooldown persistence previously failed for eligible accounts in family {}; admission halted for affected accounts until gateway storage recovery",
                    req.family
                ),
                None,
            ));
        }
        if !saw_non_quota_rejection && (!saw_quota_open || exhausted_account.is_some()) {
            return Err((
                "quota_exhausted",
                format!("quota exhausted for family {}", req.family),
                exhausted_account,
            ));
        }
        Err((
            ACCOUNT_UNAVAILABLE,
            format!("all accounts busy or on cooldown for family {}", req.family),
            None,
        ))
    }
}

fn driver_supports_mode(driver: DriverKind, mode: Mode) -> bool {
    match mode {
        Mode::Stateless => matches!(
            driver,
            DriverKind::AgyAcp | DriverKind::AgyPrint | DriverKind::Claude | DriverKind::Codex
        ),
        Mode::McpBridge => matches!(
            driver,
            DriverKind::AgyAcp | DriverKind::Claude | DriverKind::Codex
        ),
        Mode::Native => matches!(driver, DriverKind::AgyNative),
    }
}

fn driver_supports_json_schema(driver: DriverKind) -> bool {
    matches!(
        driver,
        DriverKind::AgyNative | DriverKind::AgyPrint | DriverKind::Claude | DriverKind::Codex
    )
}

/// `agy` 1.6.4 cuts a message after about 191 KB. The model sees a remark about it, but the caller does not: the call
/// ends with exit code 0. Longer material belongs into the files of the worker, which `agy` can read completely.
const MAX_AGY_PROMPT_BYTES: usize = 160 * 1024;

fn prompt_within_bounds(
    driver: DriverKind,
    req: &InvokeRequest,
    claude_schema_cache: &mut Option<Option<String>>,
) -> bool {
    match driver {
        DriverKind::AgyAcp | DriverKind::AgyNative | DriverKind::AgyPrint => {
            let before = req.system_prompt_append.as_deref().map_or(0, str::len);
            before + req.prompt.len() <= MAX_AGY_PROMPT_BYTES
        }
        DriverKind::Claude => match &req.json_schema {
            None => true,
            Some(schema) => claude_schema_cache
                .get_or_insert_with(|| {
                    drivers::encode_bounded_json_string(schema, MAX_ARGV_ELEMENT_BYTES)
                })
                .is_some(),
        },
        DriverKind::Codex => true,
    }
}

pub(crate) fn requires_quota_gate(acc: &CliAccountConfig) -> bool {
    acc.family == "codex" || acc.driver == DriverKind::Codex
}

pub(crate) struct CliState {
    config: CliConfig,
    pool: CliPool,
    api_keys: Arc<HashMap<String, Zeroizing<String>>>,
    records: Arc<Records>,
    trace_archive: Option<Arc<crate::trace_archive::TraceArchive>>,
    io_timeout: Duration,
    shutdown_tx: watch::Sender<bool>,
    invocations: Mutex<Option<JoinSet<bool>>>,
    persist_failed: AtomicBool,
    tested_binaries: Arc<tested_binary::TestedBinaries>,
}

impl CliState {
    pub(crate) fn open(
        gateway_cfg: &GatewayConfig,
        cli: &CliConfig,
        runtime: &Runtime,
        records: Arc<Records>,
        trace_archive: Option<Arc<crate::trace_archive::TraceArchive>>,
    ) -> Result<Arc<Self>, GatewayError> {
        symbiotic_ai_runtime::model::private_fs::ensure_private_dir(&cli.runtime_root)
            .map_err(|_| GatewayError::StateUnavailable)?;

        let mut api_keys = HashMap::new();
        for acc in &cli.accounts {
            if let Some(ref path) = acc.api_key_file {
                let raw = SecretSource::OwnerOnlyFile { path: path.clone() }
                    .load(gateway_cfg.max_secret_bytes)?;
                let text = String::from_utf8(raw.to_vec())
                    .map_err(|_| GatewayError::CredentialUnavailable)?;
                api_keys.insert(acc.id.clone(), Zeroizing::new(text.trim().to_string()));
            }
        }

        let pool = CliPool::open(&cli.accounts, runtime)?;
        let (shutdown_tx, _) = watch::channel(false);

        Ok(Arc::new(Self {
            config: cli.clone(),
            pool,
            api_keys: Arc::new(api_keys),
            records,
            trace_archive,
            io_timeout: Duration::from_secs(gateway_cfg.io_timeout_seconds),
            shutdown_tx,
            invocations: Mutex::new(Some(JoinSet::new())),
            persist_failed: AtomicBool::new(false),
            tested_binaries: Arc::default(),
        }))
    }

    fn note_invocation_result(&self, res: Result<bool, tokio::task::JoinError>) {
        match res {
            Ok(true) => self.persist_failed.store(true, Ordering::Release),
            Ok(false) => {}
            Err(err) => {
                tracing::warn!(error = %err, "cli invocation task panicked");
                self.persist_failed.store(true, Ordering::Release);
            }
        }
    }

    fn is_stopping(&self) -> bool {
        *self.shutdown_tx.borrow()
    }
}

/// Bind the configured CLI harness socket using `symbiotic-gateway`'s bind-lock rules.
pub fn bind(process: &Gateway) -> Result<Option<UnixListener>, GatewayError> {
    let Some(ref cli) = process.config().cli else {
        return Ok(None);
    };
    let listener = if cli.group_readable {
        crate::server::bind_forwarder_path(&cli.socket_path)?
    } else {
        crate::server::bind_path(&cli.socket_path)?
    };
    Ok(Some(listener))
}

/// Serve `/agent/streams/harness` until SIGTERM/SIGINT and flush `outbox.sqlite` on exit.
pub async fn serve(process: Gateway, listener: UnixListener) -> Result<(), GatewayError> {
    use tokio::signal::unix::{SignalKind, signal};
    let mut term = signal(SignalKind::terminate()).map_err(|_| GatewayError::StateUnavailable)?;
    let mut interrupt =
        signal(SignalKind::interrupt()).map_err(|_| GatewayError::StateUnavailable)?;
    let drain_outbox = process.config().passthrough.routes.is_empty();
    serve_until(
        process,
        listener,
        async move {
            let received = tokio::select! {
                received = term.recv() => received,
                received = interrupt.recv() => received,
            };
            received.ok_or(GatewayError::StateUnavailable)
        },
        drain_outbox,
    )
    .await
}

pub(crate) async fn serve_until(
    process: Gateway,
    listener: UnixListener,
    shutdown: impl Future<Output = Result<(), GatewayError>>,
    drain_outbox: bool,
) -> Result<(), GatewayError> {
    serve_until_with_flush_hook(process, listener, shutdown, drain_outbox, None).await
}

pub(crate) async fn serve_until_with_flush_hook(
    process: Gateway,
    listener: UnixListener,
    shutdown: impl Future<Output = Result<(), GatewayError>>,
    drain_outbox: bool,
    mut before_flush: Option<tokio::sync::oneshot::Sender<()>>,
) -> Result<(), GatewayError> {
    let Some(state) = process.cli_state() else {
        return Err(GatewayError::InvalidRequest);
    };
    let mut drainer = JoinSet::new();
    if drain_outbox {
        let records = state.records.clone();
        drainer.spawn(async move { records.run().await });
    }
    let conn_limit = Arc::new(Semaphore::new(state.config.max_connections));
    let mut connections = JoinSet::new();
    tokio::pin!(shutdown);
    loop {
        tokio::select! {
            biased;
            shutdown_result = &mut shutdown => {
                let mut active_invocations = {
                    let mut guard = state
                        .invocations
                        .lock()
                        .unwrap_or_else(|e| e.into_inner());
                    state.shutdown_tx.send_replace(true);
                    guard.take().unwrap_or_default()
                };
                let drain_result = tokio::time::timeout(SHUTDOWN_DRAIN_GRACE, async {
                    while let Some(res) = active_invocations.join_next().await {
                        state.note_invocation_result(res);
                    }
                })
                .await;
                let timed_out = drain_result.is_err();
                if timed_out {
                    tracing::error!(
                        remaining_tasks = active_invocations.len(),
                        "cli invocation drain exceeded grace timeout"
                    );
                    active_invocations.abort_all();
                    while active_invocations.join_next().await.is_some() {}
                }
                let grace_flush = tokio::time::timeout(Duration::from_secs(1), async {
                    while let Some(res) = connections.join_next().await {
                        if let Err(join_err) = res {
                            tracing::warn!(error = %join_err, "cli connection task panicked");
                        }
                    }
                })
                .await;
                if grace_flush.is_err() {
                    connections.abort_all();
                    while connections.join_next().await.is_some() {}
                }
                if let Some(tx) = before_flush.take() {
                    let _ = tx.send(());
                }
                state.records.outbox.flush().await?;
                if let Some(ref archive) = state.trace_archive {
                    archive.flush().await;
                }
                if timed_out || state.persist_failed.load(Ordering::Acquire) {
                    return Err(GatewayError::StateUnavailable);
                }
                return shutdown_result;
            }
            Some(result) = drainer.join_next(), if !drainer.is_empty() => {
                result.map_err(|_| GatewayError::StateUnavailable)??;
            }
            Some(result) = connections.join_next(), if !connections.is_empty() => {
                if let Err(join_err) = result {
                    tracing::warn!(error = %join_err, "cli connection task panicked");
                }
            }
            accepted = async {
                let permit = conn_limit
                    .clone()
                    .acquire_owned()
                    .await
                    .map_err(|_| GatewayError::StateUnavailable)?;
                let (stream, _) = listener
                    .accept()
                    .await
                    .map_err(|_| GatewayError::Transport)?;
                Ok::<_, GatewayError>((stream, permit))
            } => {
                let (stream, permit) = accepted?;
                // SAFETY: geteuid has no preconditions and does not access memory.
                let owner_uid = unsafe { libc::geteuid() };
                let expected_uid = state.config.peer_uid.unwrap_or(owner_uid);
                let Ok(peer) = stream.peer_cred() else {
                    tracing::warn!("cli harness refused connection without peer credentials");
                    continue;
                };
                if peer.uid() != expected_uid {
                    tracing::warn!(
                        peer_uid = peer.uid(),
                        expected_uid,
                        "cli harness refused peer with unexpected uid"
                    );
                    continue;
                }
                let conn_state = state.clone();
                let conn_shutdown = state.shutdown_tx.subscribe();
                connections.spawn(serve_connection(stream, conn_state, process.clone(), permit, conn_shutdown));
            }
        }
    }
}

struct ActiveStreamGuard(watch::Sender<usize>);

impl ActiveStreamGuard {
    fn acquire(tx: watch::Sender<usize>) -> Self {
        tx.send_modify(|count| *count += 1);
        Self(tx)
    }
}

impl Drop for ActiveStreamGuard {
    fn drop(&mut self) {
        self.0.send_modify(|count| *count = count.saturating_sub(1));
    }
}

async fn serve_connection(
    stream: UnixStream,
    state: Arc<CliState>,
    process: Gateway,
    _permit: OwnedSemaphorePermit,
    mut shutdown_rx: watch::Receiver<bool>,
) {
    let io_timeout = state.io_timeout;
    let (active_tx, mut active_rx) = watch::channel(0usize);
    let (drain_close_tx, mut drain_close_rx) = watch::channel(false);
    let svc_drain_close = drain_close_tx.clone();
    let io = TokioIo::new(stream);
    let svc = service_fn(move |req: Request<Incoming>| {
        handle_request(
            req,
            state.clone(),
            process.clone(),
            active_tx.clone(),
            svc_drain_close.clone(),
        )
    });
    let h2 = hyper::server::conn::http2::Builder::new(TokioExecutor::new());
    let conn = h2.serve_connection(io, svc);
    tokio::pin!(conn);
    let mut draining_after_timeout = false;
    loop {
        if !draining_after_timeout && *drain_close_rx.borrow_and_update() {
            draining_after_timeout = true;
            conn.as_mut().graceful_shutdown();
        }
        let active = *active_rx.borrow_and_update();
        if draining_after_timeout && active == 0 {
            let _ = tokio::time::timeout(Duration::from_millis(250), &mut conn).await;
            break;
        }
        let is_idle = active == 0;
        tokio::select! {
            biased;
            _ = &mut conn => break,
            _ = drivers::wait_cancelled(&mut shutdown_rx) => {
                conn.as_mut().graceful_shutdown();
                let _ = tokio::time::timeout(Duration::from_secs(1), &mut conn).await;
                break;
            }
            changed = drain_close_rx.changed(), if !draining_after_timeout => {
                if changed.is_ok() && *drain_close_rx.borrow_and_update() {
                    draining_after_timeout = true;
                    conn.as_mut().graceful_shutdown();
                }
            }
            _ = tokio::time::sleep(io_timeout), if is_idle && !draining_after_timeout => {
                conn.as_mut().graceful_shutdown();
                let _ = tokio::time::timeout(Duration::from_millis(250), &mut conn).await;
                break;
            }
            changed = active_rx.changed() => {
                if changed.is_err() {
                    break;
                }
            }
        }
    }
}

async fn handle_request(
    req: Request<Incoming>,
    state: Arc<CliState>,
    process: Gateway,
    active_tx: watch::Sender<usize>,
    drain_close_tx: watch::Sender<bool>,
) -> std::result::Result<Response<NdjsonBody>, std::convert::Infallible> {
    if state.is_stopping() {
        return Ok(simple_json_error(
            StatusCode::SERVICE_UNAVAILABLE,
            "gateway_stopping",
        ));
    }
    if req.uri().path() != protocol::ROUTE {
        return Ok(simple_json_error(StatusCode::NOT_FOUND, "route_not_found"));
    }
    if req.method() != Method::POST {
        return Ok(simple_json_error(
            StatusCode::METHOD_NOT_ALLOWED,
            "harness_method_unsupported",
        ));
    }

    let machine = match req.headers().get(protocol::MACHINE) {
        Some(v) => {
            let Ok(text) = v.to_str() else {
                return Ok(simple_json_error(
                    StatusCode::BAD_REQUEST,
                    "machine_identity_invalid",
                ));
            };
            if !valid_identity(text) {
                return Ok(simple_json_error(
                    StatusCode::BAD_REQUEST,
                    "machine_identity_invalid",
                ));
            }
            text.to_string()
        }
        None => "local-worker".to_string(),
    };

    let run_header = match req.headers().get(protocol::RUN) {
        Some(v) => {
            let Ok(text) = v.to_str() else {
                return Ok(simple_json_error(
                    StatusCode::BAD_REQUEST,
                    "run_identity_invalid",
                ));
            };
            if !valid_identity(text) {
                return Ok(simple_json_error(
                    StatusCode::BAD_REQUEST,
                    "run_identity_invalid",
                ));
            }
            Some(text.to_string())
        }
        None => None,
    };

    let (tx, rx) = frame_channel(STREAM_CHANNEL_CAPACITY);
    let incoming = req.into_body();
    let shutdown_rx = state.shutdown_tx.subscribe();
    {
        let mut guard = state.invocations.lock().unwrap_or_else(|e| e.into_inner());
        let Some(set) = guard.as_mut() else {
            return Ok(simple_json_error(
                StatusCode::SERVICE_UNAVAILABLE,
                "gateway_stopping",
            ));
        };
        while let Some(res) = set.try_join_next() {
            state.note_invocation_result(res);
        }
        let inv_state = state.clone();
        let stream_guard = Arc::new(Mutex::new(Some(ActiveStreamGuard::acquire(active_tx))));
        let task_stream_guard = Arc::clone(&stream_guard);
        set.spawn(async move {
            match run_invocation_stream(
                incoming,
                inv_state,
                Some(&process.inner.passthrough),
                machine,
                run_header,
                tx.clone(),
                shutdown_rx,
            )
            .await
            {
                Ok(()) => {
                    drop(tx);
                    drop(task_stream_guard);
                    false
                }
                Err((code, message)) => {
                    let persist_failed = matches!(
                        code.as_str(),
                        "receipt_persist_failed" | "cooldown_persist_failed"
                    );
                    let timed_out_io = code == "io_timeout";
                    let _ = tx.send(ServerFrame::Error { code, message }).await;
                    drop(tx);
                    if timed_out_io {
                        let _ = task_stream_guard
                            .lock()
                            .unwrap_or_else(|e| e.into_inner())
                            .take();
                        let _ = drain_close_tx.send_replace(true);
                    }
                    drop(task_stream_guard);
                    persist_failed
                }
            }
        });
        let body_stream: NdjsonBoxStream = Box::pin(GuardedBodyStream {
            inner: Box::pin(encode_server_frames(rx)),
            guard: stream_guard,
        });
        let mut response = Response::new(StreamBody::new(body_stream));
        *response.status_mut() = StatusCode::OK;
        response.headers_mut().insert(
            hyper::header::CONTENT_TYPE,
            hyper::header::HeaderValue::from_static("application/x-ndjson"),
        );
        Ok(response)
    }
}

struct GuardedBodyStream {
    inner: NdjsonBoxStream,
    guard: Arc<Mutex<Option<ActiveStreamGuard>>>,
}

impl futures_util::Stream for GuardedBodyStream {
    type Item = std::result::Result<Frame<Bytes>, std::io::Error>;

    fn poll_next(
        mut self: std::pin::Pin<&mut Self>,
        cx: &mut std::task::Context<'_>,
    ) -> std::task::Poll<Option<Self::Item>> {
        let poll = self.inner.as_mut().poll_next(cx);
        if matches!(poll, std::task::Poll::Ready(None)) {
            let _ = self.guard.lock().unwrap_or_else(|e| e.into_inner()).take();
        }
        poll
    }
}

impl Drop for GuardedBodyStream {
    fn drop(&mut self) {
        let _ = self.guard.lock().unwrap_or_else(|e| e.into_inner()).take();
    }
}

fn simple_json_error(status: StatusCode, reason: &str) -> Response<NdjsonBody> {
    let payload = serde_json::json!({ "error": { "code": reason } }).to_string();
    let s: NdjsonBoxStream = Box::pin(futures_util::stream::once(async move {
        Ok(Frame::data(Bytes::from(payload)))
    }));
    let mut response = Response::new(StreamBody::new(s));
    *response.status_mut() = status;
    response.headers_mut().insert(
        hyper::header::CONTENT_TYPE,
        hyper::header::HeaderValue::from_static("application/json"),
    );
    if let Ok(hdr) = hyper::header::HeaderValue::from_str(reason) {
        response.headers_mut().insert(protocol::ERROR, hdr);
    }
    response
}

pub(crate) enum OutboundFrame {
    Frame(ServerFrame),
    Encoded(Bytes),
}

#[derive(Clone)]
pub(crate) struct FrameSender {
    tx: mpsc::Sender<OutboundFrame>,
    trace: Option<Arc<Mutex<crate::trace_archive::CliTraceCollector>>>,
}

impl FrameSender {
    pub(crate) fn with_trace(
        &self,
        collector: Arc<Mutex<crate::trace_archive::CliTraceCollector>>,
    ) -> Self {
        Self {
            tx: self.tx.clone(),
            trace: Some(collector),
        }
    }

    pub(crate) fn has_trace(&self) -> bool {
        self.trace.is_some()
    }

    pub(crate) fn observe_raw_stdout_line(&self, line: &str, api_key: Option<&str>) {
        let Some(ref collector) = self.trace else {
            return;
        };
        let mut raw = Vec::with_capacity(line.len() + 1);
        raw.extend_from_slice(line.as_bytes());
        raw.push(b'\n');
        let clean = match api_key.filter(|k| !k.is_empty()) {
            Some(key) => {
                if let Ok(mut scrubber) =
                    symbiotic_ai_runtime::model::CredentialScrubber::new(&[key.to_owned()])
                {
                    let mut out = scrubber.feed(&raw);
                    out.extend(scrubber.finish());
                    out
                } else {
                    raw
                }
            }
            None => raw,
        };
        collector
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .observe_raw_stdout(&clean);
    }

    pub(crate) fn observe_raw_stderr(&self, bytes: &[u8]) {
        if let Some(ref collector) = self.trace {
            collector
                .lock()
                .unwrap_or_else(|e| e.into_inner())
                .observe_raw_stderr(bytes);
        }
    }

    pub(crate) fn observe_mcp_response(&self, id: &str, status: u16, body: &serde_json::Value) {
        if let Some(ref collector) = self.trace {
            collector
                .lock()
                .unwrap_or_else(|e| e.into_inner())
                .observe_mcp_response(id, status, body);
        }
    }

    pub(crate) async fn send(&self, frame: ServerFrame) -> Result<(), ()> {
        if let Some(ref collector) = self.trace {
            collector
                .lock()
                .unwrap_or_else(|e| e.into_inner())
                .observe_server_frame(&frame);
        }
        self.tx
            .send(OutboundFrame::Frame(frame))
            .await
            .map_err(|_| ())
    }

    pub(crate) async fn send_encoded(&self, bytes: Bytes) -> Result<(), ()> {
        if let Some(ref collector) = self.trace {
            collector
                .lock()
                .unwrap_or_else(|e| e.into_inner())
                .observe_encoded_frame(&bytes);
        }
        self.tx
            .send(OutboundFrame::Encoded(bytes))
            .await
            .map_err(|_| ())
    }

    pub(crate) async fn closed(&self) {
        self.tx.closed().await
    }

    pub(crate) fn is_closed(&self) -> bool {
        self.tx.is_closed()
    }
}

pub(crate) fn frame_channel(cap: usize) -> (FrameSender, mpsc::Receiver<OutboundFrame>) {
    let (tx, rx) = mpsc::channel(cap);
    (FrameSender { tx, trace: None }, rx)
}

fn encode_server_frames(
    mut rx: mpsc::Receiver<OutboundFrame>,
) -> impl futures_util::Stream<Item = std::result::Result<Frame<Bytes>, std::io::Error>> + Send + 'static
{
    poll_fn(move |cx| match rx.poll_recv(cx) {
        std::task::Poll::Ready(Some(OutboundFrame::Encoded(bytes))) => {
            std::task::Poll::Ready(Some(Ok(Frame::data(bytes))))
        }
        std::task::Poll::Ready(Some(OutboundFrame::Frame(frame))) => {
            let bytes = symbiotic_harness::encode_ndjson_line(&frame).unwrap_or_else(|e| {
                symbiotic_harness::encode_ndjson_line(&ServerFrame::Error {
                    code: "encode_failed".into(),
                    message: e.to_string(),
                })
                .unwrap_or_else(|_| {
                    Bytes::from_static(
                        b"{\"type\":\"error\",\"code\":\"encode_failed\",\"message\":\"frame_exceeds_limit\"}\n",
                    )
                })
            });
            std::task::Poll::Ready(Some(Ok(Frame::data(bytes))))
        }
        std::task::Poll::Ready(None) => std::task::Poll::Ready(None),
        std::task::Poll::Pending => std::task::Poll::Pending,
    })
}

async fn persist_quota_refusal(
    state: &CliState,
    record: RequestRecord,
    refusal_msg: String,
) -> (String, String) {
    let request_id = record.request_id.clone();
    let persisted = match serde_json::to_string(&record) {
        Ok(body) => state
            .records
            .outbox
            .insert_durable(request_id.clone(), body)
            .await
            .is_ok(),
        Err(_) => false,
    };
    if persisted {
        ("quota_exhausted".to_string(), refusal_msg)
    } else {
        (
            "receipt_persist_failed".to_string(),
            format!(
                "dispatch refused ({refusal_msg}), but durable outbox persistence of refusal request_id={request_id} failed"
            ),
        )
    }
}

/// Get a place, or wait for one in the order of arrival for at most `max_queue_wait_seconds`.
async fn acquire_in_turn(
    state: &CliState,
    invoke: &InvokeRequest,
    passthrough: Option<&crate::passthrough::Passthrough>,
    tx: &FrameSender,
    shutdown_rx: &mut watch::Receiver<bool>,
) -> Result<CliLease, AcquireError> {
    let try_now = || state.pool.acquire(invoke, &state.records, passthrough);
    let limit = Duration::from_secs(state.config.max_queue_wait_seconds);
    if limit.is_zero() {
        return try_now().await;
    }
    let line = state.pool.line(invoke)?;
    if let Ok(_first) = line.try_lock() {
        match try_now().await {
            Err((ACCOUNT_UNAVAILABLE, ..)) => {}
            decided => return decided,
        }
    }
    let started = tokio::time::Instant::now();
    let served = async {
        let _first = line.lock().await;
        loop {
            let released = state.pool.released.notified();
            tokio::pin!(released);
            released.as_mut().enable();
            match try_now().await {
                Err((ACCOUNT_UNAVAILABLE, ..)) => {
                    let _ = tokio::time::timeout(COOLDOWN_POLL, released).await;
                }
                decided => return decided,
            }
        }
    };
    let notices = async {
        loop {
            let waited_secs = started.elapsed().as_secs();
            if tx.send(ServerFrame::Waiting { waited_secs }).await.is_err() {
                return;
            }
            tokio::time::sleep(WAITING_NOTICE).await;
        }
    };
    let result = tokio::select! {
        decided = served => decided,
        () = drivers::wait_cancelled(shutdown_rx) => {
            Err(("gateway_stopping", "gateway is shutting down".into(), None))
        }
        () = tx.closed() => Err(("cancelled", "caller disconnected while waiting".into(), None)),
        () = notices => Err(("cancelled", "caller disconnected while waiting".into(), None)),
        () = tokio::time::sleep(limit) => Err((
            "queue_wait_timed_out",
            format!("no account of family {} became free in {} s", invoke.family, limit.as_secs()),
            None,
        )),
    };
    tracing::info!(
        code = "cli_call_waited",
        family = %invoke.family,
        waited_ms = u64::try_from(started.elapsed().as_millis()).unwrap_or(u64::MAX),
        outcome = result.as_ref().map_or_else(|error| error.0, |_| "served"),
        "a call waited for a free account"
    );
    result
}

async fn run_invocation_stream(
    incoming: Incoming,
    state: Arc<CliState>,
    passthrough: Option<&crate::passthrough::Passthrough>,
    machine: String,
    run_header: Option<String>,
    tx: FrameSender,
    mut shutdown_rx: watch::Receiver<bool>,
) -> Result<(), (String, String)> {
    if *shutdown_rx.borrow() || state.is_stopping() {
        return Err((
            "gateway_stopping".to_string(),
            "gateway is shutting down".to_string(),
        ));
    }
    let mut reader = NdjsonReader::new(incoming, MAX_NDJSON_FRAME_BYTES);
    let first_line = tokio::select! {
        biased;
        _ = drivers::wait_cancelled(&mut shutdown_rx) => {
            return Err((
                "gateway_stopping".to_string(),
                "gateway is shutting down".to_string(),
            ));
        }
        line_res = tokio::time::timeout(state.io_timeout, reader.next_line()) => {
            match line_res {
                Ok(inner) => inner
                    .map_err(|e| ("protocol_error".to_string(), e.to_string()))?
                    .ok_or_else(|| {
                        (
                            "protocol_error".to_string(),
                            "empty_invocation_stream".to_string(),
                        )
                    })?,
                Err(_) => {
                    return Err((
                        "io_timeout".to_string(),
                        "timed out waiting for initial invoke frame".to_string(),
                    ));
                }
            }
        }
    };
    if *shutdown_rx.borrow() || state.is_stopping() {
        return Err((
            "gateway_stopping".to_string(),
            "gateway is shutting down".to_string(),
        ));
    }
    let first: ClientFrame = serde_json::from_str(&first_line)
        .map_err(|e| ("protocol_error".to_string(), e.to_string()))?;
    let ClientFrame::Invoke(invoke) = first else {
        return Err((
            "protocol_error".to_string(),
            "first_frame_must_be_invoke".to_string(),
        ));
    };
    invoke
        .validate()
        .map_err(|e| ("invalid_input".to_string(), e.to_string()))?;

    let request_id = format!("cli-{}", QueueItemId::new().0);
    let run_id = run_header.clone().unwrap_or_else(|| request_id.clone());
    let job_id = run_header.clone().unwrap_or_else(|| machine.clone());

    let (mut trace_guard, trace_collector) = match state.trace_archive {
        Some(ref archive) => {
            let (guard, collector) = crate::trace_archive::CliTraceGuard::start(
                Arc::clone(archive),
                request_id.clone(),
                job_id.clone(),
                format!("cli:{}", invoke.family),
                String::new(),
                invoke
                    .model
                    .clone()
                    .unwrap_or_else(|| invoke.family.clone()),
                None,
                &invoke,
                (state.records.clock)().timestamp_millis(),
            );
            (Some(guard), Some(collector))
        }
        None => (None, None),
    };
    let tx = match trace_collector {
        Some(ref collector) => tx.with_trace(Arc::clone(collector)),
        None => tx,
    };

    let outcome = run_validated_invocation(
        reader,
        invoke,
        request_id,
        run_id,
        job_id,
        Arc::clone(&state),
        passthrough,
        tx,
        shutdown_rx,
        &mut trace_guard,
    )
    .await;
    if let Err((ref code, ref msg)) = outcome
        && let Some(guard) = trace_guard.take()
    {
        let status = match code.as_str() {
            "quota_exhausted" => 402,
            "protocol_error" | "invalid_input" => 400,
            "untested_binary" => 403,
            "cancelled" => 499,
            "account_unavailable" | "gateway_stopping" => 503,
            "invocation_timed_out" => 504,
            "driver_failed" => 502,
            _ => 500,
        };
        guard.finish(
            status,
            code.clone(),
            crate::trace_archive::CliTerminalDetail {
                error_message: Some(msg.clone()),
                ..Default::default()
            },
            (state.records.clock)().timestamp_millis(),
        );
    }
    outcome
}

#[allow(clippy::too_many_arguments)]
async fn run_validated_invocation(
    mut reader: NdjsonReader,
    invoke: InvokeRequest,
    request_id: String,
    run_id: String,
    job_id: String,
    state: Arc<CliState>,
    passthrough: Option<&crate::passthrough::Passthrough>,
    tx: FrameSender,
    mut shutdown_rx: watch::Receiver<bool>,
    trace_guard: &mut Option<crate::trace_archive::CliTraceGuard>,
) -> Result<(), (String, String)> {
    let lease = match acquire_in_turn(&state, &invoke, passthrough, &tx, &mut shutdown_rx).await {
        Ok(lease) => lease,
        Err((code, msg, scope)) => {
            if code == "quota_exhausted" {
                let (account, default_model) = match scope {
                    Some(s) => (s.account, s.default_model),
                    None => (format!("default/{}", invoke.family), None),
                };
                let record = RequestRecord {
                    request_id,
                    job_id,
                    account,
                    route: format!("cli:{}", invoke.family),
                    model: invoke
                        .model
                        .clone()
                        .or(default_model)
                        .unwrap_or_else(|| invoke.family.clone()),
                    status: 402,
                    time: (state.records.clock)(),
                    refused: Some("quota_exhausted"),
                    usage: None,
                    meter: Meter::default(),
                };
                return Err(persist_quota_refusal(&state, record, msg).await);
            }
            return Err((code.to_string(), msg));
        }
    };

    if *shutdown_rx.borrow() || state.is_stopping() {
        drop(lease);
        return Err((
            "gateway_stopping".to_string(),
            "gateway is shutting down".to_string(),
        ));
    }
    if tx.is_closed() {
        drop(lease);
        return Err((
            "cancelled".to_string(),
            "caller disconnected before dispatch".to_string(),
        ));
    }

    let runtime_temp = tempfile::Builder::new()
        .prefix("run-")
        .tempdir_in(&state.config.runtime_root)
        .map_err(|e| ("io_error".to_string(), e.to_string()))?;
    fs::set_permissions(runtime_temp.path(), fs::Permissions::from_mode(0o700))
        .map_err(|e| ("io_error".to_string(), e.to_string()))?;

    let api_key = state.api_keys.get(&lease.account.id).cloned();

    let model_name_initial = invoke
        .model
        .clone()
        .or_else(|| lease.account.default_model.clone())
        .unwrap_or_else(|| invoke.family.clone());
    if let Some(guard) = trace_guard.as_mut() {
        guard.set_selected(
            lease.account.record_account(),
            model_name_initial,
            lease.account.driver,
        );
        if let Some(key) = api_key.as_deref() {
            guard.add_secret(key);
        }
    }

    let worker_tools = match invoke.mode {
        Mode::McpBridge => true,
        Mode::Native => !invoke.mcp_tools.is_empty(),
        Mode::Stateless => false,
    };
    let (relay, relay_handle): (Option<McpRelay>, Option<McpRelayHandle>) = if worker_tools {
        let max_answer_bytes = lease
            .account
            .driver
            .is_agy()
            .then_some(drivers::agy_acp::MAX_ANSWER_BYTES);
        let (r, h) = McpRelay::start(tx.clone(), max_answer_bytes)
            .await
            .map_err(|e| ("mcp_relay_failed".to_string(), e.to_string()))?;
        (Some(r), Some(h))
    } else {
        (None, None)
    };
    let mcp_endpoint: Option<McpEndpoint> = relay.as_ref().map(|r| r.endpoint().clone());
    if let (Some(guard), Some(ep)) = (trace_guard.as_mut(), mcp_endpoint.as_ref()) {
        guard.add_secret(&ep.bearer_token);
    }

    let raw_egress_proxy = lease
        .account
        .egress_proxy
        .clone()
        .or_else(|| state.config.egress_proxy.clone());
    let (egress_proxy, _egress_bridge) = match raw_egress_proxy {
        Some(ref raw) => match egress_bridge::parse_unix_proxy_url(raw) {
            Ok(Some(unix_path)) => {
                let route_label = egress_bridge::format_cli_route_label(&invoke.family)
                    .map_err(|e| ("egress_bridge_failed".to_string(), e))?;
                let bridge = egress_bridge::EgressBridge::start(unix_path, route_label)
                    .map_err(|e| ("egress_bridge_failed".to_string(), e))?;
                let url = bridge.proxy_url().to_string();
                (Some(url), Some(bridge))
            }
            Ok(None) => (Some(raw.clone()), None),
            Err(e) => return Err(("egress_bridge_failed".to_string(), e)),
        },
        None => (None, None),
    };

    if lease.account.driver.is_agy() {
        let (tested, binary, sha256) = (
            state.tested_binaries.clone(),
            lease.account.binary.clone().unwrap_or_default(),
            lease.account.tested_binary_sha256.clone(),
        );
        tokio::task::spawn_blocking(move || tested.check(&binary, sha256.as_deref()))
            .await
            .map_err(|e| e.to_string())
            .and_then(|checked| checked)
            .map_err(|message| (tested_binary::UNTESTED.to_string(), message))?;
    }

    let ctx = DriverContext {
        binary: lease.account.binary.clone().unwrap_or_default(),
        runtime_dir: runtime_temp.path().to_path_buf(),
        home_dir: lease.account.home_dir.clone(),
        api_key,
        env: lease.account.env.clone(),
        egress_proxy,
        mcp_endpoint,
        default_model: lease.account.default_model.clone(),
        claude_json_schema: lease.claude_json_schema.clone(),
    };

    let (cancel_tx, cancel_rx) = watch::channel(false);
    let protocol_err: Arc<Mutex<Option<String>>> = Arc::new(Mutex::new(None));
    let cancel_reader_tx = cancel_tx.clone();
    let reader_protocol_err = Arc::clone(&protocol_err);
    let reader_task = tokio::spawn(async move {
        loop {
            let line = match reader.next_line().await {
                Ok(Some(line)) => line,
                Ok(None) => break,
                Err(err) => {
                    *reader_protocol_err
                        .lock()
                        .unwrap_or_else(|e| e.into_inner()) =
                        Some(format!("malformed client frame: {err}"));
                    let _ = cancel_reader_tx.send(true);
                    return;
                }
            };
            let frame = match serde_json::from_str::<ClientFrame>(&line) {
                Ok(frame) => frame,
                Err(err) => {
                    *reader_protocol_err
                        .lock()
                        .unwrap_or_else(|e| e.into_inner()) =
                        Some(format!("malformed client frame: {err}"));
                    let _ = cancel_reader_tx.send(true);
                    return;
                }
            };
            match frame {
                ClientFrame::McpResponse { id, status, body } => {
                    if let Some(ref handle) = relay_handle {
                        handle.deliver_response(&id, status, body);
                    }
                }
                ClientFrame::Cancel {} => {
                    let _ = cancel_reader_tx.send(true);
                    return;
                }
                ClientFrame::Invoke(_) => {}
            }
        }
        // The caller's stream has ended, so no answer of a worker tool can arrive any more. Abort
        // cleanly rather than holding the account slot waiting until timeout.
        if worker_tools {
            let _ = cancel_reader_tx.send(true);
        }
    });

    let watch_tx = cancel_tx.clone();
    let tx_closed_probe = tx.clone();
    let cancel_monitor = tokio::spawn(async move {
        tokio::select! {
            _ = tx_closed_probe.closed() => {
                let _ = watch_tx.send(true);
            }
            _ = drivers::wait_cancelled(&mut shutdown_rx) => {
                let _ = watch_tx.send(true);
            }
        }
    });

    let pre_launch_cancel_err = |proto_opt: Option<String>| -> (String, String) {
        if state.is_stopping() {
            (
                "gateway_stopping".to_string(),
                "gateway is shutting down".to_string(),
            )
        } else if let Some(msg) = proto_opt {
            ("protocol_error".to_string(), msg)
        } else {
            (
                "cancelled".to_string(),
                "caller disconnected before dispatch".to_string(),
            )
        }
    };

    if *cancel_tx.borrow() || tx.is_closed() || state.is_stopping() {
        reader_task.abort();
        cancel_monitor.abort();
        drop(relay);
        drop(lease);
        let proto_opt = protocol_err
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .take();
        return Err(pre_launch_cancel_err(proto_opt));
    }

    let admission = if requires_quota_gate(&lease.account) {
        state
            .records
            .admission(&lease.account.record_account())
            .ok()
            .flatten()
    } else {
        None
    };
    if requires_quota_gate(&lease.account) && admission.is_none() {
        let account = lease.account.record_account();
        let model = invoke
            .model
            .clone()
            .or_else(|| lease.account.default_model.clone())
            .unwrap_or_else(|| invoke.family.clone());
        reader_task.abort();
        cancel_monitor.abort();
        drop(relay);
        drop(lease);
        let record = RequestRecord {
            request_id,
            job_id,
            account,
            route: format!("cli:{}", invoke.family),
            model,
            status: 402,
            time: (state.records.clock)(),
            refused: Some("quota_exhausted"),
            usage: None,
            meter: Meter::default(),
        };
        return Err(persist_quota_refusal(
            &state,
            record,
            format!("quota exhausted for family {}", invoke.family),
        )
        .await);
    }

    if let Ok(_gate) = lease.admission.send_gate().await {
        if lease.admission.is_cooldown_write_failed() {
            let account_id = lease.account.id.clone();
            reader_task.abort();
            cancel_monitor.abort();
            drop(_gate);
            drop(relay);
            drop(lease);
            return Err((
                "cooldown_persist_failed".to_string(),
                format!(
                    "dispatch refused: durable cooldown persistence previously failed for account {account_id}; admission halted for this account until gateway storage recovery"
                ),
            ));
        }
        let check_now = (state.records.clock)();
        let on_cooldown = lease.cooldown_guard.is_active(check_now)
            || match lease.admission.cooldown_until().await {
                Ok(Some(until)) => until > check_now,
                Ok(None) => false,
                Err(_) => true,
            };
        if on_cooldown {
            let account_id = lease.account.id.clone();
            reader_task.abort();
            cancel_monitor.abort();
            drop(_gate);
            drop(relay);
            drop(lease);
            return Err((
                "account_unavailable".to_string(),
                format!("account {account_id} entered cooldown before dispatch"),
            ));
        }
    } else {
        reader_task.abort();
        cancel_monitor.abort();
        drop(relay);
        drop(lease);
        return Err((
            "account_unavailable".to_string(),
            "failed to acquire account send gate before dispatch".to_string(),
        ));
    }

    let started_send_failed = tx
        .send(ServerFrame::Started {
            run_id: run_id.clone(),
            family: invoke.family.clone(),
            account_id: lease.account.id.clone(),
            driver: lease.account.driver.as_str().to_string(),
        })
        .await
        .is_err();
    if *cancel_tx.borrow() || started_send_failed || state.is_stopping() {
        reader_task.abort();
        cancel_monitor.abort();
        drop(relay);
        drop(lease);
        let proto_opt = protocol_err
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .take();
        return Err(pre_launch_cancel_err(proto_opt));
    }

    struct DriverFailure {
        code: &'static str,
        status: u16,
        message: String,
    }

    let latest_usage: LatestUsage = Arc::new(Mutex::new(None));
    let driver_fut = drivers::run_driver(
        lease.account.driver,
        &ctx,
        &invoke,
        tx.clone(),
        cancel_rx,
        latest_usage.clone(),
    );
    let classify_driver_err = |msg: String| -> DriverFailure {
        let cancelled = msg == "cancelled";
        DriverFailure {
            code: "driver_failed",
            status: if cancelled { 499 } else { 502 },
            message: if cancelled && state.is_stopping() {
                "cancelled_during_gateway_shutdown".to_string()
            } else {
                msg
            },
        }
    };
    let result: Result<drivers::DriverOutcome, DriverFailure> =
        if let Some(secs) = invoke.timeout_secs {
            match tokio::time::timeout(Duration::from_secs(secs), driver_fut).await {
                Ok(Ok(outcome)) => Ok(outcome),
                Ok(Err(msg)) => Err(classify_driver_err(msg)),
                Err(_) => {
                    let _ = cancel_tx.send(true);
                    Err(DriverFailure {
                        code: "invocation_timed_out",
                        status: 504,
                        message: "invocation_timed_out".to_string(),
                    })
                }
            }
        } else {
            driver_fut.await.map_err(classify_driver_err)
        };

    reader_task.abort();
    cancel_monitor.abort();
    drop(relay);
    drop(_egress_bridge);
    let post_dispatch_protocol_err = protocol_err
        .lock()
        .unwrap_or_else(|e| e.into_inner())
        .take();

    let model_name = invoke
        .model
        .clone()
        .or_else(|| lease.account.default_model.clone())
        .unwrap_or_else(|| invoke.family.clone());
    let record_account = lease.account.record_account();
    let account_id = lease.account.id.clone();
    let now = (state.records.clock)();

    match result {
        Ok(outcome) => {
            let succeeded = matches!(outcome.status.as_str(), "success" | "end_turn")
                && post_dispatch_protocol_err.is_none();
            let status_code = if post_dispatch_protocol_err.is_some() {
                400
            } else if succeeded {
                200
            } else if outcome.status == "cancelled" {
                499
            } else {
                502
            };
            let record = RequestRecord {
                request_id: request_id.clone(),
                job_id,
                account: record_account,
                route: format!("cli:{}", invoke.family),
                model: model_name,
                status: status_code,
                time: now,
                refused: None,
                usage: Usage::from_cli(&outcome.cli_usage),
                meter: Meter {
                    admission: admission.clone(),
                    ..Default::default()
                },
            };
            let persisted = match serde_json::to_string(&record) {
                Ok(body) => state
                    .records
                    .outbox
                    .insert_durable(request_id.clone(), body)
                    .await
                    .is_ok(),
                Err(_) => false,
            };
            if !persisted {
                let cooldown_detail = match lease.finish(false, None, now).await {
                    Ok(()) => String::new(),
                    Err(err) => {
                        format!(
                            "; durable cooldown persistence also failed for account {account_id} ({err})"
                        )
                    }
                };
                let err_msg = format!(
                    "provider completed request_id={request_id} but durable outbox persistence failed{cooldown_detail}; outcome uncertain — inspect workspace and provider logs before retrying"
                );
                if let Some(guard) = trace_guard.take() {
                    guard.finish(
                        500,
                        "receipt_persist_failed".into(),
                        crate::trace_archive::CliTerminalDetail {
                            final_response: Some(&outcome.response),
                            structured_output: outcome.structured_output.as_ref(),
                            usage: Some(&outcome.usage),
                            native_exit: outcome.native_exit,
                            error_message: Some(err_msg.clone()),
                        },
                        now.timestamp_millis(),
                    );
                }
                return Err(("receipt_persist_failed".to_string(), err_msg));
            }
            if let Err(err) = lease.finish(succeeded, None, now).await {
                let err_msg = format!(
                    "provider finished with status={} (request_id={request_id}), but durable cooldown persistence failed for account {account_id} ({err}); admission halted for account {account_id} until gateway recovery",
                    outcome.status
                );
                if let Some(guard) = trace_guard.take() {
                    guard.finish(
                        500,
                        "cooldown_persist_failed".into(),
                        crate::trace_archive::CliTerminalDetail {
                            final_response: Some(&outcome.response),
                            structured_output: outcome.structured_output.as_ref(),
                            usage: Some(&outcome.usage),
                            native_exit: outcome.native_exit,
                            error_message: Some(err_msg.clone()),
                        },
                        now.timestamp_millis(),
                    );
                }
                return Err(("cooldown_persist_failed".to_string(), err_msg));
            }
            if let Some(proto_msg) = post_dispatch_protocol_err {
                if let Some(guard) = trace_guard.take() {
                    guard.finish(
                        400,
                        "protocol_error".into(),
                        crate::trace_archive::CliTerminalDetail {
                            final_response: Some(&outcome.response),
                            structured_output: outcome.structured_output.as_ref(),
                            usage: Some(&outcome.usage),
                            native_exit: outcome.native_exit,
                            error_message: Some(proto_msg.clone()),
                        },
                        now.timestamp_millis(),
                    );
                }
                return Err(("protocol_error".to_string(), proto_msg));
            }
            let final_status = outcome.status.clone();
            let final_response = outcome.response.clone();
            let final_structured = outcome.structured_output.clone();
            let final_usage = outcome.usage.clone();
            let final_native_exit = outcome.native_exit;
            if let Some(exit) = outcome.native_exit {
                let _ = tx
                    .send(ServerFrame::Exit {
                        code: exit.code,
                        signal: exit.signal,
                    })
                    .await;
            } else {
                let _ = tx
                    .send(ServerFrame::Completed {
                        status: outcome.status,
                        response: outcome.response,
                        structured_output: outcome.structured_output,
                        usage: outcome.usage,
                    })
                    .await;
            }
            if let Some(guard) = trace_guard.take() {
                guard.finish(
                    status_code,
                    final_status,
                    crate::trace_archive::CliTerminalDetail {
                        final_response: Some(&final_response),
                        structured_output: final_structured.as_ref(),
                        usage: Some(&final_usage),
                        native_exit: final_native_exit,
                        error_message: None,
                    },
                    now.timestamp_millis(),
                );
            }
            Ok(())
        }
        Err(mut failure) => {
            if let Some(proto_msg) = post_dispatch_protocol_err
                && failure.code != "invocation_timed_out"
            {
                failure.code = "protocol_error";
                failure.status = 400;
                failure.message = proto_msg;
            }
            let captured = latest_usage
                .lock()
                .unwrap_or_else(|e| e.into_inner())
                .take();
            let partial_usage = captured.and_then(|cu| Usage::from_cli(&cu));
            if let Some(guard) = trace_guard.take() {
                guard.finish(
                    failure.status,
                    failure.code.to_string(),
                    crate::trace_archive::CliTerminalDetail {
                        error_message: Some(failure.message.clone()),
                        ..Default::default()
                    },
                    now.timestamp_millis(),
                );
            }
            let record = RequestRecord {
                request_id: request_id.clone(),
                job_id,
                account: record_account,
                route: format!("cli:{}", invoke.family),
                model: model_name,
                status: failure.status,
                time: now,
                refused: None,
                usage: partial_usage,
                meter: Meter {
                    admission,
                    ..Default::default()
                },
            };
            let persisted = match serde_json::to_string(&record) {
                Ok(body) => state
                    .records
                    .outbox
                    .insert_durable(request_id.clone(), body)
                    .await
                    .is_ok(),
                Err(_) => false,
            };
            let cooldown_err = lease.finish(false, None, now).await.err();
            match (persisted, cooldown_err) {
                (true, None) => Err((failure.code.to_string(), failure.message)),
                (true, Some(err)) => Err((
                    "cooldown_persist_failed".to_string(),
                    format!(
                        "{}; durable cooldown persistence failed for account {account_id} (request_id={request_id}, {err}); admission halted for account {account_id} until gateway recovery",
                        failure.message
                    ),
                )),
                (false, None) => Err((
                    "receipt_persist_failed".to_string(),
                    format!(
                        "{}; durable outbox persistence failed for request_id={request_id}; outcome uncertain — inspect workspace and provider logs before retrying",
                        failure.message
                    ),
                )),
                (false, Some(err)) => Err((
                    "receipt_persist_failed".to_string(),
                    format!(
                        "{}; durable outbox persistence failed for request_id={request_id} and durable cooldown persistence failed for account {account_id} ({err}); outcome uncertain — inspect workspace and provider logs before retrying",
                        failure.message
                    ),
                )),
            }
        }
    }
}

/// Query native `agy usage --json` quota buckets.
pub async fn query_agy_quota(binary: Option<&Path>) -> Result<serde_json::Value, GatewayError> {
    let bin = binary.unwrap_or_else(|| Path::new("agy"));
    let mut cmd = tokio::process::Command::new(bin);
    drivers::apply_minimal_env(&mut cmd, true);
    let out = cmd
        .arg("usage")
        .arg("--json")
        .output()
        .await
        .map_err(|_| GatewayError::Transport)?;
    if !out.status.success() {
        return Err(GatewayError::Transport);
    }
    serde_json::from_slice(&out.stdout).map_err(|_| GatewayError::InvalidProviderJson)
}

#[cfg(test)]
pub(crate) mod make_program;
#[cfg(test)]
mod tests;
