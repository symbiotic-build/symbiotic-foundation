//! Native CLI session server and reverse MCP bridge for `symbiotic-gateway`.
//!
//! Accepts duplex HTTP/2 (`h2c`) `/agent/streams/harness` requests from `symbiotic-harness`
//! (direct or tunneled through Spaceport control), delegates account concurrency and durable
//! cooldowns to `symbiotic-ai-runtime` (`AccountAdmission`), runs unmodified native CLIs
//! (`agy acp`, `agy -p`, `claude -p`, `codex exec`), tunnels workspace tool calls via `McpRelay`,
//! and records token/usage telemetry into `symbiotic-gateway`'s durable `outbox.sqlite` (`RequestRecord`).

pub mod drivers;
pub mod mcp_relay;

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
        atomic::{AtomicUsize, Ordering},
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
    /// Maximum concurrent Unix socket connections accepted by the CLI server.
    #[serde(default = "default_max_connections")]
    pub max_connections: usize,
    /// Root directory for ephemeral `0700` per-run CLI working directories and temp files.
    pub runtime_root: PathBuf,
    /// Optional outbound HTTP(S) proxy inherited by CLI accounts unless overridden.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub egress_proxy: Option<String>,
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
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub home_dir: Option<PathBuf>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub api_key_file: Option<PathBuf>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub default_model: Option<String>,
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

pub(crate) fn validate(config: &GatewayConfig, cli: &CliConfig) -> Result<(), GatewayError> {
    if !cli.socket_path.is_absolute()
        || !cli.runtime_root.is_absolute()
        || cli.max_connections == 0
        || cli.max_connections > Semaphore::MAX_PERMITS
        || cli.socket_path == config.core_socket_path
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

    let mut seen_ids = HashSet::new();
    let mut seen_scopes = HashSet::new();
    for acc in &cli.accounts {
        if !valid_identity(&acc.tenant)
            || !valid_identity(&acc.id)
            || !seen_ids.insert(acc.id.as_str())
            || !seen_scopes.insert(acc.record_account())
            || !valid_family(&acc.family)
            || acc.max_in_flight == 0
            || acc.max_in_flight > Semaphore::MAX_PERMITS
        {
            return Err(GatewayError::InvalidRequest);
        }
        if acc.api_key_file.is_some()
            && matches!(acc.driver, DriverKind::AgyAcp | DriverKind::AgyPrint)
        {
            return Err(GatewayError::InvalidRequest);
        }
        if let Some(ref key_file) = acc.api_key_file
            && !key_file.is_absolute()
        {
            return Err(GatewayError::InvalidRequest);
        }
    }
    Ok(())
}

struct AccountSlot {
    config: CliAccountConfig,
    admission: AccountAdmission,
}

/// Runtime-backed CLI account pool delegating concurrency slots and durable cooldowns to
/// `symbiotic-ai-runtime`'s shared `AccountAdmission` and respecting `Records` quota gates.
#[derive(Clone)]
pub(crate) struct CliPool {
    slots: Arc<Vec<AccountSlot>>,
    cursor: Arc<AtomicUsize>,
}

/// Active lease holding a runtime semaphore permit for a selected CLI account.
pub(crate) struct CliLease {
    pub account: CliAccountConfig,
    admission: AccountAdmission,
    permit: Option<OwnedSemaphorePermit>,
}

impl CliLease {
    /// Release the slot and update durable cooldown monotonically on failure.
    /// Sibling in-flight successes never erase a later failure cooldown already recorded.
    pub async fn finish(
        mut self,
        success: bool,
        cooldown_override: Option<Duration>,
        now: chrono::DateTime<chrono::Utc>,
    ) {
        self.permit.take();
        if !success {
            let dur = cooldown_override
                .unwrap_or_else(|| Duration::from_secs(self.account.cooldown_secs));
            if !dur.is_zero()
                && let Ok(delta) = chrono::Duration::from_std(dur)
            {
                let target = now + delta;
                let existing = self.admission.cooldown_until().await.ok().flatten();
                let deadline = match existing {
                    Some(prev) if prev > target => prev,
                    _ => target,
                };
                let _ = self.admission.note_cooldown(deadline).await;
            }
        }
    }
}

impl CliPool {
    /// Register every CLI account with the gateway's shared `Runtime`.
    pub fn open(accounts: &[CliAccountConfig], runtime: &Runtime) -> Result<Self, GatewayError> {
        let mut slots = Vec::with_capacity(accounts.len());
        for acc in accounts {
            let identity = BindingIdentity::new(
                &acc.tenant,
                format!("cli:{}", acc.family),
                "cli-v1",
                &acc.id,
            );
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
            });
        }
        Ok(Self {
            slots: Arc::new(slots),
            cursor: Arc::new(AtomicUsize::new(0)),
        })
    }

    /// Select an eligible account slot, checking mode, schema, argv bounds, quota gate, and cooldown.
    pub async fn acquire(
        &self,
        req: &InvokeRequest,
        records: &Records,
    ) -> Result<CliLease, (&'static str, String, Option<String>)> {
        let len = self.slots.len();
        if len == 0 {
            return Err((
                "account_unavailable",
                format!("no accounts configured for family {}", req.family),
                None,
            ));
        }

        let start = self.cursor.load(Ordering::Relaxed) % len;
        let now = (records.clock)();
        let mut saw_family = false;
        let mut saw_mode_compat = false;
        let mut saw_schema_compat = false;
        let mut saw_argv_ok = false;
        let mut saw_quota_open = false;
        let mut exhausted_account: Option<String> = None;
        let mut candidates: Vec<(u8, usize, usize)> = Vec::new();

        for offset in 0..len {
            let idx = (start + offset) % len;
            let slot = &self.slots[idx];
            let acc = &slot.config;
            if !acc.enabled || acc.family != req.family {
                continue;
            }
            saw_family = true;
            if req.mode == Mode::McpBridge && !driver_supports_mcp(acc.driver) {
                continue;
            }
            saw_mode_compat = true;
            if req.json_schema.is_some() && !driver_supports_json_schema(acc.driver) {
                continue;
            }
            saw_schema_compat = true;
            if !driver_argv_within_bounds(acc.driver, req) {
                continue;
            }
            saw_argv_ok = true;

            if requires_quota_gate(acc) {
                let scope = acc.record_account();
                let closed = records.closed(&scope, None).await.unwrap_or(true);
                if closed {
                    if exhausted_account.is_none() {
                        exhausted_account = Some(scope);
                    }
                    continue;
                }
            }
            saw_quota_open = true;

            if let Ok(Some(until)) = slot.admission.cooldown_until().await
                && until > now
            {
                continue;
            }
            let available = slot.admission.available().unwrap_or(0);
            if available == 0 {
                continue;
            }
            let max = slot.admission.max_in_flight();
            let in_flight = max.saturating_sub(available);
            let tier = match (req.mode, acc.driver) {
                (Mode::Stateless, DriverKind::AgyAcp) => 1,
                _ => 0,
            };
            candidates.push((tier, in_flight, idx));
        }

        candidates.sort_by_key(|c| (c.0, c.1));

        for (_, _, idx) in candidates {
            let slot = &self.slots[idx];
            if let Ok(Some(permit)) = slot.admission.try_acquire() {
                self.cursor.store((idx + 1) % len, Ordering::Relaxed);
                return Ok(CliLease {
                    account: slot.config.clone(),
                    admission: slot.admission.clone(),
                    permit: Some(permit),
                });
            }
        }

        if !saw_family {
            return Err((
                "account_unavailable",
                format!("no enabled account for family {}", req.family),
                None,
            ));
        }
        if !saw_mode_compat {
            return Err((
                "unsupported_mode",
                format!(
                    "no enabled account for family {} supports requested mode",
                    req.family
                ),
                None,
            ));
        }
        if !saw_schema_compat {
            return Err((
                "unsupported_json_schema",
                format!(
                    "no enabled account for family {} enforces json_schema",
                    req.family
                ),
                None,
            ));
        }
        if !saw_argv_ok {
            return Err((
                "invalid_input",
                format!(
                    "request exceeds command-line argument limit for family {}",
                    req.family
                ),
                None,
            ));
        }
        if !saw_quota_open {
            return Err((
                "quota_exhausted",
                format!("quota exhausted for family {}", req.family),
                exhausted_account,
            ));
        }
        Err((
            "account_unavailable",
            format!("all accounts busy or on cooldown for family {}", req.family),
            None,
        ))
    }
}

fn driver_supports_mcp(driver: DriverKind) -> bool {
    matches!(
        driver,
        DriverKind::AgyAcp | DriverKind::Claude | DriverKind::Codex
    )
}

fn driver_supports_json_schema(driver: DriverKind) -> bool {
    matches!(
        driver,
        DriverKind::AgyPrint | DriverKind::Claude | DriverKind::Codex
    )
}

fn driver_argv_within_bounds(driver: DriverKind, req: &InvokeRequest) -> bool {
    match driver {
        DriverKind::AgyPrint => drivers::agy_print::prompt_bytes_for(req) <= MAX_ARGV_ELEMENT_BYTES,
        DriverKind::Claude => req
            .json_schema
            .as_ref()
            .is_none_or(|s| s.to_string().len() <= MAX_ARGV_ELEMENT_BYTES),
        DriverKind::AgyAcp | DriverKind::Codex => true,
    }
}

fn requires_quota_gate(acc: &CliAccountConfig) -> bool {
    acc.family == "codex" || acc.driver == DriverKind::Codex
}

pub(crate) struct CliState {
    config: CliConfig,
    pool: CliPool,
    api_keys: Arc<HashMap<String, Zeroizing<String>>>,
    records: Arc<Records>,
    shutdown_tx: watch::Sender<bool>,
    active_invocations: Arc<AtomicUsize>,
    active_drained: Arc<Notify>,
}

impl CliState {
    pub(crate) fn open(
        gateway_cfg: &GatewayConfig,
        cli: &CliConfig,
        runtime: &Runtime,
        records: Arc<Records>,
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
            shutdown_tx,
            active_invocations: Arc::new(AtomicUsize::new(0)),
            active_drained: Arc::new(Notify::new()),
        }))
    }
}

struct InvocationGuard {
    state: Arc<CliState>,
}

impl InvocationGuard {
    fn enter(state: Arc<CliState>) -> Self {
        state.active_invocations.fetch_add(1, Ordering::AcqRel);
        Self { state }
    }
}

impl Drop for InvocationGuard {
    fn drop(&mut self) {
        if self.state.active_invocations.fetch_sub(1, Ordering::AcqRel) == 1 {
            self.state.active_drained.notify_waiters();
        }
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
                let _ = state.shutdown_tx.send(true);
                let _ = tokio::time::timeout(
                    SHUTDOWN_DRAIN_GRACE,
                    wait_invocations_drained(&state),
                )
                .await;
                connections.abort_all();
                while connections.join_next().await.is_some() {}
                state.records.outbox.flush().await?;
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
                let conn_state = state.clone();
                connections.spawn(serve_connection(stream, conn_state, permit));
            }
        }
    }
}

async fn wait_invocations_drained(state: &CliState) {
    loop {
        if state.active_invocations.load(Ordering::Acquire) == 0 {
            return;
        }
        state.active_drained.notified().await;
    }
}

async fn serve_connection(stream: UnixStream, state: Arc<CliState>, _permit: OwnedSemaphorePermit) {
    let io = TokioIo::new(stream);
    let svc = service_fn(move |req: Request<Incoming>| handle_request(req, state.clone()));
    let _ = hyper::server::conn::http2::Builder::new(TokioExecutor::new())
        .serve_connection(io, svc)
        .await;
}

async fn handle_request(
    req: Request<Incoming>,
    state: Arc<CliState>,
) -> std::result::Result<Response<NdjsonBody>, std::convert::Infallible> {
    if req.uri().path() != protocol::ROUTE {
        return Ok(simple_json_error(StatusCode::NOT_FOUND, "route_not_found"));
    }
    if req.method() != Method::POST {
        return Ok(simple_json_error(
            StatusCode::METHOD_NOT_ALLOWED,
            "harness_method_unsupported",
        ));
    }

    let raw_machine = req
        .headers()
        .get(protocol::MACHINE)
        .and_then(|v| v.to_str().ok())
        .unwrap_or("local-worker");
    if !valid_identity(raw_machine) {
        return Ok(simple_json_error(
            StatusCode::BAD_REQUEST,
            "machine_identity_invalid",
        ));
    }
    let machine = raw_machine.to_string();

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

    let (tx, rx) = mpsc::channel::<ServerFrame>(STREAM_CHANNEL_CAPACITY);
    let incoming = req.into_body();
    let inv_state = state.clone();
    tokio::spawn(async move {
        let _guard = InvocationGuard::enter(inv_state.clone());
        if let Err((code, message)) =
            run_invocation_stream(incoming, inv_state, machine, run_header, tx.clone()).await
        {
            let _ = tx.send(ServerFrame::Error { code, message }).await;
        }
    });

    let body_stream: NdjsonBoxStream = Box::pin(encode_server_frames(rx));
    let mut response = Response::new(StreamBody::new(body_stream));
    *response.status_mut() = StatusCode::OK;
    response.headers_mut().insert(
        hyper::header::CONTENT_TYPE,
        hyper::header::HeaderValue::from_static("application/x-ndjson"),
    );
    Ok(response)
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

fn encode_server_frames(
    mut rx: mpsc::Receiver<ServerFrame>,
) -> impl futures_util::Stream<Item = std::result::Result<Frame<Bytes>, std::io::Error>> + Send + 'static
{
    poll_fn(move |cx| match rx.poll_recv(cx) {
        std::task::Poll::Ready(Some(frame)) => {
            let mut line = serde_json::to_string(&frame).unwrap_or_else(|e| {
                serde_json::json!({
                    "type": "error",
                    "code": "encode_failed",
                    "message": e.to_string(),
                })
                .to_string()
            });
            line.push('\n');
            std::task::Poll::Ready(Some(Ok(Frame::data(Bytes::from(line)))))
        }
        std::task::Poll::Ready(None) => std::task::Poll::Ready(None),
        std::task::Poll::Pending => std::task::Poll::Pending,
    })
}

async fn run_invocation_stream(
    incoming: Incoming,
    state: Arc<CliState>,
    machine: String,
    run_header: Option<String>,
    tx: mpsc::Sender<ServerFrame>,
) -> Result<(), (String, String)> {
    let mut reader = NdjsonReader::new(incoming, MAX_NDJSON_FRAME_BYTES);
    let first_line = reader
        .next_line()
        .await
        .map_err(|e| ("protocol_error".to_string(), e.to_string()))?
        .ok_or_else(|| {
            (
                "protocol_error".to_string(),
                "empty_invocation_stream".to_string(),
            )
        })?;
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

    let lease = match state.pool.acquire(&invoke, &state.records).await {
        Ok(lease) => lease,
        Err((code, msg, scope)) => {
            if code == "quota_exhausted" {
                let record = RequestRecord {
                    request_id,
                    job_id,
                    account: scope.unwrap_or_else(|| format!("default/{}", invoke.family)),
                    route: format!("cli:{}", invoke.family),
                    model: invoke
                        .model
                        .clone()
                        .unwrap_or_else(|| invoke.family.clone()),
                    status: 402,
                    time: (state.records.clock)(),
                    refused: Some("quota_exhausted"),
                    usage: None,
                    meter: Meter::default(),
                };
                if let Ok(body) = serde_json::to_string(&record) {
                    state.records.outbox.insert(record.request_id, body);
                }
            }
            return Err((code.to_string(), msg));
        }
    };

    let runtime_temp = tempfile::Builder::new()
        .prefix("run-")
        .tempdir_in(&state.config.runtime_root)
        .map_err(|e| ("io_error".to_string(), e.to_string()))?;
    fs::set_permissions(runtime_temp.path(), fs::Permissions::from_mode(0o700))
        .map_err(|e| ("io_error".to_string(), e.to_string()))?;

    let api_key = state.api_keys.get(&lease.account.id).cloned();

    let (relay, relay_handle): (Option<McpRelay>, Option<McpRelayHandle>) =
        if invoke.mode == Mode::McpBridge {
            let (r, h) = McpRelay::start(tx.clone())
                .await
                .map_err(|e| ("mcp_relay_failed".to_string(), e.to_string()))?;
            (Some(r), Some(h))
        } else {
            (None, None)
        };
    let mcp_endpoint: Option<McpEndpoint> = relay.as_ref().map(|r| r.endpoint().clone());

    let ctx = DriverContext {
        binary: lease.account.binary.clone().unwrap_or_default(),
        runtime_dir: runtime_temp.path().to_path_buf(),
        home_dir: lease.account.home_dir.clone(),
        api_key,
        env: lease.account.env.clone(),
        egress_proxy: lease
            .account
            .egress_proxy
            .clone()
            .or_else(|| state.config.egress_proxy.clone()),
        mcp_endpoint,
        default_model: lease.account.default_model.clone(),
    };

    let (cancel_tx, cancel_rx) = watch::channel(false);
    let mut shutdown_rx = state.shutdown_tx.subscribe();
    let mode = invoke.mode;
    let cancel_reader_tx = cancel_tx.clone();
    let reader_task = tokio::spawn(async move {
        while let Ok(Some(line)) = reader.next_line().await {
            let Ok(frame) = serde_json::from_str::<ClientFrame>(&line) else {
                continue;
            };
            match frame {
                ClientFrame::McpResponse { id, status, body } => {
                    if let Some(ref handle) = relay_handle {
                        handle.deliver_response(&id, status, body);
                    }
                }
                ClientFrame::Cancel => {
                    let _ = cancel_reader_tx.send(true);
                    return;
                }
                ClientFrame::Invoke(_) => {}
            }
        }
        // In McpBridge mode, request-body EOF/error means no future McpResponse can arrive;
        // abort cleanly rather than holding the account slot waiting until timeout.
        if mode == Mode::McpBridge {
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
            _ = async {
                loop {
                    if *shutdown_rx.borrow() {
                        break;
                    }
                    if shutdown_rx.changed().await.is_err() {
                        std::future::pending::<()>().await;
                    }
                }
            } => {
                let _ = watch_tx.send(true);
            }
        }
    });

    let _ = tx
        .send(ServerFrame::Started {
            run_id: run_id.clone(),
            family: invoke.family.clone(),
            account_id: lease.account.id.clone(),
            driver: lease.account.driver.as_str().to_string(),
        })
        .await;

    let latest_usage: LatestUsage = Arc::new(Mutex::new(None));
    let driver_fut = drivers::run_driver(
        lease.account.driver,
        &ctx,
        &invoke,
        tx.clone(),
        cancel_rx,
        latest_usage.clone(),
    );
    let result = if let Some(secs) = invoke.timeout_secs {
        match tokio::time::timeout(Duration::from_secs(secs), driver_fut).await {
            Ok(res) => res,
            Err(_) => {
                let _ = cancel_tx.send(true);
                Err("invocation_timed_out".to_string())
            }
        }
    } else {
        driver_fut.await
    };

    reader_task.abort();
    cancel_monitor.abort();
    drop(relay);

    let model_name = invoke
        .model
        .clone()
        .or_else(|| lease.account.default_model.clone())
        .unwrap_or_else(|| invoke.family.clone());
    let record_account = lease.account.record_account();
    let now = (state.records.clock)();

    match result {
        Ok(outcome) => {
            let succeeded = matches!(outcome.status.as_str(), "success" | "end_turn");
            let status_code = if succeeded {
                200
            } else if outcome.status == "cancelled" {
                499
            } else {
                502
            };
            let record = RequestRecord {
                request_id,
                job_id,
                account: record_account,
                route: format!("cli:{}", invoke.family),
                model: model_name,
                status: status_code,
                time: now,
                refused: None,
                usage: Some(Usage::from_cli(&outcome.cli_usage)),
                meter: Meter::default(),
            };
            if let Ok(body) = serde_json::to_string(&record) {
                state.records.outbox.insert(record.request_id, body);
            }
            lease.finish(succeeded, None, now).await;
            let _ = tx
                .send(ServerFrame::Completed {
                    status: outcome.status,
                    response: outcome.response,
                    structured_output: outcome.structured_output,
                    usage: outcome.usage,
                })
                .await;
            Ok(())
        }
        Err(msg) => {
            let captured = latest_usage
                .lock()
                .unwrap_or_else(|e| e.into_inner())
                .take();
            let partial_usage = captured.map(|(_, cu)| Usage::from_cli(&cu));
            let record = RequestRecord {
                request_id,
                job_id,
                account: record_account,
                route: format!("cli:{}", invoke.family),
                model: model_name,
                status: if msg == "cancelled" { 499 } else { 502 },
                time: now,
                refused: None,
                usage: partial_usage,
                meter: Meter::default(),
            };
            if let Ok(body) = serde_json::to_string(&record) {
                state.records.outbox.insert(record.request_id, body);
            }
            lease.finish(false, None, now).await;
            Err(("driver_failed".to_string(), msg))
        }
    }
}

/// Query native `agy usage --json` quota buckets.
pub async fn query_agy_quota(binary: Option<&Path>) -> Result<serde_json::Value, GatewayError> {
    let bin = binary.unwrap_or_else(|| Path::new("agy"));
    let out = tokio::process::Command::new(bin)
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
mod tests {
    use super::*;
    use symbiotic_ai_runtime::RuntimeConfig;
    use symbiotic_harness::{HarnessClient, protocol::InvokeRequest};

    fn test_account(id: &str, driver: DriverKind) -> CliAccountConfig {
        CliAccountConfig {
            tenant: "default".into(),
            id: id.into(),
            family: "agy".into(),
            driver,
            binary: None,
            home_dir: None,
            api_key_file: None,
            default_model: None,
            egress_proxy: None,
            env: BTreeMap::new(),
            max_in_flight: 1,
            cooldown_secs: 60,
            enabled: true,
        }
    }

    fn base_gateway_config(dir: &Path, cli: CliConfig) -> GatewayConfig {
        fs::set_permissions(dir, fs::Permissions::from_mode(0o700)).unwrap();
        let mut cfg: GatewayConfig = serde_json::from_value(serde_json::json!({
            "state_dir": dir.join("state"),
            "core_socket_path": dir.join("core.sock"),
            "max_secret_bytes": 65536,
            "max_header_bytes": 65536,
            "io_timeout_seconds": 2,
            "passthrough": {
                "socket_path": dir.join("pass.sock"),
                "max_connections": 8,
                "routes": []
            }
        }))
        .unwrap();
        cfg.cli = Some(cli);
        cfg
    }

    fn test_invoke(family: &str, mode: Mode) -> InvokeRequest {
        InvokeRequest {
            family: family.into(),
            model: None,
            mode,
            prompt: "hi".into(),
            system_prompt_append: None,
            json_schema: None,
            timeout_secs: None,
            mcp_tools: vec![],
        }
    }

    #[test]
    fn driver_kind_deserializes_canonical_documented_names() {
        assert_eq!(
            serde_json::from_str::<DriverKind>(r#""agy-acp""#).unwrap(),
            DriverKind::AgyAcp
        );
        assert_eq!(
            serde_json::from_str::<DriverKind>(r#""agy-print""#).unwrap(),
            DriverKind::AgyPrint
        );
        assert_eq!(
            serde_json::from_str::<DriverKind>(r#""claude-print""#).unwrap(),
            DriverKind::Claude
        );
        assert_eq!(
            serde_json::from_str::<DriverKind>(r#""codex-exec""#).unwrap(),
            DriverKind::Codex
        );
    }

    #[test]
    fn cli_config_rejects_duplicates_socket_collisions_and_agy_key_file() {
        let dir = tempfile::tempdir().unwrap();
        let cli = CliConfig {
            socket_path: dir.path().join("cli.sock"),
            group_readable: false,
            max_connections: 16,
            runtime_root: dir.path().join("runtime"),
            egress_proxy: None,
            accounts: vec![
                test_account("a1", DriverKind::AgyAcp),
                test_account("a1", DriverKind::AgyPrint),
            ],
        };
        let cfg = base_gateway_config(dir.path(), cli);
        assert!(cfg.validate_routes().is_err());

        let colliding = CliConfig {
            socket_path: dir.path().join("pass.sock"),
            group_readable: false,
            max_connections: 16,
            runtime_root: dir.path().join("runtime"),
            egress_proxy: None,
            accounts: vec![test_account("a1", DriverKind::AgyAcp)],
        };
        assert!(
            base_gateway_config(dir.path(), colliding)
                .validate_routes()
                .is_err()
        );

        let mut agy_with_key = test_account("a1", DriverKind::AgyAcp);
        agy_with_key.api_key_file = Some(dir.path().join("unused.key"));
        let key_cfg = CliConfig {
            socket_path: dir.path().join("cli.sock"),
            group_readable: false,
            max_connections: 16,
            runtime_root: dir.path().join("runtime"),
            egress_proxy: None,
            accounts: vec![agy_with_key],
        };
        assert!(
            base_gateway_config(dir.path(), key_cfg)
                .validate_routes()
                .is_err()
        );
    }

    #[tokio::test]
    async fn cli_pool_uses_runtime_admission_preserves_cooldowns_and_classifies_unsupported() {
        let dir = tempfile::tempdir().unwrap();
        let state_dir = dir.path().join("state");
        fs::create_dir_all(&state_dir).unwrap();
        fs::set_permissions(&state_dir, fs::Permissions::from_mode(0o700)).unwrap();

        let runtime = Runtime::open(RuntimeConfig {
            state_dir: Some(state_dir),
            ..RuntimeConfig::default()
        })
        .unwrap();

        let mut a1 = test_account("a1", DriverKind::AgyAcp);
        a1.max_in_flight = 2;
        let a2 = test_account("a2", DriverKind::AgyPrint);
        let cli_cfg = CliConfig {
            socket_path: dir.path().join("cli.sock"),
            group_readable: false,
            max_connections: 16,
            runtime_root: dir.path().join("runtime"),
            egress_proxy: None,
            accounts: vec![a1.clone(), a2.clone()],
        };
        let gw_cfg = base_gateway_config(dir.path(), cli_cfg);
        let records = Records::open(&gw_cfg, Arc::new(chrono::Utc::now)).unwrap();
        let pool = CliPool::open(&[a1, a2], &runtime).unwrap();

        let mut schema_req = test_invoke("agy", Mode::McpBridge);
        schema_req.json_schema = Some(serde_json::json!({"type":"object"}));
        let (code, _, _) = pool.acquire(&schema_req, &records).await.err().unwrap();
        assert_eq!(code, "unsupported_json_schema");

        let pool_print_only =
            CliPool::open(&[test_account("p1", DriverKind::AgyPrint)], &runtime).unwrap();
        let (code, _, _) = pool_print_only
            .acquire(&test_invoke("agy", Mode::McpBridge), &records)
            .await
            .err()
            .unwrap();
        assert_eq!(code, "unsupported_mode");

        let now = chrono::Utc::now();
        let l1 = pool
            .acquire(&test_invoke("agy", Mode::McpBridge), &records)
            .await
            .unwrap();
        let l2 = pool
            .acquire(&test_invoke("agy", Mode::McpBridge), &records)
            .await
            .unwrap();
        assert_eq!(l1.account.id, "a1");
        assert_eq!(l2.account.id, "a1");
        assert!(
            pool.acquire(&test_invoke("agy", Mode::McpBridge), &records)
                .await
                .is_err()
        );

        // First run fails and cools down `a1`; second in-flight run succeeds and must NOT clear cooldown.
        l1.finish(false, Some(Duration::from_secs(30)), now).await;
        l2.finish(true, None, now).await;
        assert!(
            pool.acquire(&test_invoke("agy", Mode::McpBridge), &records)
                .await
                .is_err()
        );
    }

    #[tokio::test]
    async fn codex_cli_account_honors_quota_gate_refusal() {
        let dir = tempfile::tempdir().unwrap();
        let state_dir = dir.path().join("state");
        fs::create_dir_all(&state_dir).unwrap();
        fs::set_permissions(&state_dir, fs::Permissions::from_mode(0o700)).unwrap();
        let runtime = Runtime::open(RuntimeConfig {
            state_dir: Some(state_dir),
            ..RuntimeConfig::default()
        })
        .unwrap();

        let mut codex = test_account("codex-1", DriverKind::Codex);
        codex.family = "codex".into();
        let cli_cfg = CliConfig {
            socket_path: dir.path().join("cli.sock"),
            group_readable: false,
            max_connections: 8,
            runtime_root: dir.path().join("runtime"),
            egress_proxy: None,
            accounts: vec![codex.clone()],
        };
        let gw_cfg = base_gateway_config(dir.path(), cli_cfg);
        let records = Records::open(&gw_cfg, Arc::new(chrono::Utc::now)).unwrap();
        let pool = CliPool::open(&[codex], &runtime).unwrap();

        records.observe(
            "default/codex-1",
            &[crate::records::Reading {
                name: "codex.weekly".into(),
                unit: "percent".into(),
                used: Some(100.0),
                remaining: Some(0.0),
                limit: Some(100.0),
                window_minutes: Some(10_080),
                resets_at: Some(chrono::Utc::now() + chrono::Duration::hours(2)),
                read_at: Some(chrono::Utc::now()),
            }],
            chrono::Utc::now(),
        );
        let (code, _, exhausted_acct) = pool
            .acquire(&test_invoke("codex", Mode::Stateless), &records)
            .await
            .err()
            .unwrap();
        assert_eq!(code, "quota_exhausted");
        assert_eq!(exhausted_acct.as_deref(), Some("default/codex-1"));
    }

    #[tokio::test]
    async fn full_duplex_harness_and_gateway_cli_records_restart_unique_outbox_entry() {
        let dir = tempfile::tempdir().unwrap();
        let ws = dir.path().join("workspace");
        fs::create_dir_all(&ws).unwrap();
        fs::write(ws.join("note.txt"), "GATEWAY_HARNESS_OK").unwrap();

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

        let sock_dir = dir.path().join("sock");
        fs::create_dir_all(&sock_dir).unwrap();
        fs::set_permissions(&sock_dir, fs::Permissions::from_mode(0o700)).unwrap();

        let mut acc = test_account("agy-1", DriverKind::AgyAcp);
        acc.binary = Some(fake_agy);
        acc.default_model = Some("gemini-4-carbon-low".into());

        let cfg = base_gateway_config(
            dir.path(),
            CliConfig {
                socket_path: sock_dir.join("harness.sock"),
                group_readable: false,
                max_connections: 16,
                runtime_root: dir.path().join("runtime"),
                egress_proxy: None,
                accounts: vec![acc],
            },
        );
        let gateway = Gateway::open(cfg.clone()).unwrap();
        let listener = bind(&gateway).unwrap().unwrap();
        let (stop_tx, mut stop_rx) = tokio::sync::oneshot::channel::<()>();
        let gw_clone = gateway.clone();
        let srv_task = tokio::spawn(async move {
            serve_until(
                gw_clone,
                listener,
                async move {
                    let _ = (&mut stop_rx).await;
                    Ok(())
                },
                false,
            )
            .await
        });

        let res = HarnessClient::invoke(
            &cfg.cli.as_ref().unwrap().socket_path,
            &ws,
            Some("run-gateway-cli-1"),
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

        assert_eq!(res.response, "GATEWAY_HARNESS_OK");
        assert_eq!(res.usage.total_tokens, 13);

        gateway
            .cli_state()
            .unwrap()
            .records
            .outbox
            .flush()
            .await
            .unwrap();
        let first = gateway
            .cli_state()
            .unwrap()
            .records
            .outbox
            .first()
            .await
            .unwrap();
        let (seq_key, record_json) = first.expect("expected request record in outbox");
        let parsed: serde_json::Value = serde_json::from_str(&record_json).unwrap();
        assert!(parsed["request_id"].as_str().unwrap().starts_with("cli-"));
        assert_ne!(seq_key, 0);
        assert_eq!(parsed["route"], "cli:agy");
        assert_eq!(parsed["account"], "default/agy-1");
        assert_eq!(parsed["usage"]["normalized"]["input_tokens"], 9);
        assert_eq!(parsed["usage"]["provider"]["inputTokens"], 9);

        let _ = stop_tx.send(());
        srv_task.await.unwrap().unwrap();
    }
}
