//! Native CLI session server and reverse MCP bridge for `symbiotic-gateway`.
//!
//! Accepts duplex HTTP/2 (`h2c`) `/agent/streams/harness` requests from `symbiotic-harness`
//! (direct or tunneled through Spaceport control), selects an isolated CLI account from
//! `CliPool`, runs unmodified native CLIs (`agy acp`, `agy -p`, `claude -p`, `codex exec`),
//! tunnels workspace tool calls via `McpRelay`, and records token/usage telemetry into
//! `symbiotic-gateway`'s durable `outbox.sqlite` (`RequestRecord`).

pub mod drivers;
pub mod mcp_relay;

use crate::{
    Gateway, GatewayConfig, GatewayError,
    records::{Meter, Records, RequestRecord, Usage},
    secrets::SecretSource,
};
use bytes::Bytes;
use drivers::{DriverContext, DriverKind};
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
        atomic::{AtomicU64, Ordering},
    },
    time::{Duration, Instant},
};
use symbiotic_harness::{
    ndjson::NdjsonReader,
    protocol::{self, ClientFrame, Mode, ServerFrame, valid_family, valid_identity},
};
use tokio::{
    net::{UnixListener, UnixStream},
    sync::{mpsc, watch},
    task::JoinSet,
};
use zeroize::Zeroizing;

const MAX_CLIENT_LINE_BYTES: usize = 8 * 1024 * 1024;
const STREAM_CHANNEL_CAPACITY: usize = 64;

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
    for acc in &cli.accounts {
        if !valid_identity(&acc.id)
            || !seen_ids.insert(acc.id.as_str())
            || !valid_family(&acc.family)
            || acc.max_in_flight == 0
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

#[derive(Default)]
struct AccountRuntimeState {
    in_flight: usize,
    cooldown_until: Option<Instant>,
    consecutive_failures: u32,
}

struct PoolInner {
    accounts: Vec<CliAccountConfig>,
    states: HashMap<String, AccountRuntimeState>,
    cursor: usize,
}

/// Thread-safe multi-account pool managing concurrency limits and failure cooldowns.
#[derive(Clone)]
pub struct CliPool {
    inner: Arc<Mutex<PoolInner>>,
}

/// RAII lease releasing an in-flight account slot on drop.
pub struct CliLease {
    pub account: CliAccountConfig,
    pool: CliPool,
    released: bool,
}

impl Drop for CliLease {
    fn drop(&mut self) {
        if !self.released {
            self.pool.release_slot(&self.account.id, true, None);
            self.released = true;
        }
    }
}

impl CliLease {
    pub fn finish(mut self, success: bool, cooldown_override: Option<Duration>) {
        self.pool
            .release_slot(&self.account.id, success, cooldown_override);
        self.released = true;
    }
}

impl CliPool {
    pub fn new(accounts: Vec<CliAccountConfig>) -> Self {
        let mut states = HashMap::new();
        for acc in &accounts {
            states.insert(acc.id.clone(), AccountRuntimeState::default());
        }
        Self {
            inner: Arc::new(Mutex::new(PoolInner {
                accounts,
                states,
                cursor: 0,
            })),
        }
    }

    pub fn acquire(&self, family: &str, mode: Mode) -> Result<CliLease, (&'static str, String)> {
        let now = Instant::now();
        let mut guard = self.inner.lock().unwrap_or_else(|e| e.into_inner());
        let len = guard.accounts.len();
        if len == 0 {
            return Err((
                "account_unavailable",
                format!("no accounts configured for family {family}"),
            ));
        }

        let mut best: Option<(u8, usize, u32, usize)> = None;
        let start = guard.cursor % len;
        let mut saw_family = false;

        for offset in 0..len {
            let idx = (start + offset) % len;
            let acc = &guard.accounts[idx];
            if !acc.enabled || acc.family != family {
                continue;
            }
            saw_family = true;
            if mode == Mode::McpBridge && !driver_supports_mcp(acc.driver) {
                continue;
            }
            let st = guard.states.get(&acc.id).unwrap();
            if let Some(until) = st.cooldown_until
                && until > now
            {
                continue;
            }
            if st.in_flight >= acc.max_in_flight {
                continue;
            }
            let tier = match (mode, acc.driver) {
                (Mode::Stateless, DriverKind::AgyAcp) => 1,
                _ => 0,
            };
            let key = (tier, st.in_flight, st.consecutive_failures);
            let better = match best {
                None => true,
                Some((bt, bi, bf, _)) => key < (bt, bi, bf),
            };
            if better {
                best = Some((key.0, key.1, key.2, idx));
            }
        }

        let Some((_, _, _, chosen_idx)) = best else {
            let reason = if saw_family {
                format!("all accounts busy or on cooldown for family {family}")
            } else {
                format!("no enabled account for family {family}")
            };
            return Err(("account_unavailable", reason));
        };

        let chosen = guard.accounts[chosen_idx].clone();
        guard.cursor = (chosen_idx + 1) % len;
        if let Some(st) = guard.states.get_mut(&chosen.id) {
            st.in_flight += 1;
        }
        Ok(CliLease {
            account: chosen,
            pool: self.clone(),
            released: false,
        })
    }

    fn release_slot(&self, id: &str, success: bool, cooldown_override: Option<Duration>) {
        let mut guard = self.inner.lock().unwrap_or_else(|e| e.into_inner());
        let cooldown_secs = guard
            .accounts
            .iter()
            .find(|a| a.id == id)
            .map(|a| a.cooldown_secs)
            .unwrap_or(60);
        if let Some(st) = guard.states.get_mut(id) {
            st.in_flight = st.in_flight.saturating_sub(1);
            if success {
                st.consecutive_failures = 0;
                st.cooldown_until = None;
            } else {
                st.consecutive_failures = st.consecutive_failures.saturating_add(1);
                let dur = cooldown_override.unwrap_or_else(|| Duration::from_secs(cooldown_secs));
                if !dur.is_zero() {
                    st.cooldown_until = Some(Instant::now() + dur);
                }
            }
        }
    }
}

fn driver_supports_mcp(driver: DriverKind) -> bool {
    matches!(
        driver,
        DriverKind::AgyAcp | DriverKind::Claude | DriverKind::Codex
    )
}

pub(crate) struct CliState {
    config: CliConfig,
    pool: CliPool,
    api_keys: Arc<HashMap<String, Zeroizing<String>>>,
    records: Arc<Records>,
    next_run_seq: Arc<AtomicU64>,
}

impl CliState {
    pub(crate) fn open(
        gateway_cfg: &GatewayConfig,
        cli: &CliConfig,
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

        Ok(Arc::new(Self {
            config: cli.clone(),
            pool: CliPool::new(cli.accounts.clone()),
            api_keys: Arc::new(api_keys),
            records,
            next_run_seq: Arc::new(AtomicU64::new(1)),
        }))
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
    let mut connections = JoinSet::new();
    tokio::pin!(shutdown);
    loop {
        tokio::select! {
            biased;
            shutdown_result = &mut shutdown => {
                connections.abort_all();
                while connections.join_next().await.is_some() {}
                state.records.outbox.flush().await?;
                return shutdown_result;
            }
            Some(result) = drainer.join_next(), if !drainer.is_empty() => {
                result.map_err(|_| GatewayError::StateUnavailable)??;
            }
            accepted = listener.accept() => {
                let Ok((stream, _)) = accepted else {
                    return Err(GatewayError::Transport);
                };
                let conn_state = state.clone();
                connections.spawn(serve_connection(stream, conn_state));
            }
        }
    }
}

async fn serve_connection(stream: UnixStream, state: Arc<CliState>) {
    let io = TokioIo::new(stream);
    let svc = service_fn(move |req: Request<Incoming>| handle_request(req, state.clone()));
    let _ = hyper::server::conn::http2::Builder::new(TokioExecutor::new())
        .serve_connection(io, svc)
        .await;
}

async fn handle_request(
    req: Request<Incoming>,
    state: Arc<CliState>,
) -> std::result::Result<Response<NdjsonBody>, hyper::Error> {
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
    tokio::spawn(async move {
        if let Err((code, message)) =
            run_invocation_stream(incoming, state, machine, run_header, tx.clone()).await
        {
            let _ = tx.send(ServerFrame::Error { code, message }).await;
        }
    });

    let body_stream: NdjsonBoxStream = Box::pin(encode_server_frames(rx));
    Ok(Response::builder()
        .status(StatusCode::OK)
        .header("content-type", "application/x-ndjson")
        .body(StreamBody::new(body_stream))
        .unwrap())
}

fn simple_json_error(status: StatusCode, reason: &str) -> Response<NdjsonBody> {
    let payload = serde_json::json!({ "error": { "code": reason } }).to_string();
    let s: NdjsonBoxStream = Box::pin(futures_util::stream::once(async move {
        Ok(Frame::data(Bytes::from(payload)))
    }));
    Response::builder()
        .status(status)
        .header("content-type", "application/json")
        .header(protocol::ERROR, reason)
        .body(StreamBody::new(s))
        .unwrap()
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
    let mut reader = NdjsonReader::new(incoming, MAX_CLIENT_LINE_BYTES);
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

    let seq = state.next_run_seq.fetch_add(1, Ordering::Relaxed);
    let run_id = run_header
        .clone()
        .unwrap_or_else(|| format!("cli-{machine}-{seq}"));
    let lease = state
        .pool
        .acquire(&invoke.family, invoke.mode)
        .map_err(|(c, m)| (c.to_string(), m))?;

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
        run_id: run_id.clone(),
        account_id: lease.account.id.clone(),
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
                    let _ = cancel_tx.send(true);
                    break;
                }
                ClientFrame::Invoke(_) => {}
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

    let driver_fut =
        drivers::run_driver(lease.account.driver, &ctx, &invoke, tx.clone(), cancel_rx);
    let result = if let Some(secs) = invoke.timeout_secs {
        match tokio::time::timeout(Duration::from_secs(secs), driver_fut).await {
            Ok(res) => res,
            Err(_) => Err("invocation_timed_out".to_string()),
        }
    } else {
        driver_fut.await
    };

    reader_task.abort();
    drop(relay);

    let model_name = invoke
        .model
        .clone()
        .or_else(|| lease.account.default_model.clone())
        .unwrap_or_else(|| invoke.family.clone());
    let job_id = run_header.unwrap_or(machine);
    let request_id = format!("{run_id}-{seq}");

    match result {
        Ok(outcome) => {
            let record = RequestRecord {
                request_id,
                job_id,
                account: lease.account.id.clone(),
                route: format!("cli:{}", invoke.family),
                model: model_name,
                status: 200,
                time: (state.records.clock)(),
                refused: None,
                usage: Some(Usage::from_cli(&outcome.usage)),
                meter: Meter::default(),
            };
            if let Ok(body) = serde_json::to_string(&record) {
                state.records.outbox.insert(record.request_id, body);
            }
            lease.finish(true, None);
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
            let record = RequestRecord {
                request_id,
                job_id,
                account: lease.account.id.clone(),
                route: format!("cli:{}", invoke.family),
                model: model_name,
                status: 502,
                time: (state.records.clock)(),
                refused: None,
                usage: None,
                meter: Meter::default(),
            };
            if let Ok(body) = serde_json::to_string(&record) {
                state.records.outbox.insert(record.request_id, body);
            }
            lease.finish(false, None);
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
    use symbiotic_harness::{HarnessClient, protocol::InvokeRequest};

    fn test_account(id: &str, driver: DriverKind) -> CliAccountConfig {
        CliAccountConfig {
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

    #[test]
    fn cli_config_rejects_duplicates_and_socket_collisions() {
        let dir = tempfile::tempdir().unwrap();
        let cli = CliConfig {
            socket_path: dir.path().join("cli.sock"),
            group_readable: false,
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
            runtime_root: dir.path().join("runtime"),
            egress_proxy: None,
            accounts: vec![test_account("a1", DriverKind::AgyAcp)],
        };
        let cfg2 = base_gateway_config(dir.path(), colliding);
        assert!(cfg2.validate_routes().is_err());
    }

    #[test]
    fn cli_pool_balances_load_and_respects_cooldowns() {
        let pool = CliPool::new(vec![
            test_account("a1", DriverKind::AgyAcp),
            test_account("a2", DriverKind::AgyAcp),
        ]);

        let l1 = pool.acquire("agy", Mode::McpBridge).unwrap();
        assert_eq!(l1.account.id, "a1");
        let l2 = pool.acquire("agy", Mode::McpBridge).unwrap();
        assert_eq!(l2.account.id, "a2");
        assert!(pool.acquire("agy", Mode::McpBridge).is_err());

        l1.finish(false, Some(Duration::from_secs(30)));
        l2.finish(true, None);
        let l3 = pool.acquire("agy", Mode::McpBridge).unwrap();
        assert_eq!(l3.account.id, "a2");
    }

    #[tokio::test]
    async fn full_duplex_harness_and_gateway_cli_records_outbox_entry() {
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
        let (_, record_json) = first.expect("expected request record in outbox");
        assert!(record_json.contains("\"route\":\"cli:agy\""));
        assert!(record_json.contains("\"input_tokens\":9"));

        let _ = stop_tx.send(());
        srv_task.await.unwrap().unwrap();
    }
}
