//! `symbiotic-ai-connection-service`: control-side broker that owns provider accounts
//! and encrypted credentials, runs unmodified native CLIs / official APIs behind `[web-proxy]`,
//! tunnels worker MCP tool calls over `/agent/streams/ai-connect`, and records token/cost usage.

use crate::{
    AiError, NdjsonReader, Result,
    drivers::{self, DriverContext, DriverKind},
    mcp_bridge::{McpEndpoint, McpRelay, McpRelayHandle},
    protocol::{self, ClientFrame, Mode, ServerFrame, UsageReport, valid_family, valid_identity},
    vault::{Environment, Vault, VaultKey, ensure_key_outside_vault},
};
use bytes::Bytes;
use futures_util::stream::poll_fn;
use http_body_util::StreamBody;
use hyper::{
    Method, Request, Response, StatusCode,
    body::{Frame, Incoming},
    service::service_fn,
};
use hyper_util::rt::{TokioExecutor, TokioIo};
use serde::{Deserialize, Serialize};
use std::{
    collections::{BTreeMap, HashMap, HashSet},
    fs::{self, OpenOptions},
    io::Write,
    os::unix::fs::{FileTypeExt, OpenOptionsExt, PermissionsExt},
    path::{Path, PathBuf},
    sync::{
        Arc, Mutex,
        atomic::{AtomicU64, Ordering},
    },
    time::{Duration, Instant, SystemTime, UNIX_EPOCH},
};
use tokio::{
    net::{UnixListener, UnixStream},
    sync::{mpsc, watch},
    task::JoinSet,
};
use zeroize::Zeroizing;

const MAX_CLIENT_LINE_BYTES: usize = 8 * 1024 * 1024;
const MAX_CONFIG_FILE_BYTES: u64 = 1024 * 1024;
const STREAM_CHANNEL_CAPACITY: usize = 64;

type NdjsonBoxStream =
    futures_util::stream::BoxStream<'static, std::result::Result<Frame<Bytes>, std::io::Error>>;
type NdjsonBody = StreamBody<NdjsonBoxStream>;

/// Top-level JSON configuration for `symbiotic-ai-connection-service`.
#[derive(Clone, Debug, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct ServiceConfig {
    /// Unix socket path served over HTTP/2 (`h2c`).
    pub listen_socket: PathBuf,
    /// File mode applied to `listen_socket` (default `0o600`; world bits prohibited).
    #[serde(default = "default_socket_mode")]
    pub socket_mode: u32,
    /// Optional `AEV1` vault directory (required when any account uses `vault_secret`).
    #[serde(default)]
    pub vault_dir: Option<PathBuf>,
    /// Vault trust environment (default `development`).
    #[serde(default = "default_environment")]
    pub environment: Environment,
    /// Optional out-of-band `0600` vault key file (otherwise `SYMBIOTIC_VAULT_KEY`).
    #[serde(default)]
    pub vault_key_file: Option<PathBuf>,
    /// Root directory for ephemeral `0700` per-run runtime/cwd directories.
    pub runtime_root: PathBuf,
    /// Append-only JSONL usage and run accounting ledger.
    pub ledger_path: PathBuf,
    /// Optional `[web-proxy]` HTTP(S) proxy URL inherited by accounts unless overridden.
    #[serde(default)]
    pub egress_proxy: Option<String>,
    /// Configured provider accounts and fallback pool entries.
    #[serde(default)]
    pub accounts: Vec<AccountConfig>,
}

fn default_socket_mode() -> u32 {
    0o600
}

fn default_environment() -> Environment {
    Environment::Development
}

/// Configured provider account / driver route.
#[derive(Clone, Debug, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct AccountConfig {
    pub id: String,
    pub family: String,
    pub driver: DriverKind,
    #[serde(default)]
    pub binary: Option<PathBuf>,
    #[serde(default)]
    pub home_dir: Option<PathBuf>,
    #[serde(default)]
    pub vault_secret: Option<String>,
    #[serde(default)]
    pub api_base: Option<String>,
    #[serde(default)]
    pub default_model: Option<String>,
    #[serde(default)]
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

impl ServiceConfig {
    /// Load and validate JSON configuration from an owner-only regular file (`<= 1 MiB`, no symlinks).
    pub fn from_json_file(path: &Path) -> Result<Self> {
        let meta = fs::symlink_metadata(path)
            .map_err(|e| AiError::Config(format!("cannot stat config {}: {e}", path.display())))?;
        if meta.file_type().is_symlink() || !meta.is_file() {
            return Err(AiError::Config(
                "config path must be a regular file, not a symlink".into(),
            ));
        }
        if meta.permissions().mode() & 0o177 != 0 {
            return Err(AiError::Config(
                "config file must be owner-only (mode 0600 or stricter)".into(),
            ));
        }
        if meta.len() > MAX_CONFIG_FILE_BYTES {
            return Err(AiError::Config("config file exceeds 1 MiB cap".into()));
        }
        let raw = fs::read_to_string(path)?;
        let cfg: Self = serde_json::from_str(&raw)
            .map_err(|e| AiError::Config(format!("parse config: {e}")))?;
        cfg.validate()?;
        Ok(cfg)
    }

    /// Validate socket, permissions, paths, vault separation, and account pool definitions.
    pub fn validate(&self) -> Result<()> {
        if !self.listen_socket.is_absolute()
            || !self.runtime_root.is_absolute()
            || !self.ledger_path.is_absolute()
        {
            return Err(AiError::Config(
                "listen_socket, runtime_root, and ledger_path must be absolute paths".into(),
            ));
        }
        if self.socket_mode & 0o007 != 0 || self.socket_mode > 0o777 {
            return Err(AiError::Config(
                "socket_mode must not grant world access (must keep bits within 0o770)".into(),
            ));
        }
        if self.accounts.is_empty() {
            return Err(AiError::Config("accounts must not be empty".into()));
        }
        let needs_vault = self.accounts.iter().any(|a| a.vault_secret.is_some());
        if needs_vault && self.vault_dir.is_none() {
            return Err(AiError::Config(
                "vault_dir is required when an account specifies vault_secret".into(),
            ));
        }
        if let (Some(key_file), Some(vault_dir)) = (&self.vault_key_file, &self.vault_dir) {
            ensure_key_outside_vault(key_file, vault_dir)?;
        }

        let mut seen_ids = HashSet::new();
        for acc in &self.accounts {
            if !valid_identity(&acc.id) {
                return Err(AiError::Config(format!(
                    "invalid account id '{}' (must be 1..=64 [A-Za-z0-9._-])",
                    acc.id
                )));
            }
            if !seen_ids.insert(acc.id.as_str()) {
                return Err(AiError::Config(format!(
                    "duplicate account id '{}'",
                    acc.id
                )));
            }
            if !valid_family(&acc.family) {
                return Err(AiError::Config(format!(
                    "invalid account family '{}' (must be 1..=64 [a-z0-9-])",
                    acc.family
                )));
            }
            if acc.max_in_flight == 0 {
                return Err(AiError::Config(format!(
                    "account {} max_in_flight must be >= 1",
                    acc.id
                )));
            }
        }
        Ok(())
    }
}

#[derive(Default)]
struct AccountRuntimeState {
    in_flight: usize,
    cooldown_until: Option<Instant>,
    consecutive_failures: u32,
}

struct PoolInner {
    accounts: Vec<AccountConfig>,
    states: HashMap<String, AccountRuntimeState>,
    cursor: usize,
}

/// Thread-safe multi-account pool managing concurrency limits and failure cooldowns.
#[derive(Clone)]
pub struct AccountPool {
    inner: Arc<Mutex<PoolInner>>,
}

/// RAII lease releasing an in-flight account slot on drop.
pub struct AccountLease {
    pub account: AccountConfig,
    pool: AccountPool,
    released: bool,
}

impl Drop for AccountLease {
    fn drop(&mut self) {
        if !self.released {
            self.pool.release_slot(&self.account.id, true, None);
            self.released = true;
        }
    }
}

impl AccountLease {
    /// Complete the lease, optionally placing the account on cooldown on failure/rate limit.
    pub fn finish(mut self, success: bool, cooldown_override: Option<Duration>) {
        self.pool
            .release_slot(&self.account.id, success, cooldown_override);
        self.released = true;
    }
}

impl AccountPool {
    /// Build a pool from validated account definitions.
    pub fn new(accounts: Vec<AccountConfig>) -> Self {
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

    /// Acquire the least-loaded eligible account matching `family` and compatible with `mode`.
    pub fn acquire(&self, family: &str, mode: Mode) -> Result<AccountLease> {
        let now = Instant::now();
        let mut guard = self.inner.lock().unwrap_or_else(|e| e.into_inner());
        let len = guard.accounts.len();
        if len == 0 {
            return Err(AiError::AccountUnavailable(format!(
                "no accounts configured for family {family}"
            )));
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
            return Err(AiError::AccountUnavailable(reason));
        };

        let chosen = guard.accounts[chosen_idx].clone();
        guard.cursor = (chosen_idx + 1) % len;
        if let Some(st) = guard.states.get_mut(&chosen.id) {
            st.in_flight += 1;
        }
        Ok(AccountLease {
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

/// Non-secret append-only JSONL ledger row.
#[derive(Clone, Debug, Serialize, Deserialize)]
pub struct LedgerEntry {
    pub timestamp_ms: u128,
    pub run_id: String,
    pub machine: String,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub run: Option<String>,
    pub family: String,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub model: Option<String>,
    pub account_id: String,
    pub driver: String,
    pub status: String,
    pub usage: UsageReport,
}

#[derive(Clone)]
struct ServiceState {
    config: Arc<ServiceConfig>,
    pool: AccountPool,
    vault_secrets: Arc<HashMap<String, Zeroizing<String>>>,
    next_run_seq: Arc<AtomicU64>,
    ledger_lock: Arc<Mutex<()>>,
}

/// Running `symbiotic-ai-connection-service` server handle.
pub struct RunningService {
    socket_path: PathBuf,
    shutdown: watch::Sender<bool>,
    task: tokio::task::JoinHandle<()>,
}

impl RunningService {
    /// Path to the listening Unix domain socket (`h2c`).
    pub fn socket_path(&self) -> &Path {
        &self.socket_path
    }

    /// Trigger graceful shutdown and await listener exit.
    pub async fn shutdown(self) {
        let _ = self.shutdown.send(true);
        let _ = self.task.await;
        if let Ok(meta) = fs::symlink_metadata(&self.socket_path)
            && meta.file_type().is_socket()
        {
            let _ = fs::remove_file(&self.socket_path);
        }
    }
}

/// Start `symbiotic-ai-connection-service` on `config.listen_socket`.
pub async fn start(config: ServiceConfig, vault_key: Option<VaultKey>) -> Result<RunningService> {
    config.validate()?;
    fs::create_dir_all(&config.runtime_root)?;
    fs::set_permissions(&config.runtime_root, fs::Permissions::from_mode(0o700))?;
    if let Some(parent) = config.ledger_path.parent() {
        fs::create_dir_all(parent)?;
    }

    let mut vault_secrets = HashMap::new();
    let needed: Vec<String> = config
        .accounts
        .iter()
        .filter_map(|a| a.vault_secret.clone())
        .collect();
    if !needed.is_empty() {
        let dir = config
            .vault_dir
            .as_ref()
            .ok_or_else(|| AiError::Config("vault_dir missing".into()))?;
        let key = match vault_key {
            Some(k) => k,
            None => load_vault_key(config.vault_key_file.as_deref())?,
        };
        let vault = Vault::open(dir, config.environment, key)?;
        for name in needed {
            let raw = vault.get(&name)?;
            let text = String::from_utf8(raw.to_vec()).map_err(|_| AiError::Vault("untrusted"))?;
            vault_secrets.insert(name, Zeroizing::new(text));
        }
    }

    if let Some(parent) = config.listen_socket.parent() {
        fs::create_dir_all(parent)?;
    }
    if let Ok(meta) = fs::symlink_metadata(&config.listen_socket) {
        if !meta.file_type().is_socket() {
            return Err(AiError::Config(
                "listen_socket path exists and is not a Unix socket".into(),
            ));
        }
        fs::remove_file(&config.listen_socket)?;
    }
    let listener = UnixListener::bind(&config.listen_socket)?;
    fs::set_permissions(
        &config.listen_socket,
        fs::Permissions::from_mode(config.socket_mode),
    )?;

    let socket_path = config.listen_socket.clone();
    let pool = AccountPool::new(config.accounts.clone());
    let state = Arc::new(ServiceState {
        config: Arc::new(config),
        pool,
        vault_secrets: Arc::new(vault_secrets),
        next_run_seq: Arc::new(AtomicU64::new(1)),
        ledger_lock: Arc::new(Mutex::new(())),
    });

    let (shutdown_tx, mut shutdown_rx) = watch::channel(false);
    let task = tokio::spawn(async move {
        let mut connections = JoinSet::new();
        loop {
            tokio::select! {
                _ = shutdown_rx.changed() => {
                    if *shutdown_rx.borrow() {
                        break;
                    }
                }
                accepted = listener.accept() => {
                    let Ok((stream, _)) = accepted else { break; };
                    let conn_state = state.clone();
                    connections.spawn(serve_connection(stream, conn_state));
                }
            }
        }
        connections.abort_all();
    });

    Ok(RunningService {
        socket_path,
        shutdown: shutdown_tx,
        task,
    })
}

/// Load a `VaultKey` from `vault_key_file` if provided, else from `SYMBIOTIC_VAULT_KEY`.
pub fn load_vault_key(key_file: Option<&Path>) -> Result<VaultKey> {
    if let Some(path) = key_file {
        VaultKey::from_credential_file(path)
    } else {
        VaultKey::from_env()
    }
}

async fn serve_connection(stream: UnixStream, state: Arc<ServiceState>) {
    let io = TokioIo::new(stream);
    let svc = service_fn(move |req: Request<Incoming>| handle_request(req, state.clone()));
    let _ = hyper::server::conn::http2::Builder::new(TokioExecutor::new())
        .serve_connection(io, svc)
        .await;
}

async fn handle_request(
    req: Request<Incoming>,
    state: Arc<ServiceState>,
) -> std::result::Result<Response<NdjsonBody>, hyper::Error> {
    if req.uri().path() != protocol::ROUTE {
        return Ok(simple_json_error(StatusCode::NOT_FOUND, "route_not_found"));
    }
    if req.method() != Method::POST {
        return Ok(simple_json_error(
            StatusCode::METHOD_NOT_ALLOWED,
            "ai_connect_method_unsupported",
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
        if let Err(err) =
            run_invocation_stream(incoming, state, machine, run_header, tx.clone()).await
        {
            let (code, msg) = classify_error(&err);
            let _ = tx
                .send(ServerFrame::Error {
                    code: code.to_string(),
                    message: msg,
                })
                .await;
        }
    });

    let body_stream: NdjsonBoxStream = Box::pin(encode_server_frames(rx));
    let response = Response::builder()
        .status(StatusCode::OK)
        .header("content-type", "application/x-ndjson")
        .body(StreamBody::new(body_stream))
        .unwrap();
    Ok(response)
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
    state: Arc<ServiceState>,
    machine: String,
    run_header: Option<String>,
    tx: mpsc::Sender<ServerFrame>,
) -> Result<()> {
    let mut reader = NdjsonReader::new(incoming, MAX_CLIENT_LINE_BYTES);
    let Some(first_line) = reader.next_line().await? else {
        return Err(AiError::Driver("empty_invocation_stream".into()));
    };
    let first: ClientFrame = serde_json::from_str(&first_line)?;
    let ClientFrame::Invoke(invoke) = first else {
        return Err(AiError::Driver("first_frame_must_be_invoke".into()));
    };
    invoke.validate()?;

    let seq = state.next_run_seq.fetch_add(1, Ordering::Relaxed);
    let run_id = run_header
        .clone()
        .unwrap_or_else(|| format!("{machine}-{seq}"));
    let lease = state.pool.acquire(&invoke.family, invoke.mode)?;

    let runtime_temp = tempfile::Builder::new()
        .prefix("run-")
        .tempdir_in(&state.config.runtime_root)?;
    fs::set_permissions(runtime_temp.path(), fs::Permissions::from_mode(0o700))?;

    let api_key = lease
        .account
        .vault_secret
        .as_ref()
        .and_then(|name| state.vault_secrets.get(name).cloned());

    let (relay, relay_handle): (Option<McpRelay>, Option<McpRelayHandle>) =
        if invoke.mode == Mode::McpBridge {
            let (r, h) = McpRelay::start(tx.clone()).await?;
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
        api_base: lease.account.api_base.clone(),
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
            Err(_) => Err(AiError::Driver("invocation_timed_out".into())),
        }
    } else {
        driver_fut.await
    };

    reader_task.abort();
    drop(relay);

    match result {
        Ok(outcome) => {
            let _ = append_ledger(
                &state,
                &LedgerEntry {
                    timestamp_ms: now_ms(),
                    run_id,
                    machine,
                    run: run_header,
                    family: invoke.family,
                    model: invoke.model.or(lease.account.default_model.clone()),
                    account_id: lease.account.id.clone(),
                    driver: lease.account.driver.as_str().to_string(),
                    status: outcome.status.clone(),
                    usage: outcome.usage.clone(),
                },
            );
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
        Err(err) => {
            lease.finish(false, None);
            Err(err)
        }
    }
}

fn append_ledger(state: &ServiceState, entry: &LedgerEntry) -> Result<()> {
    let mut line = serde_json::to_string(entry)?;
    line.push('\n');
    let _guard = state.ledger_lock.lock().unwrap_or_else(|e| e.into_inner());
    if let Ok(meta) = fs::symlink_metadata(&state.config.ledger_path)
        && (meta.file_type().is_symlink() || !meta.is_file())
    {
        return Err(AiError::Config("ledger_path_must_be_regular_file".into()));
    }
    let mut file = OpenOptions::new()
        .create(true)
        .append(true)
        .mode(0o600)
        .open(&state.config.ledger_path)?;
    file.write_all(line.as_bytes())?;
    file.flush()?;
    Ok(())
}

fn now_ms() -> u128 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map(|d| d.as_millis())
        .unwrap_or(0)
}

fn classify_error(err: &AiError) -> (&'static str, String) {
    match err {
        AiError::Vault(reason) => ("vault_refusal", (*reason).to_string()),
        AiError::Config(msg) => ("config_invalid", msg.clone()),
        AiError::AccountUnavailable(msg) => ("account_unavailable", msg.clone()),
        AiError::Driver(msg) => ("driver_failed", msg.clone()),
        AiError::Harness(msg) => ("harness_failed", msg.clone()),
        AiError::Io(e) => ("io_error", e.to_string()),
        AiError::Json(e) => ("json_error", e.to_string()),
    }
}

/// Query native `agy usage --json` quota buckets.
pub async fn query_agy_quota(binary: Option<&Path>) -> Result<serde_json::Value> {
    let bin = binary.unwrap_or_else(|| Path::new("agy"));
    let out = tokio::process::Command::new(bin)
        .arg("usage")
        .arg("--json")
        .output()
        .await
        .map_err(|e| AiError::Driver(format!("spawn {}: {e}", bin.display())))?;
    if !out.status.success() {
        let stderr = String::from_utf8_lossy(&out.stderr);
        return Err(AiError::Driver(format!(
            "agy usage failed ({}): {stderr}",
            out.status
        )));
    }
    Ok(serde_json::from_slice(&out.stdout)?)
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::protocol::InvokeRequest;

    fn test_account(id: &str, driver: DriverKind) -> AccountConfig {
        AccountConfig {
            id: id.into(),
            family: "agy".into(),
            driver,
            binary: None,
            home_dir: None,
            vault_secret: None,
            api_base: None,
            default_model: None,
            egress_proxy: None,
            env: BTreeMap::new(),
            max_in_flight: 1,
            cooldown_secs: 60,
            enabled: true,
        }
    }

    fn base_config(dir: &Path) -> ServiceConfig {
        ServiceConfig {
            listen_socket: dir.join("ai.sock"),
            socket_mode: 0o600,
            vault_dir: None,
            environment: Environment::Development,
            vault_key_file: None,
            runtime_root: dir.join("runtime"),
            ledger_path: dir.join("ledger.jsonl"),
            egress_proxy: None,
            accounts: vec![test_account("a1", DriverKind::AgyAcp)],
        }
    }

    #[test]
    fn service_config_rejects_unsafe_modes_duplicates_and_loose_files() {
        let dir = tempfile::tempdir().unwrap();
        let mut cfg = base_config(dir.path());
        cfg.socket_mode = 0o666;
        assert!(cfg.validate().is_err());

        let mut dup = base_config(dir.path());
        dup.accounts.push(test_account("a1", DriverKind::AgyPrint));
        assert!(dup.validate().is_err());

        let mut key_in_vault = base_config(dir.path());
        key_in_vault.vault_dir = Some(dir.path().join("vault"));
        key_in_vault.vault_key_file = Some(dir.path().join("vault/key"));
        assert!(key_in_vault.validate().is_err());

        let valid = base_config(dir.path());
        let cfg_path = dir.path().join("service.json");
        fs::write(&cfg_path, serde_json::to_vec(&valid).unwrap()).unwrap();
        fs::set_permissions(&cfg_path, fs::Permissions::from_mode(0o644)).unwrap();
        assert!(ServiceConfig::from_json_file(&cfg_path).is_err());

        fs::set_permissions(&cfg_path, fs::Permissions::from_mode(0o600)).unwrap();
        assert!(ServiceConfig::from_json_file(&cfg_path).is_ok());
    }

    #[test]
    fn account_pool_balances_load_and_respects_cooldowns() {
        let pool = AccountPool::new(vec![
            test_account("a1", DriverKind::AgyAcp),
            test_account("a2", DriverKind::AgyAcp),
        ]);

        let l1 = pool.acquire("agy", Mode::McpBridge).unwrap();
        assert_eq!(l1.account.id, "a1");
        let l2 = pool.acquire("agy", Mode::McpBridge).unwrap();
        assert_eq!(l2.account.id, "a2");
        assert!(matches!(
            pool.acquire("agy", Mode::McpBridge),
            Err(AiError::AccountUnavailable(_))
        ));

        l1.finish(false, Some(Duration::from_secs(30)));
        l2.finish(true, None);
        let l3 = pool.acquire("agy", Mode::McpBridge).unwrap();
        assert_eq!(l3.account.id, "a2");
    }

    #[tokio::test]
    async fn service_streams_ndjson_and_records_ledger_over_h2c_unix_socket() {
        let dir = tempfile::tempdir().unwrap();
        let fake_agy = dir.path().join("fake-agy.sh");
        let script = r#"#!/bin/sh
if [ "$1" = "--disable-slash-commands" ] || [ "$1" = "--model" ] || echo "$@" | grep -q " -p "; then
  printf '%s\n' '{"event":"step_update","step_update":{"step_index":1,"state":"ACTIVE","text_delta":"READY"}}'
  printf '%s\n' '{"event":"result","result":{"status":"SUCCESS","response":"READY","duration_seconds":0.2,"num_turns":1,"usage":{"input_tokens":5,"output_tokens":2,"total_tokens":7}}}'
  exit 0
fi
exit 1
"#;
        fs::write(&fake_agy, script).unwrap();
        fs::set_permissions(&fake_agy, fs::Permissions::from_mode(0o755)).unwrap();

        let mut acc = test_account("agy-print-1", DriverKind::AgyPrint);
        acc.binary = Some(fake_agy);

        let mut cfg = base_config(dir.path());
        cfg.accounts = vec![acc];

        let running = start(cfg.clone(), None).await.unwrap();
        let stream = UnixStream::connect(running.socket_path()).await.unwrap();
        let (mut sender, conn) =
            hyper::client::conn::http2::handshake(TokioExecutor::new(), TokioIo::new(stream))
                .await
                .unwrap();
        tokio::spawn(conn);

        let invoke = ClientFrame::Invoke(InvokeRequest {
            family: "agy".into(),
            model: None,
            mode: Mode::Stateless,
            prompt: "say ready".into(),
            system_prompt_append: None,
            json_schema: None,
            timeout_secs: Some(10),
            mcp_tools: vec![],
        });
        let mut payload = serde_json::to_string(&invoke).unwrap();
        payload.push('\n');

        let req = Request::builder()
            .method(Method::POST)
            .uri(protocol::ROUTE)
            .header(protocol::MACHINE, "worker-test")
            .body(http_body_util::Full::new(Bytes::from(payload)))
            .unwrap();
        let resp = sender.send_request(req).await.unwrap();
        assert_eq!(resp.status(), StatusCode::OK);

        let mut reader = NdjsonReader::new(resp.into_body(), MAX_CLIENT_LINE_BYTES);
        let mut frames = Vec::new();
        while let Some(line) = reader.next_line().await.unwrap() {
            frames.push(serde_json::from_str::<ServerFrame>(&line).unwrap());
        }
        assert!(matches!(frames.first(), Some(ServerFrame::Started { .. })));
        assert!(matches!(
            frames.last(),
            Some(ServerFrame::Completed { response, .. }) if response == "READY"
        ));

        let ledger = fs::read_to_string(&cfg.ledger_path).unwrap();
        assert!(ledger.contains("\"machine\":\"worker-test\""));
        assert!(ledger.contains("\"total_tokens\":7"));
        running.shutdown().await;
    }
}
