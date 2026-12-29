//! Operator/control-plane Unix admin socket (`/run/symbiotic-model/<family>/admin/admin.sock`).
use crate::{
    Gateway, GatewayError,
    login::{
        AdminInstallError, DeviceAuthStart, DevicePollOutcome, Login, OAuthError, RedactedIdentity,
        Token, constant_time_eq,
    },
    secrets::LoginFamily,
};
use base64::Engine;
use bytes::Bytes;
use http_body_util::{BodyExt, Full, Limited};
use hyper::{Method, Request, Response, StatusCode, body::Incoming, header, service::service_fn};
use hyper_util::rt::TokioIo;
use reqwest::Url;
use serde::{Deserialize, Serialize};
use sha2::{Digest, Sha256};
use std::{
    collections::{HashMap, HashSet},
    sync::Arc,
    time::{Duration, SystemTime, UNIX_EPOCH},
};
use symbiotic_ai_runtime::model::SecretValue;
use tokio::{
    io::AsyncWriteExt,
    net::{UnixListener, UnixStream},
    sync::{Mutex, Semaphore, watch},
};

const MAX_ADMIN_CONNECTIONS: usize = 32;
const MAX_ADMIN_REQUEST_BYTES: usize = 16 * 1024;
const MAX_ADMIN_SESSIONS: usize = 64;
const DEFAULT_LOGIN_TIMEOUT_SECS: u64 = 900;
const CLAUDE_AUTHORIZE_URL: &str = "https://claude.ai/oauth/authorize";
const CLAUDE_REDIRECT_URI: &str = "https://console.anthropic.com/oauth/code/callback";
const CLAUDE_SCOPES: &str =
    "org:create_api_key user:profile user:inference user:sessions:claude_code";

type AdminResponse = Response<Full<Bytes>>;
type ApiErr = (StatusCode, &'static str);

#[derive(Clone, Copy, PartialEq, Eq, Serialize)]
#[serde(rename_all = "snake_case")]
enum LoginFlow {
    DeviceCode,
    PkceCode,
}

#[derive(Clone, Copy, PartialEq, Eq, Serialize)]
#[serde(rename_all = "snake_case")]
enum SessionState {
    WaitingForUser,
    Imported,
    Refused,
    Expired,
    Cancelled,
}

struct PkceSecret {
    code_verifier: SecretValue<String>,
    state: SecretValue<String>,
    exchanging: bool,
}

#[derive(Serialize)]
struct LoginSession {
    login_id: String,
    account: String,
    family: LoginFamily,
    flow: LoginFlow,
    state: SessionState,
    #[serde(skip_serializing_if = "Option::is_none")]
    reason: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    verification_uri: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    user_code: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    authorize_url: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    interval_seconds: Option<u64>,
    expires_unix: i64,
    #[serde(skip_serializing_if = "Option::is_none")]
    imported_unix: Option<i64>,
    #[serde(skip_serializing_if = "Option::is_none")]
    identity: Option<RedactedIdentity>,
    #[serde(skip)]
    pkce: Option<PkceSecret>,
    #[serde(skip)]
    cancel_tx: Option<watch::Sender<bool>>,
}

impl LoginSession {
    fn view(&self) -> std::result::Result<serde_json::Value, ()> {
        serde_json::to_value(self).map_err(|_| ())
    }

    fn waiting(
        login_id: String,
        account: &str,
        family: LoginFamily,
        flow: LoginFlow,
        expires_unix: i64,
    ) -> Self {
        Self {
            login_id,
            account: account.to_owned(),
            family,
            flow,
            state: SessionState::WaitingForUser,
            reason: None,
            verification_uri: None,
            user_code: None,
            authorize_url: None,
            interval_seconds: None,
            expires_unix,
            imported_unix: None,
            identity: None,
            pkce: None,
            cancel_tx: None,
        }
    }

    fn clear_secrets(&mut self) {
        self.pkce = None;
        self.authorize_url = None;
        if let Some(tx) = self.cancel_tx.take() {
            let _ = tx.send(true);
        }
    }

    fn finish(
        &mut self,
        final_state: SessionState,
        reason: Option<&str>,
    ) -> std::result::Result<serde_json::Value, ()> {
        self.state = final_state;
        self.reason = reason.map(str::to_owned);
        self.clear_secrets();
        self.view()
    }

    fn reconcile_expiry(&mut self, now: i64) {
        if self.state == SessionState::WaitingForUser
            && !self.pkce.as_ref().is_some_and(|p| p.exchanging)
            && now >= self.expires_unix
        {
            let _ = self.finish(SessionState::Expired, Some("expired"));
        }
    }
}

pub(crate) struct AdminState {
    expected_accounts: std::collections::BTreeMap<String, String>,
    allowed_gids: Vec<u32>,
    accounts: HashMap<String, Option<Arc<Login>>>,
    io_timeout_seconds: u64,
    sessions: Mutex<HashMap<(String, String), LoginSession>>,
    starting: std::sync::Mutex<HashSet<String>>,
}

impl AdminState {
    pub(crate) fn new(
        config: &crate::AdminConfig,
        accounts: HashMap<String, Option<Arc<Login>>>,
        io_timeout_seconds: u64,
    ) -> Self {
        Self {
            expected_accounts: config.expected_accounts.clone(),
            allowed_gids: config.allowed_gids.clone(),
            accounts,
            io_timeout_seconds,
            sessions: Mutex::new(HashMap::new()),
            starting: std::sync::Mutex::new(HashSet::new()),
        }
    }

    async fn shutdown_all(&self) {
        let mut sessions = self.sessions.lock().await;
        for session in sessions.values_mut() {
            session.clear_secrets();
        }
    }
}

#[derive(Default, Deserialize)]
#[serde(deny_unknown_fields)]
struct StartLoginRequest {
    timeout_secs: Option<u64>,
    bootstrap: Option<bool>,
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct CompletePkceRequest {
    code: Token,
    #[serde(default)]
    state: Option<Token>,
}

/// Bind `/run/symbiotic-model/<family>/admin/admin.sock` with mode `0660` and directory group.
pub fn bind(process: &Gateway) -> Result<Option<UnixListener>, GatewayError> {
    let Some(admin) = &process.config().admin else {
        return Ok(None);
    };
    crate::server::bind_forwarder_path(&admin.socket_path).map(Some)
}

pub(crate) async fn serve_until(
    process: Gateway,
    listener: UnixListener,
    shutdown: impl std::future::Future<Output = Result<(), GatewayError>>,
) -> Result<(), GatewayError> {
    let state = process.admin_state().ok_or(GatewayError::InvalidRequest)?;
    let connections = Arc::new(Semaphore::new(MAX_ADMIN_CONNECTIONS));
    let mut handlers = tokio::task::JoinSet::new();
    // SAFETY: libc::geteuid() has no preconditions and always succeeds.
    let owner_uid = unsafe { libc::geteuid() };
    tokio::pin!(shutdown);
    loop {
        tokio::select! {
            biased;
            res = &mut shutdown => {
                state.shutdown_all().await;
                handlers.abort_all();
                while handlers.join_next().await.is_some() {}
                return res;
            }
            Some(res) = handlers.join_next(), if !handlers.is_empty() => {
                if res.is_err() {
                    state.shutdown_all().await;
                    return Err(GatewayError::StateUnavailable);
                }
            }
            accepted = async {
                let permit = connections
                    .clone()
                    .acquire_owned()
                    .await
                    .map_err(|_| GatewayError::StateUnavailable)?;
                listener
                    .accept()
                    .await
                    .map(|(stream, _)| (stream, permit))
                    .map_err(|_| GatewayError::StateUnavailable)
            } => {
                let (stream, permit) = accepted?;
                let conn_state = state.clone();
                handlers.spawn(async move {
                    let _permit = permit;
                    handle_connection(conn_state, stream, owner_uid).await;
                });
            }
        }
    }
}

pub(crate) fn peer_authorized(
    cred: tokio::net::unix::UCred,
    owner_uid: u32,
    allowed_gids: &[u32],
) -> bool {
    cred.uid() == owner_uid || allowed_gids.contains(&cred.gid())
}

async fn handle_connection(state: Arc<AdminState>, mut stream: UnixStream, owner_uid: u32) {
    let ok = stream
        .peer_cred()
        .is_ok_and(|c| peer_authorized(c, owner_uid, &state.allowed_gids));
    if !ok {
        let body =
            "{\"error\":{\"code\":\"admin_peer_refused\"},\"reason\":\"admin_peer_refused\"}";
        let _ = stream
            .write_all(format!("HTTP/1.1 403 Forbidden\r\nContent-Type: application/json\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{body}", body.len()).as_bytes())
            .await;
        let _ = stream.shutdown().await;
        return;
    }
    let timeout = Duration::from_secs(state.io_timeout_seconds.max(35));
    let service = service_fn(move |req| {
        let s = state.clone();
        async move { Ok::<_, hyper::Error>(dispatch_request(s, req).await) }
    });
    let _ = tokio::time::timeout(
        timeout,
        hyper::server::conn::http1::Builder::new()
            .keep_alive(false)
            .serve_connection(TokioIo::new(stream), service),
    )
    .await;
}

fn json_response(status: StatusCode, value: &serde_json::Value) -> AdminResponse {
    let fallback = || {
        let mut r = Response::new(Full::new(Bytes::from_static(
            b"{\"error\":{\"code\":\"internal_error\"},\"reason\":\"internal_error\"}",
        )));
        *r.status_mut() = StatusCode::INTERNAL_SERVER_ERROR;
        r
    };
    let Ok(bytes) = serde_json::to_vec(value) else {
        return fallback();
    };
    Response::builder()
        .status(status)
        .header(header::CONTENT_TYPE, "application/json")
        .header(header::CACHE_CONTROL, "no-store")
        .body(Full::new(Bytes::from(bytes)))
        .unwrap_or_else(|_| fallback())
}

fn view_res(
    status: StatusCode,
    code: Option<&str>,
    res: std::result::Result<serde_json::Value, ()>,
) -> AdminResponse {
    let Ok(v) = res else {
        return error_response(StatusCode::INTERNAL_SERVER_ERROR, "internal_error");
    };
    code.map_or_else(
        || json_response(status, &v),
        |c| err_json(status, c, Some(&v)),
    )
}

fn err_json(status: StatusCode, code: &str, session: Option<&serde_json::Value>) -> AdminResponse {
    let mut obj = serde_json::Map::new();
    obj.insert("error".into(), serde_json::json!({ "code": code }));
    obj.insert("reason".into(), serde_json::json!(code));
    if let Some(s) = session {
        obj.insert("session".into(), s.clone());
    }
    json_response(status, &serde_json::Value::Object(obj))
}

fn error_response(status: StatusCode, code: &str) -> AdminResponse {
    err_json(status, code, None)
}

fn decode_segment(raw: &str) -> Option<String> {
    if raw.is_empty() || raw.len() > 128 || raw.contains('%') || raw.contains('\\') {
        return None;
    }
    if raw
        .bytes()
        .all(|b| b.is_ascii_alphanumeric() || matches!(b, b'.' | b'_' | b'-'))
    {
        Some(raw.to_owned())
    } else {
        None
    }
}

async fn read_json_body<T: serde::de::DeserializeOwned>(
    req: Request<Incoming>,
    allow_empty: bool,
) -> std::result::Result<Option<T>, ApiErr> {
    let collected = Limited::new(req.into_body(), MAX_ADMIN_REQUEST_BYTES)
        .collect()
        .await
        .map_err(|_| (StatusCode::BAD_REQUEST, "invalid_request"))?
        .to_bytes();
    if collected.trim_ascii().is_empty() {
        return allow_empty
            .then_some(None)
            .ok_or((StatusCode::BAD_REQUEST, "invalid_request"));
    }
    serde_json::from_slice(&collected)
        .map(Some)
        .map_err(|_| (StatusCode::BAD_REQUEST, "invalid_request"))
}

async fn dispatch_request(state: Arc<AdminState>, req: Request<Incoming>) -> AdminResponse {
    if req.uri().query().is_some() {
        return error_response(StatusCode::BAD_REQUEST, "invalid_request");
    }
    let (method, path) = (req.method().clone(), req.uri().path().to_owned());
    let Some(rest) = path.strip_prefix("/v1/accounts/") else {
        return error_response(StatusCode::NOT_FOUND, "endpoint_unknown");
    };
    let parts: Vec<&str> = rest.split('/').collect();
    let Some(acct) = parts.first().copied().and_then(decode_segment) else {
        return error_response(StatusCode::BAD_REQUEST, "invalid_request");
    };
    match (method, &parts[1..]) {
        (Method::GET, []) => get_account_status(&state, &acct).await,
        (Method::POST, ["logins"]) => start_login(state, &acct, req).await,
        (Method::POST, ["logins", raw_id, "complete"]) => match decode_segment(raw_id) {
            Some(id) => complete_pkce_login(state, &acct, &id, req).await,
            None => error_response(StatusCode::BAD_REQUEST, "invalid_request"),
        },
        (m @ (Method::GET | Method::DELETE), ["logins", raw_id]) => match decode_segment(raw_id) {
            Some(id) => session_op(&state, &acct, &id, m == Method::DELETE).await,
            None => error_response(StatusCode::BAD_REQUEST, "invalid_request"),
        },
        _ => error_response(StatusCode::NOT_FOUND, "endpoint_unknown"),
    }
}

fn resolve_login_handle<'a>(
    state: &'a AdminState,
    account: &str,
) -> std::result::Result<&'a Arc<Login>, ApiErr> {
    match state.accounts.get(account) {
        None => Err((StatusCode::NOT_FOUND, "account_unknown")),
        Some(None) => Err((StatusCode::BAD_REQUEST, "login_not_supported")),
        Some(Some(login)) => Ok(login),
    }
}

async fn get_account_status(state: &AdminState, account: &str) -> AdminResponse {
    let expected = state.expected_accounts.get(account).map(String::as_str);
    match state.accounts.get(account) {
        None => error_response(StatusCode::NOT_FOUND, "account_unknown"),
        Some(None) => json_response(
            StatusCode::OK,
            &serde_json::json!({
                "account": account,
                "kind": "static",
                "login_state": "static",
                "logged_in": true,
                "pinned": true,
            }),
        ),
        Some(Some(login)) => match login.admin_account_status(expected).await {
            Ok(status) => {
                let Ok(mut val) = serde_json::to_value(&status) else {
                    return error_response(StatusCode::INTERNAL_SERVER_ERROR, "internal_error");
                };
                if let Some(obj) = val.as_object_mut() {
                    obj.insert("account".into(), serde_json::json!(account));
                    obj.insert("kind".into(), serde_json::json!("login"));
                }
                json_response(StatusCode::OK, &val)
            }
            Err(_) => error_response(StatusCode::SERVICE_UNAVAILABLE, "state_unavailable"),
        },
    }
}

struct StartGuard {
    starting: Arc<AdminState>,
    account: String,
}

impl Drop for StartGuard {
    fn drop(&mut self) {
        let mut guard = self
            .starting
            .starting
            .lock()
            .unwrap_or_else(|e| e.into_inner());
        guard.remove(&self.account);
    }
}

fn acquire_start_guard(state: &Arc<AdminState>, account: &str) -> Option<StartGuard> {
    let mut starting = state.starting.lock().unwrap_or_else(|e| e.into_inner());
    if !starting.insert(account.to_owned()) {
        return None;
    }
    Some(StartGuard {
        starting: state.clone(),
        account: account.to_owned(),
    })
}

fn now_unix() -> std::result::Result<i64, ApiErr> {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .ok()
        .and_then(|d| i64::try_from(d.as_secs()).ok())
        .ok_or((StatusCode::SERVICE_UNAVAILABLE, "state_unavailable"))
}

async fn check_account_capacity(
    state: &AdminState,
    account: &str,
    now: i64,
) -> std::result::Result<(), ApiErr> {
    let mut sessions = state.sessions.lock().await;
    for session in sessions.values_mut() {
        session.reconcile_expiry(now);
    }
    if sessions
        .values()
        .any(|s| s.account == account && s.state == SessionState::WaitingForUser)
    {
        return Err((StatusCode::CONFLICT, "login_in_progress"));
    }
    if sessions.len() >= MAX_ADMIN_SESSIONS {
        sessions.retain(|_, s| s.state == SessionState::WaitingForUser);
    }
    if sessions.len() >= MAX_ADMIN_SESSIONS {
        return Err((StatusCode::TOO_MANY_REQUESTS, "login_too_many_sessions"));
    }
    Ok(())
}

async fn start_login(
    state: Arc<AdminState>,
    account: &str,
    req: Request<Incoming>,
) -> AdminResponse {
    let login = match resolve_login_handle(&state, account) {
        Ok(l) => l.clone(),
        Err((st, code)) => return error_response(st, code),
    };
    let parsed: Option<StartLoginRequest> = match read_json_body(req, true).await {
        Ok(v) => v,
        Err((st, code)) => return error_response(st, code),
    };
    let body = parsed.unwrap_or(StartLoginRequest {
        timeout_secs: None,
        bootstrap: None,
    });
    if !state.expected_accounts.contains_key(account) && body.bootstrap != Some(true) {
        return error_response(StatusCode::CONFLICT, "account_unpinned");
    }
    let timeout_secs = body
        .timeout_secs
        .unwrap_or(DEFAULT_LOGIN_TIMEOUT_SECS)
        .clamp(1, 1800);
    let Some(_start_guard) = acquire_start_guard(&state, account) else {
        return error_response(StatusCode::CONFLICT, "login_in_progress");
    };
    let now = match now_unix() {
        Ok(n) => n,
        Err((st, code)) => return error_response(st, code),
    };
    if let Err((st, code)) = check_account_capacity(&state, account, now).await {
        return error_response(st, code);
    }
    let family = login.family();
    let login_id = uuid::Uuid::new_v4().to_string();

    if family == LoginFamily::AnthropicClaude {
        let verifier = random_pkce_token();
        let csrf_state = random_pkce_token();
        let challenge = base64::engine::general_purpose::URL_SAFE_NO_PAD
            .encode(Sha256::digest(verifier.as_bytes()));
        let Ok(authorize_url) = build_claude_authorize_url(family, &challenge, &csrf_state) else {
            return error_response(StatusCode::SERVICE_UNAVAILABLE, "state_unavailable");
        };
        let mut session = LoginSession::waiting(
            login_id.clone(),
            account,
            family,
            LoginFlow::PkceCode,
            now.saturating_add(timeout_secs as i64),
        );
        session.authorize_url = Some(authorize_url);
        session.pkce = Some(PkceSecret {
            code_verifier: verifier,
            state: csrf_state,
            exchanging: false,
        });
        let resp = view_res(StatusCode::CREATED, None, session.view());
        state
            .sessions
            .lock()
            .await
            .insert((account.to_owned(), login_id), session);
        return resp;
    }

    let started = match login.start_device_flow().await {
        Ok(s) => s,
        Err(OAuthError::NotSupported) => {
            return error_response(StatusCode::BAD_REQUEST, "login_not_supported");
        }
        Err(OAuthError::Unavailable) => {
            return error_response(StatusCode::BAD_GATEWAY, "oauth_start_failed");
        }
    };
    let expires_unix = now.saturating_add(timeout_secs.min(started.expires_in) as i64);
    let (cancel_tx, cancel_rx) = watch::channel(false);
    let mut session = LoginSession::waiting(
        login_id.clone(),
        account,
        family,
        LoginFlow::DeviceCode,
        expires_unix,
    );
    session.verification_uri = Some(started.verification_uri.clone());
    session.user_code = Some(started.user_code.clone());
    session.interval_seconds = Some(started.interval_seconds);
    session.cancel_tx = Some(cancel_tx);
    let resp = view_res(StatusCode::CREATED, None, session.view());
    state
        .sessions
        .lock()
        .await
        .insert((account.to_owned(), login_id.clone()), session);
    tokio::spawn(poll_device_session(
        state.clone(),
        login,
        account.to_owned(),
        login_id,
        started,
        expires_unix,
        cancel_rx,
    ));
    resp
}

async fn poll_device_session(
    state: Arc<AdminState>,
    login: Arc<Login>,
    account: String,
    login_id: String,
    started: DeviceAuthStart,
    expires_unix: i64,
    mut cancel_rx: watch::Receiver<bool>,
) {
    let mut interval_secs = started.interval_seconds;
    let outcome = loop {
        let wait_dur = if interval_secs == 0 {
            Duration::from_millis(10)
        } else {
            Duration::from_secs(interval_secs.clamp(1, 60))
        };
        tokio::select! {
            _ = tokio::time::sleep(wait_dur) => {}
            _ = cancel_rx.changed() => break None,
        }
        if *cancel_rx.borrow() {
            break None;
        }
        let Ok(now) = now_unix() else {
            break Some((SessionState::Refused, Some("state_unavailable"), None, None));
        };
        if now >= expires_unix {
            break Some((SessionState::Expired, Some("expired"), None, None));
        }
        match login.poll_device_flow(&started).await {
            Ok(DevicePollOutcome::Pending) => {}
            Ok(DevicePollOutcome::SlowDown) => {
                interval_secs = interval_secs.saturating_add(5).min(60);
            }
            Ok(DevicePollOutcome::Expired) => {
                break Some((SessionState::Expired, Some("expired"), None, None));
            }
            Ok(DevicePollOutcome::Refused(r)) => {
                break Some((SessionState::Refused, Some(r), None, None));
            }
            Ok(DevicePollOutcome::Complete(oauth_res)) => {
                let k = (account.clone(), login_id.clone());
                let active = state
                    .sessions
                    .lock()
                    .await
                    .get(&k)
                    .is_some_and(|s| s.state == SessionState::WaitingForUser);
                if *cancel_rx.borrow() || !active {
                    break None;
                }
                if !matches!(now_unix(), Ok(n) if n < expires_unix) {
                    break Some((SessionState::Expired, Some("expired"), None, None));
                }
                let expected = state.expected_accounts.get(&account).map(String::as_str);
                break Some(match login.install_from_admin(oauth_res, expected).await {
                    Ok((imp, id)) => (SessionState::Imported, None, Some(imp), Some(id)),
                    Err(AdminInstallError::AccountMismatch) => {
                        (SessionState::Refused, Some("account_mismatch"), None, None)
                    }
                    Err(AdminInstallError::Unavailable) => (
                        SessionState::Refused,
                        Some("store_install_failed"),
                        None,
                        None,
                    ),
                });
            }
            Err(_) => {
                break Some((
                    SessionState::Refused,
                    Some("oauth_exchange_failed"),
                    None,
                    None,
                ));
            }
        }
    };
    if let Some((st, reason, imp, id)) = outcome {
        let _ = finish_session(&state, &(account, login_id), st, reason, imp, id).await;
    }
}

async fn finish_session(
    state: &AdminState,
    key: &(String, String),
    final_state: SessionState,
    reason: Option<&str>,
    imported_unix: Option<i64>,
    identity: Option<RedactedIdentity>,
) -> std::result::Result<serde_json::Value, StatusCode> {
    let mut sessions = state.sessions.lock().await;
    let Some(s) = sessions
        .get_mut(key)
        .filter(|s| s.state == SessionState::WaitingForUser)
    else {
        return Err(StatusCode::CONFLICT);
    };
    if imported_unix.is_some() {
        (s.imported_unix, s.identity) = (imported_unix, identity);
    }
    s.finish(final_state, reason)
        .map_err(|_| StatusCode::INTERNAL_SERVER_ERROR)
}

async fn fail_session_response(
    state: &AdminState,
    key: &(String, String),
    status: StatusCode,
    code: &str,
) -> AdminResponse {
    let st = if code == "expired" {
        SessionState::Expired
    } else {
        SessionState::Refused
    };
    match finish_session(state, key, st, Some(code), None, None).await {
        Ok(v) => err_json(status, code, Some(&v)),
        Err(StatusCode::CONFLICT) => error_response(StatusCode::CONFLICT, "login_finished"),
        Err(_) => error_response(StatusCode::INTERNAL_SERVER_ERROR, "internal_error"),
    }
}

struct ExchangeGuard(Option<(Arc<AdminState>, (String, String))>);
impl Drop for ExchangeGuard {
    fn drop(&mut self) {
        let Some((state, key)) = self.0.take() else {
            return;
        };
        tokio::spawn(async move {
            if let Some(s) = state.sessions.lock().await.get_mut(&key) {
                if let Some(p) = s.pkce.as_mut() {
                    p.exchanging = false;
                }
                if let Ok(now) = now_unix() {
                    s.reconcile_expiry(now);
                }
            }
        });
    }
}

async fn complete_pkce_login(
    state: Arc<AdminState>,
    account: &str,
    login_id: &str,
    req: Request<Incoming>,
) -> AdminResponse {
    let login = match resolve_login_handle(&state, account) {
        Ok(l) => l.clone(),
        Err((st, code)) => return error_response(st, code),
    };
    let Ok(Some(parsed)) = read_json_body::<CompletePkceRequest>(req, false).await else {
        return error_response(StatusCode::BAD_REQUEST, "invalid_request");
    };
    let Some((auth_code, supplied_state)) =
        split_pkce_submission(parsed.code.0, parsed.state.map(|t| t.0))
    else {
        return error_response(StatusCode::BAD_REQUEST, "invalid_request");
    };
    let now = match now_unix() {
        Ok(n) => n,
        Err((st, code)) => return error_response(st, code),
    };
    let key = (account.to_owned(), login_id.to_owned());
    let (verifier, expected_state, expires_unix) = {
        let mut sessions = state.sessions.lock().await;
        let Some(session) = sessions.get_mut(&key) else {
            return error_response(StatusCode::NOT_FOUND, "login_not_found");
        };
        if session.flow != LoginFlow::PkceCode {
            return error_response(StatusCode::BAD_REQUEST, "login_not_supported");
        }
        session.reconcile_expiry(now);
        if session.state != SessionState::WaitingForUser {
            return view_res(StatusCode::CONFLICT, Some("login_finished"), session.view());
        }
        let Some(pkce) = session.pkce.as_mut().filter(|p| !p.exchanging) else {
            return error_response(StatusCode::CONFLICT, "login_in_progress");
        };
        if !constant_time_eq(supplied_state.as_str(), pkce.state.as_str()) {
            return view_res(
                StatusCode::BAD_REQUEST,
                Some("state_mismatch"),
                session.finish(SessionState::Refused, Some("state_mismatch")),
            );
        }
        pkce.exchanging = true;
        (
            SecretValue::new(pkce.code_verifier.as_str().to_owned()),
            SecretValue::new(pkce.state.as_str().to_owned()),
            session.expires_unix,
        )
    };
    let mut guard = ExchangeGuard(Some((state.clone(), key.clone())));
    let exchanged = login
        .exchange_pkce_code(&auth_code, &expected_state, &verifier, CLAUDE_REDIRECT_URI)
        .await;
    drop((verifier, expected_state, auth_code, supplied_state));

    let Ok(oauth_res) = exchanged else {
        guard.0 = None;
        return fail_session_response(
            &state,
            &key,
            StatusCode::BAD_GATEWAY,
            "oauth_exchange_failed",
        )
        .await;
    };
    if !matches!(now_unix(), Ok(n) if n < expires_unix) {
        guard.0 = None;
        return fail_session_response(&state, &key, StatusCode::CONFLICT, "expired").await;
    }
    let expected = state.expected_accounts.get(account).map(String::as_str);
    let res = login.install_from_admin(oauth_res, expected).await;
    guard.0 = None;
    match res {
        Ok((imported_unix, identity)) => {
            let f = finish_session(
                &state,
                &key,
                SessionState::Imported,
                None,
                Some(imported_unix),
                Some(identity),
            )
            .await;
            view_res(StatusCode::OK, None, f.map_err(|_| ()))
        }
        Err(AdminInstallError::AccountMismatch) => {
            fail_session_response(&state, &key, StatusCode::CONFLICT, "account_mismatch").await
        }
        Err(AdminInstallError::Unavailable) => {
            fail_session_response(
                &state,
                &key,
                StatusCode::SERVICE_UNAVAILABLE,
                "store_install_failed",
            )
            .await
        }
    }
}

async fn session_op(
    state: &AdminState,
    account: &str,
    login_id: &str,
    cancel: bool,
) -> AdminResponse {
    if let Err((st, code)) = resolve_login_handle(state, account) {
        return error_response(st, code);
    }
    let now = match now_unix() {
        Ok(n) => n,
        Err((st, code)) => return error_response(st, code),
    };
    let key = (account.to_owned(), login_id.to_owned());
    let mut sessions = state.sessions.lock().await;
    let Some(session) = sessions.get_mut(&key) else {
        return error_response(StatusCode::NOT_FOUND, "login_not_found");
    };
    session.reconcile_expiry(now);
    if !cancel {
        return view_res(StatusCode::OK, None, session.view());
    }
    if session.pkce.as_ref().is_some_and(|p| p.exchanging) {
        return error_response(StatusCode::CONFLICT, "login_in_progress");
    }
    if session.state != SessionState::WaitingForUser {
        return view_res(StatusCode::CONFLICT, Some("login_finished"), session.view());
    }
    view_res(
        StatusCode::OK,
        None,
        session.finish(SessionState::Cancelled, Some("cancelled_by_operator")),
    )
}

fn random_pkce_token() -> SecretValue<String> {
    let mut raw = [0u8; 32];
    let a = uuid::Uuid::new_v4();
    let b = uuid::Uuid::new_v4();
    raw[..16].copy_from_slice(a.as_bytes());
    raw[16..].copy_from_slice(b.as_bytes());
    SecretValue::new(base64::engine::general_purpose::URL_SAFE_NO_PAD.encode(raw))
}

fn build_claude_authorize_url(
    family: LoginFamily,
    code_challenge: &str,
    state: &SecretValue<String>,
) -> Result<String, GatewayError> {
    let mut url = Url::parse(CLAUDE_AUTHORIZE_URL).map_err(|_| GatewayError::StateUnavailable)?;
    {
        let mut q = url.query_pairs_mut();
        q.append_pair("code", "true")
            .append_pair("client_id", family.client_id())
            .append_pair("response_type", "code")
            .append_pair("redirect_uri", CLAUDE_REDIRECT_URI)
            .append_pair("scope", CLAUDE_SCOPES)
            .append_pair("code_challenge", code_challenge)
            .append_pair("code_challenge_method", "S256")
            .append_pair("state", state.as_str());
    }
    Ok(String::from(url))
}

fn split_pkce_submission(
    code: SecretValue<String>,
    state: Option<SecretValue<String>>,
) -> Option<(SecretValue<String>, SecretValue<String>)> {
    let trimmed = code.trim();
    if let Some((raw_code, frag_state)) = trimmed.split_once('#') {
        let raw_code = raw_code.trim();
        let frag_state = frag_state.trim();
        if raw_code.is_empty() || frag_state.is_empty() {
            return None;
        }
        if let Some(ref explicit) = state {
            let exp_trim = explicit.trim();
            if !exp_trim.is_empty() && !constant_time_eq(exp_trim, frag_state) {
                return None;
            }
        }
        return Some((
            SecretValue::new(raw_code.to_owned()),
            SecretValue::new(frag_state.to_owned()),
        ));
    }
    let exp = state?;
    let exp_trim = exp.trim();
    if trimmed.is_empty() || exp_trim.is_empty() {
        return None;
    }
    Some((
        SecretValue::new(trimmed.to_owned()),
        SecretValue::new(exp_trim.to_owned()),
    ))
}

#[cfg(test)]
#[path = "admin_tests.rs"]
mod tests;

#[cfg(test)]
#[path = "admin_tests_policy.rs"]
mod policy_tests;
