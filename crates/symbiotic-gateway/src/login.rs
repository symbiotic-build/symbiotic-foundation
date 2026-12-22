//! One process owns a subscription store and durably fences token rotation.
//!
//! Ordering: fence sync and parent sync precede exchange; store sync, atomic
//! installation and parent sync precede fence clear. Cancellation leaves the
//! fence set. Only a successful install or explicit import clears it.
use crate::GatewayError;
use crate::secrets::{LoginFamily, read_private_file};
use base64::Engine;
use reqwest::{
    Client, Url,
    header::{AUTHORIZATION, HeaderMap, HeaderValue},
};
use serde::{Deserialize, Deserializer, Serialize, Serializer};
use sha2::{Digest, Sha256};
use std::{
    fs::{self, File, OpenOptions},
    io::{Seek, SeekFrom, Write},
    os::{
        fd::AsRawFd,
        unix::fs::{MetadataExt, OpenOptionsExt},
    },
    path::{Path, PathBuf},
    time::{Duration, SystemTime, UNIX_EPOCH},
};
use symbiotic_ai_runtime::model::SecretValue;
use tokio::sync::Mutex;

const CODEX_CLIENT: &str = "app_EMoamEEZ73f0CkXaXp7hrann";
const GROK_CLIENT: &str = "b1a00492-073a-47ea-816f-4c329264a828";
const KIMI_CLIENT: &str = "17e5f671-d194-4dfb-9706-5516cb48c098";
const CLAUDE_CLIENT: &str = "9d1c250a-e61b-44d9-88ed-5944d1962f5e";
const RENEWAL_WINDOW_SECS: u64 = 300;
const UNAVAILABLE: GatewayError = GatewayError::CredentialUnavailable;
type Result<T> = std::result::Result<T, GatewayError>;

impl LoginFamily {
    fn issuer(self) -> &'static str {
        match self {
            Self::ChatgptCodex => "https://auth.openai.com",
            Self::XaiGrok => "https://auth.x.ai",
            Self::KimiCode => "https://auth.kimi.com",
            Self::AnthropicClaude => "https://console.anthropic.com",
        }
    }
    pub(crate) fn client_id(self) -> &'static str {
        match self {
            Self::ChatgptCodex => CODEX_CLIENT,
            Self::XaiGrok => GROK_CLIENT,
            Self::KimiCode => KIMI_CLIENT,
            Self::AnthropicClaude => CLAUDE_CLIENT,
        }
    }
}

// Deliberately no Debug, including on the store and handle. Serde is private
// to the durable store and the provider exchange. Every owned token zeroizes.
#[derive(Clone)]
pub(crate) struct Token(pub(crate) SecretValue<String>);
impl Serialize for Token {
    fn serialize<S: Serializer>(&self, serializer: S) -> std::result::Result<S::Ok, S::Error> {
        serializer.serialize_str(&self.0)
    }
}
impl<'de> Deserialize<'de> for Token {
    fn deserialize<D: Deserializer<'de>>(deserializer: D) -> std::result::Result<Self, D::Error> {
        String::deserialize(deserializer).map(|text| Self(SecretValue::new(text)))
    }
}
impl Token {
    fn text(&self) -> &str {
        &self.0
    }
}

#[derive(Clone, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
struct Store {
    version: u32,
    family: LoginFamily,
    issuer: String,
    client_id: String,
    access_token: Token,
    refresh_token: Token,
    id_token: Option<Token>,
    account_id: Option<Token>,
    principal_type: Option<Token>,
    principal_id: Option<Token>,
    expires_at: u64,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    email_redacted: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    plan_tier: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    imported_unix: Option<i64>,
}
impl Store {
    fn validate(&self, family: LoginFamily) -> Result<()> {
        if self.version != 1
            || self.family != family
            || self.issuer != family.issuer()
            || self.client_id != family.client_id()
            || !valid_text(self.access_token.text())
            || !valid_text(self.refresh_token.text())
            || self.expires_at == 0
            || self
                .id_token
                .as_ref()
                .is_some_and(|v| !valid_text(v.text()))
            || self
                .account_id
                .as_ref()
                .is_some_and(|v| !valid_text(v.text()))
            || (family == LoginFamily::ChatgptCodex && self.account_id.is_none())
        {
            return Err(UNAVAILABLE);
        }
        self.headers()?;
        Ok(())
    }
    fn headers(&self) -> Result<HeaderMap> {
        let mut headers = HeaderMap::new();
        let authorization = SecretValue::new(format!("Bearer {}", self.access_token.text()));
        let mut value = HeaderValue::from_str(&authorization).map_err(|_| UNAVAILABLE)?;
        value.set_sensitive(true);
        headers.insert(AUTHORIZATION, value);
        match self.family {
            LoginFamily::ChatgptCodex => {
                let account = self.account_id.as_ref().ok_or(UNAVAILABLE)?;
                let mut value = HeaderValue::from_str(account.text()).map_err(|_| UNAVAILABLE)?;
                value.set_sensitive(true);
                headers.insert("chatgpt-account-id", value);
                headers.insert("originator", HeaderValue::from_static("codex_cli_rs"));
            }
            LoginFamily::XaiGrok => {
                headers.insert("x-xai-token-auth", HeaderValue::from_static("xai-grok-cli"));
            }
            LoginFamily::KimiCode | LoginFamily::AnthropicClaude => {}
        }
        Ok(headers)
    }
    fn remember(&self, history: &mut SecretValue<Vec<String>>) {
        for token in [
            Some(&self.access_token),
            Some(&self.refresh_token),
            self.id_token.as_ref(),
            self.account_id.as_ref(),
            self.principal_id.as_ref(),
        ]
        .into_iter()
        .flatten()
        {
            if !token.text().is_empty() && !history.iter().any(|old| old == token.text()) {
                history.push(token.text().to_owned());
            }
        }
    }

    fn raw_identity(&self) -> Option<&str> {
        self.account_id
            .as_ref()
            .or(self.principal_id.as_ref())
            .map(Token::text)
            .filter(|s| !s.is_empty())
    }

    fn redacted_identity(&self) -> RedactedIdentity {
        let meta = extract_jwt_identity(self.id_token.as_ref(), &self.access_token);
        let raw_id = self.raw_identity().map(str::to_owned).or(meta.account_id);
        RedactedIdentity {
            account_redacted: raw_id.as_deref().map(redact_identifier),
            identity_digest: raw_id.as_deref().map(identity_digest),
            email_redacted: self.email_redacted.clone().or(meta.email_redacted),
            plan_tier: self.plan_tier.clone().or(meta.plan_tier),
            expires_unix: (self.expires_at > 0).then_some(self.expires_at),
        }
    }
}

struct JwtIdentityMeta {
    account_id: Option<String>,
    email_redacted: Option<String>,
    plan_tier: Option<String>,
}

fn extract_jwt_identity(id_token: Option<&Token>, access_token: &Token) -> JwtIdentityMeta {
    let claim_src = id_token
        .map(Token::text)
        .and_then(jwt_claims::<serde_json::Value>)
        .or_else(|| jwt_claims::<serde_json::Value>(access_token.text()));
    let account_id = claim_src.as_ref().and_then(|c| {
        c.get("https://api.openai.com/auth")
            .and_then(|a| a.get("chatgpt_account_id"))
            .and_then(|v| v.as_str())
            .or_else(|| c.get("account_id").and_then(|v| v.as_str()))
            .or_else(|| c.get("sub").and_then(|v| v.as_str()))
            .filter(|s| !s.is_empty())
            .map(str::to_owned)
    });
    let email_redacted = claim_src
        .as_ref()
        .and_then(|c| c.get("email").and_then(|v| v.as_str()))
        .filter(|s| !s.is_empty())
        .map(redact_email);
    let plan_tier = claim_src.as_ref().and_then(|c| {
        c.get("https://api.openai.com/auth")
            .and_then(|a| a.get("chatgpt_plan_type"))
            .and_then(|v| v.as_str())
            .or_else(|| c.get("plan_tier").and_then(|v| v.as_str()))
            .filter(|s| !s.is_empty())
            .map(str::to_owned)
    });
    JwtIdentityMeta {
        account_id,
        email_redacted,
        plan_tier,
    }
}

/// Non-secret redacted account identity returned over `admin.sock`.
#[derive(Clone, Debug, Default, PartialEq, Eq, Serialize)]
pub(crate) struct RedactedIdentity {
    #[serde(skip_serializing_if = "Option::is_none")]
    pub account_redacted: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub identity_digest: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub email_redacted: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub plan_tier: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub expires_unix: Option<u64>,
}

/// Standalone non-secret account metadata returned by `GET /v1/accounts/{account}`.
#[derive(Clone, Debug, Serialize)]
pub(crate) struct AdminAccountStatus {
    pub family: LoginFamily,
    pub login_state: LoginHealth,
    pub logged_in: bool,
    pub pinned: bool,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub expected_account_redacted: Option<String>,
    #[serde(flatten)]
    pub identity: RedactedIdentity,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub imported_unix: Option<i64>,
}

fn snapshot_of(store: Option<&Store>) -> (bool, RedactedIdentity, Option<i64>) {
    (
        store.is_some(),
        store.map(Store::redacted_identity).unwrap_or_default(),
        store.and_then(|s| s.imported_unix),
    )
}

/// Redact an identifier cleanly without retaining inner characters.
pub(crate) fn redact_identifier(raw: &str) -> String {
    let chars: Vec<char> = raw.chars().collect();
    if chars.len() <= 8 {
        "***".into()
    } else {
        let prefix: String = chars[..4].iter().collect();
        let suffix: String = chars[chars.len() - 4..].iter().collect();
        format!("{prefix}...{suffix}")
    }
}

/// Stable non-secret 64-bit truncated SHA-256 identity digest (`sha256:<16hex>`).
pub(crate) fn identity_digest(raw: &str) -> String {
    let digest = Sha256::digest(raw.as_bytes());
    let mut head = [0u8; 8];
    head.copy_from_slice(&digest[..8]);
    format!("sha256:{:016x}", u64::from_be_bytes(head))
}

/// Redact an email address (`local@domain` -> `l***@domain`).
pub(crate) fn redact_email(raw: &str) -> String {
    let Some((local, domain)) = raw.split_once('@') else {
        return redact_identifier(raw);
    };
    let mut chars = local.chars();
    match chars.next() {
        Some(first) if chars.next().is_some() => format!("{first}***@{domain}"),
        _ => format!("***@{domain}"),
    }
}

/// Non-secret login state for a later health route.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize)]
#[serde(rename_all = "snake_case")]
pub enum LoginHealth {
    /// Token remains valid for more than 300 seconds (Grok/Claude) or two days (Codex/Kimi).
    Ok,
    /// Token expires within 300 seconds (Grok/Claude) or two days (Codex/Kimi).
    Expiring,
    /// A safe-to-retry exchange failed, or a retried request got another 401.
    RenewalFailed,
    /// A rotation may have happened; explicit login/import is required.
    LoginRequired,
}

struct State {
    store: Option<Store>,
    failure: Option<LoginHealth>,
    generation: u64,
    retry_renewal: bool,
}

/// A request's headers and its one permitted 401 retry. Does not implement Debug.
/// Keep this value until the upstream request finishes. Start a new one per request.
pub struct LoginRequest {
    headers: HeaderMap,
    generation: u64,
    retried: bool,
}
impl LoginRequest {
    /// Whether this request already used its one 401-triggered renewal.
    pub(crate) fn retried(&self) -> bool {
        self.retried
    }

    /// Credential headers to inject, with sensitive values hidden by HeaderMap Debug.
    pub fn headers(&self) -> &HeaderMap {
        &self.headers
    }
}

/// Lifetime-exclusive owner of one login store. No other process may import it.
pub struct Login {
    family: LoginFamily,
    path: PathBuf,
    max_secret_bytes: usize,
    _lock: crate::ProcessLock,
    fence: File,
    state: Mutex<State>,
    http: Http,
    renewing: std::sync::atomic::AtomicBool,
    history_state: tokio::sync::watch::Sender<SecretValue<Vec<String>>>,
    health_state: tokio::sync::watch::Sender<(Option<LoginHealth>, u64, bool)>,
    admin_snapshot: tokio::sync::watch::Sender<(bool, RedactedIdentity, Option<i64>)>,
    pub(crate) notifications: std::sync::Arc<tokio::sync::Notify>,
    #[cfg(test)]
    fail_install: std::sync::atomic::AtomicBool,
}
impl Login {
    // Start once per store owner. Keep only a weak reference while waiting so
    // dropping the service releases its login's lifetime lock.
    pub(crate) fn start_proactive_renewal(self: &std::sync::Arc<Self>) -> Result<()> {
        if self.family != LoginFamily::XaiGrok {
            return Ok(());
        }
        let runtime =
            tokio::runtime::Handle::try_current().map_err(|_| GatewayError::StateUnavailable)?;
        let login = std::sync::Arc::downgrade(self);
        let mut health = self.health_state.subscribe();
        runtime.spawn(async move {
            loop {
                let (failure, expires_at, retry_renewal) = *health.borrow_and_update();
                let delay = match failure {
                    Some(LoginHealth::RenewalFailed) if retry_renewal => Duration::from_secs(60),
                    Some(_) => {
                        if health.changed().await.is_err() {
                            return;
                        }
                        continue;
                    }
                    None => {
                        let Ok(at) = now() else {
                            tracing::warn!(
                                "Grok proactive renewal stopped: system clock unavailable"
                            );
                            return;
                        };
                        Duration::from_secs(
                            expires_at
                                .saturating_sub(RENEWAL_WINDOW_SECS)
                                .saturating_sub(at),
                        )
                    }
                };
                tokio::select! {
                    _ = tokio::time::sleep(delay) => {}
                    changed = health.changed() => {
                        if changed.is_err() {
                            return;
                        }
                        continue;
                    }
                }
                let Some(login) = login.upgrade() else {
                    return;
                };
                let mut state = login.state.lock().await;
                // Renewal publishes LoginRequired while an exchange is in flight.
                // Inspect only its settled result under the mutex before stopping.
                if login.renew(&mut state, false).await.is_err()
                    && !(state.failure == Some(LoginHealth::RenewalFailed) && state.retry_renewal)
                {
                    return;
                }
            }
        });
        Ok(())
    }

    /// Open a protected, bounded store and take its nonblocking lifetime lock.
    /// A set renewal fence opens in `login_required` and never exchanges a token.
    pub fn open(path: &Path, family: LoginFamily, max_secret_bytes: usize) -> Result<Self> {
        Self::open_with_proxy(path, family, max_secret_bytes, None)
    }

    pub(crate) fn open_with_proxy(
        path: &Path,
        family: LoginFamily,
        max_secret_bytes: usize,
        proxy: Option<&str>,
    ) -> Result<Self> {
        Self::open_optional_with_proxy(path, family, max_secret_bytes, proxy, false)
    }

    pub(crate) fn open_optional_with_proxy(
        path: &Path,
        family: LoginFamily,
        max_secret_bytes: usize,
        proxy: Option<&str>,
        allow_missing: bool,
    ) -> Result<Self> {
        crate::process_security::require_protection().map_err(|_| UNAVAILABLE)?;
        if max_secret_bytes == 0 {
            return Err(UNAVAILABLE);
        }
        let lock = lock(path)?;
        let fence = private_file(&sibling(path, ".renewal"))?;
        let missing = match fs::symlink_metadata(path) {
            Ok(_) => false,
            Err(error) if error.kind() == std::io::ErrorKind::NotFound && allow_missing => true,
            Err(_) => return Err(UNAVAILABLE),
        };
        let (store, failure, expires_at) = if missing {
            (None, Some(LoginHealth::LoginRequired), 0)
        } else {
            let bytes = read_private_file(path, max_secret_bytes)?;
            let mut store: Store = serde_json::from_slice(&bytes).map_err(|_| UNAVAILABLE)?;
            store.validate(family)?;
            if store.imported_unix.is_none()
                && let Ok(meta) = fs::symlink_metadata(path)
                && let Ok(mtime) = meta.modified()
                && let Ok(dur) = mtime.duration_since(UNIX_EPOCH)
            {
                store.imported_unix = i64::try_from(dur.as_secs()).ok();
            }
            let failure = if fence.metadata().map_err(|_| UNAVAILABLE)?.len() != 0 {
                Some(LoginHealth::LoginRequired)
            } else {
                None
            };
            let expires_at = store.expires_at;
            (Some(store), failure, expires_at)
        };
        let mut history = SecretValue::new(Vec::new());
        if let Some(store) = &store {
            store.remember(&mut history);
        }
        let admin_snapshot = tokio::sync::watch::channel(snapshot_of(store.as_ref())).0;
        let health_state = tokio::sync::watch::channel((failure, expires_at, false)).0;
        Ok(Self {
            family,
            renewing: std::sync::atomic::AtomicBool::new(false),
            history_state: tokio::sync::watch::channel(history).0,
            health_state,
            admin_snapshot,
            notifications: Default::default(),
            path: path.into(),
            max_secret_bytes,
            _lock: lock,
            fence,
            state: Mutex::new(State {
                store,
                failure,
                generation: 0,
                retry_renewal: false,
            }),
            http: Http::new(proxy)?,
            #[cfg(test)]
            fail_install: std::sync::atomic::AtomicBool::new(false),
        })
    }

    #[cfg(test)]
    pub(crate) fn test_transport(&self, base: &str, timeout: Duration) {
        let client = Client::builder()
            .no_proxy()
            .redirect(reqwest::redirect::Policy::none())
            .retry(reqwest::retry::never())
            .timeout(timeout)
            .build()
            .expect("fixture client");
        if let Ok(mut guard) = self.http.test_override.write() {
            *guard = Some((Some(client), base.into()));
        }
    }

    #[cfg(test)]
    fn set_test_wire_base_only(&self, base: &str) {
        if let Ok(mut guard) = self.http.test_override.write() {
            let prev_client = guard.as_ref().and_then(|(c, _)| c.clone());
            *guard = Some((prev_client, base.into()));
        }
    }

    // Safe pre-send failures may renew again; uncertain/terminal failures refuse.
    pub(crate) async fn usable(&self) -> Result<()> {
        let (failure, _, retry_renewal) = *self.health_state.borrow();
        let renewing = self.renewing.load(std::sync::atomic::Ordering::Acquire);
        let fenced = self.fence.metadata().map_err(|_| UNAVAILABLE)?.len() != 0;
        if !renewing
            && (fenced
                || failure == Some(LoginHealth::LoginRequired)
                || (failure == Some(LoginHealth::RenewalFailed) && !retry_renewal))
        {
            return Err(UNAVAILABLE);
        }
        Ok(())
    }

    /// Report non-secret state and token expiry as Unix seconds, without renewal.
    pub async fn health(&self) -> Result<(LoginHealth, u64)> {
        let (failure, expires_at, _) = *self.health_state.borrow();
        let renewing = self.renewing.load(std::sync::atomic::Ordering::Acquire);
        let fenced = self.fence.metadata().map_err(|_| UNAVAILABLE)?.len() != 0;
        let failure = if renewing { None } else { failure };
        let expiry_window = if matches!(
            self.family,
            LoginFamily::XaiGrok | LoginFamily::AnthropicClaude
        ) {
            RENEWAL_WINDOW_SECS
        } else {
            2 * 24 * 60 * 60
        };
        let health = failure.unwrap_or(if fenced && !renewing {
            LoginHealth::LoginRequired
        } else if expires_at <= now()?.saturating_add(expiry_window) {
            LoginHealth::Expiring
        } else {
            LoginHealth::Ok
        });
        Ok((health, expires_at))
    }

    pub(crate) fn family(&self) -> LoginFamily {
        self.family
    }

    fn publish(&self, state: &State) {
        self.health_state.send_replace((
            state.failure,
            state.store.as_ref().map_or(0, |s| s.expires_at),
            state.retry_renewal,
        ));
        self.admin_snapshot
            .send_replace(snapshot_of(state.store.as_ref()));
        self.notifications.notify_one();
    }

    /// Return current non-secret redacted account metadata (no secrets) without awaiting renewal.
    pub(crate) async fn admin_account_status(
        &self,
        expected_account: Option<&str>,
    ) -> Result<AdminAccountStatus> {
        let (health, _) = self.health().await?;
        let (has_store, identity, imported_unix) = self.admin_snapshot.borrow().clone();
        Ok(AdminAccountStatus {
            family: self.family,
            login_state: health,
            logged_in: has_store && matches!(health, LoginHealth::Ok | LoginHealth::Expiring),
            pinned: expected_account.is_some(),
            expected_account_redacted: expected_account.map(redact_identifier),
            identity,
            imported_unix,
        })
    }

    pub(crate) async fn start_device_flow(
        &self,
    ) -> std::result::Result<DeviceAuthStart, OAuthError> {
        self.http
            .start_device_flow(self.family, self.max_secret_bytes)
            .await
    }

    pub(crate) async fn poll_device_flow(
        &self,
        started: &DeviceAuthStart,
    ) -> std::result::Result<DevicePollOutcome, OAuthError> {
        self.http
            .poll_device_flow(self.family, started, self.max_secret_bytes)
            .await
    }

    pub(crate) async fn exchange_pkce_code(
        &self,
        code: &SecretValue<String>,
        state: &SecretValue<String>,
        code_verifier: &SecretValue<String>,
        redirect_uri: &str,
    ) -> std::result::Result<OAuthLoginResult, OAuthError> {
        self.http
            .exchange_pkce_code(
                self.family,
                code,
                state,
                code_verifier,
                redirect_uri,
                self.max_secret_bytes,
            )
            .await
    }

    /// Atomically install an interactive OAuth login result under the store lock.
    /// When `expected_account` is set, verifies identity BEFORE mutating disk/fence/state.
    pub(crate) async fn install_from_admin(
        &self,
        result: OAuthLoginResult,
        expected_account: Option<&str>,
    ) -> std::result::Result<(i64, RedactedIdentity), AdminInstallError> {
        let imported_at = now().map_err(|_| AdminInstallError::Unavailable)?;
        let imported_unix =
            i64::try_from(imported_at).map_err(|_| AdminInstallError::Unavailable)?;
        let store = result.into_store(self.family, imported_at, imported_unix)?;
        store
            .validate(self.family)
            .map_err(|_| AdminInstallError::Unavailable)?;
        if let Some(expected) = expected_account {
            let candidate = store
                .raw_identity()
                .ok_or(AdminInstallError::AccountMismatch)?;
            if !constant_time_eq(candidate, expected)
                && !constant_time_eq(&identity_digest(candidate), expected)
            {
                return Err(AdminInstallError::AccountMismatch);
            }
        }
        let identity = store.redacted_identity();
        let mut state = self.state.lock().await;
        self.history_state
            .send_modify(|history| store.remember(history));
        set_fence(&self.fence, &self.path, true).map_err(|_| AdminInstallError::Unavailable)?;
        install(&self.path, &store, true, self.max_secret_bytes)
            .map_err(|_| AdminInstallError::Unavailable)?;
        set_fence(&self.fence, &self.path, false).map_err(|_| AdminInstallError::Unavailable)?;
        state.store = Some(store);
        state.failure = None;
        state.retry_renewal = false;
        state.generation = state
            .generation
            .checked_add(1)
            .ok_or(AdminInstallError::Unavailable)?;
        self.publish(&state);
        Ok((imported_unix, identity))
    }

    /// Renew within 300 seconds of expiry and return this request's injected headers.
    pub async fn request(&self) -> Result<LoginRequest> {
        let mut state = self.state.lock().await;
        self.renew(&mut state, false).await?;
        let store = state.store.as_ref().ok_or(UNAVAILABLE)?;
        Ok(LoginRequest {
            headers: store.headers()?,
            generation: state.generation,
            retried: false,
        })
    }

    /// After 401, renew once and update this request's headers. A second 401
    /// reports `renewal_failed` without exchanging again. Concurrent stale 401s
    /// adopt the in-process renewal already completed for their generation.
    pub async fn after_unauthorized(&self, request: &mut LoginRequest) -> Result<()> {
        let mut state = self.state.lock().await;
        if request.retried {
            // A terminal authentication failure requires import, including after
            // restart. Reuse the existing durable refusal fence, not another store.
            state.failure = Some(LoginHealth::RenewalFailed);
            state.retry_renewal = false;
            self.publish(&state);
            // Refuse in-process admission even if the durable fence cannot be
            // written. Persistence errors must never leave a rejected login usable.
            set_fence(&self.fence, &self.path, true)?;
            return Err(UNAVAILABLE);
        }
        request.retried = true;
        self.check_fence(&mut state)?;
        if request.generation == state.generation {
            self.renew(&mut state, true).await?;
        }
        if state.failure.is_some() {
            return Err(UNAVAILABLE);
        }
        let store = state.store.as_ref().ok_or(UNAVAILABLE)?;
        request.headers = store.headers()?;
        request.generation = state.generation;
        Ok(())
    }

    /// Update a waiting request after cooldown without granting another 401 retry.
    pub(crate) async fn refresh_request(&self, request: &mut LoginRequest) -> Result<()> {
        let mut state = self.state.lock().await;
        self.renew(&mut state, false).await?;
        let store = state.store.as_ref().ok_or(UNAVAILABLE)?;
        request.headers = store.headers()?;
        request.generation = state.generation;
        Ok(())
    }

    /// Every credential value held during this handle's lifetime, including rotations.
    /// The caller owns a zeroizing snapshot for response-header checks.
    pub async fn held_secrets(&self) -> SecretValue<Vec<String>> {
        self.history_state.borrow().clone()
    }

    fn check_fence(&self, state: &mut State) -> Result<()> {
        if self.fence.metadata().map_err(|_| UNAVAILABLE)?.len() != 0 {
            state.failure = Some(LoginHealth::LoginRequired);
            self.publish(state);
        }
        Ok(())
    }

    async fn renew(&self, state: &mut State, force: bool) -> Result<bool> {
        self.check_fence(state)?;
        let Some(current_store) = state.store.clone() else {
            return Err(UNAVAILABLE);
        };
        if state.failure == Some(LoginHealth::LoginRequired)
            || (state.failure == Some(LoginHealth::RenewalFailed) && !state.retry_renewal)
        {
            return Err(UNAVAILABLE);
        }
        let at = now()?;
        if !force
            && !state.retry_renewal
            && current_store.expires_at > at.saturating_add(RENEWAL_WINDOW_SECS)
        {
            if state.failure.is_some() {
                return Err(UNAVAILABLE);
            }
            return Ok(false);
        }
        let endpoint = match self
            .http
            .endpoint(current_store.family, self.max_secret_bytes)
            .await
        {
            Ok(endpoint) => endpoint,
            Err(_) => {
                state.failure = Some(LoginHealth::RenewalFailed);
                state.retry_renewal = true;
                self.publish(state);
                return Err(UNAVAILABLE);
            }
        };
        // Set the in-memory failure before the durable write: cancellation at any
        // later await cannot expose the superseded token or repeat the exchange.
        self.renewing
            .store(true, std::sync::atomic::Ordering::Release);
        let _renewing = Renewing(self);
        state.failure = Some(LoginHealth::LoginRequired);
        self.publish(state);
        set_fence(&self.fence, &self.path, true)?;
        let response = match self
            .http
            .exchange(&endpoint, &current_store, self.max_secret_bytes)
            .await
        {
            Ok(response) => response,
            Err(ExchangeError::BeforeSend) => {
                set_fence(&self.fence, &self.path, false)?;
                state.failure = Some(LoginHealth::RenewalFailed);
                state.retry_renewal = true;
                self.publish(state);
                return Err(UNAVAILABLE);
            }
            Err(ExchangeError::Uncertain) => return Err(UNAVAILABLE),
        };
        // Remember received tokens even if validation or installation fails.
        let mut updated = current_store;
        updated.access_token = response.access_token;
        if let Some(token) = response.refresh_token {
            updated.refresh_token = token;
        }
        if let Some(token) = response.id_token {
            updated.id_token = Some(token);
        }
        self.history_state
            .send_modify(|history| updated.remember(history));
        updated.expires_at = response
            .expires_in
            .and_then(|seconds| at.checked_add(seconds))
            .or_else(|| jwt_exp(updated.access_token.text()))
            .filter(|expiry| *expiry > at)
            .ok_or(UNAVAILABLE)?;
        updated.validate(updated.family)?;
        state.store = Some(updated);
        #[cfg(test)]
        if self.fail_install.load(std::sync::atomic::Ordering::Relaxed) {
            return Err(UNAVAILABLE);
        }
        let installed = state.store.as_ref().ok_or(UNAVAILABLE)?;
        install(&self.path, installed, true, self.max_secret_bytes)?;
        set_fence(&self.fence, &self.path, false)?;
        state.generation = state.generation.checked_add(1).ok_or(UNAVAILABLE)?;
        state.failure = None;
        state.retry_renewal = false;
        self.publish(state);
        Ok(true)
    }
}

struct Renewing<'a>(&'a Login);
impl Drop for Renewing<'_> {
    fn drop(&mut self) {
        self.0
            .renewing
            .store(false, std::sync::atomic::Ordering::Release);
        self.0.notifications.notify_one();
    }
}

fn sibling(path: &Path, suffix: &str) -> PathBuf {
    let mut name = path.as_os_str().to_owned();
    name.push(suffix);
    PathBuf::from(name)
}
fn parent(path: &Path) -> &Path {
    path.parent()
        .filter(|p| !p.as_os_str().is_empty())
        .unwrap_or(Path::new("."))
}
fn private_file(path: &Path) -> Result<File> {
    let file = OpenOptions::new()
        .read(true)
        .write(true)
        .create(true)
        .truncate(false)
        .mode(0o600)
        .custom_flags(libc::O_NOFOLLOW | libc::O_NONBLOCK | libc::O_CLOEXEC)
        .open(path)
        .map_err(|_| UNAVAILABLE)?;
    let meta = file.metadata().map_err(|_| UNAVAILABLE)?;
    // SAFETY: geteuid takes no arguments and retains no pointers.
    if !meta.is_file() || meta.uid() != unsafe { libc::geteuid() } || meta.mode() & 0o077 != 0 {
        return Err(UNAVAILABLE);
    }
    Ok(file)
}
fn lock(path: &Path) -> Result<crate::ProcessLock> {
    let file = private_file(&sibling(path, ".lock"))?;
    // SAFETY: descriptor is live; flock retains no pointers. Closing releases it.
    if unsafe { libc::flock(file.as_raw_fd(), libc::LOCK_EX | libc::LOCK_NB) } != 0 {
        return Err(UNAVAILABLE);
    }
    Ok(crate::ProcessLock(file))
}
fn set_fence(file: &File, path: &Path, pending: bool) -> Result<()> {
    if pending {
        let mut descriptor = file;
        descriptor
            .seek(SeekFrom::Start(0))
            .map_err(|_| UNAVAILABLE)?;
        descriptor.write_all(&[1]).map_err(|_| UNAVAILABLE)?;
    } else {
        file.set_len(0).map_err(|_| UNAVAILABLE)?;
    }
    file.sync_all().map_err(|_| UNAVAILABLE)?;
    if pending {
        File::open(parent(path))
            .and_then(|dir| dir.sync_all())
            .map_err(|_| UNAVAILABLE)?;
    }
    Ok(())
}
fn install(path: &Path, store: &Store, replace: bool, limit: usize) -> Result<()> {
    let bytes = SecretValue::new(serde_json::to_vec(store).map_err(|_| UNAVAILABLE)?);
    if bytes.len() > limit {
        return Err(UNAVAILABLE);
    }
    let temporary = sibling(path, &format!(".{}.tmp", uuid::Uuid::new_v4()));
    let result = (|| {
        let mut file = OpenOptions::new()
            .write(true)
            .create_new(true)
            .mode(0o600)
            .open(&temporary)
            .map_err(|_| UNAVAILABLE)?;
        file.write_all(&bytes)
            .and_then(|()| file.sync_all())
            .map_err(|_| UNAVAILABLE)?;
        if replace {
            fs::rename(&temporary, path).map_err(|_| UNAVAILABLE)?;
        } else {
            // Atomic no-clobber installation, even if an unrelated writer ignores flock.
            fs::hard_link(&temporary, path).map_err(|_| UNAVAILABLE)?;
            fs::remove_file(&temporary).map_err(|_| UNAVAILABLE)?;
        }
        File::open(parent(path))
            .and_then(|dir| dir.sync_all())
            .map_err(|_| UNAVAILABLE)
    })();
    if temporary.exists() {
        fs::remove_file(temporary).map_err(|_| UNAVAILABLE)?;
    }
    result
}
fn valid_text(text: &str) -> bool {
    !text.is_empty() && !text.contains(['\r', '\n'])
}
fn now() -> Result<u64> {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map(|d| d.as_secs())
        .map_err(|_| UNAVAILABLE)
}
fn jwt_claims<T: serde::de::DeserializeOwned>(token: &str) -> Option<T> {
    let bytes = SecretValue::new(
        base64::engine::general_purpose::URL_SAFE_NO_PAD
            .decode(token.split('.').nth(1)?)
            .ok()?,
    );
    serde_json::from_slice(&bytes).ok()
}
fn jwt_exp(token: &str) -> Option<u64> {
    #[derive(Deserialize)]
    struct Claims {
        exp: u64,
    }
    jwt_claims::<Claims>(token).map(|claims| claims.exp)
}

/// Import a native Codex auth.json, scoped Grok session, Kimi Code login file, or Claude credentials JSON.
/// Runs no provider tool or network request. Import clears an uncertain renewal.
/// Existing stores require `replace`; an active Login always refuses import.
pub fn import_native(
    family: LoginFamily,
    native: &Path,
    store: &Path,
    replace: bool,
    max_secret_bytes: usize,
) -> Result<()> {
    crate::process_security::require_protection().map_err(|_| UNAVAILABLE)?;
    if max_secret_bytes == 0 {
        return Err(UNAVAILABLE);
    }
    let _lock = lock(store)?;
    match fs::symlink_metadata(store) {
        Ok(_) if !replace => return Err(UNAVAILABLE),
        Ok(_) => {
            read_private_file(store, max_secret_bytes)?;
        }
        Err(error) if error.kind() == std::io::ErrorKind::NotFound => (),
        Err(_) => return Err(UNAVAILABLE),
    }
    let bytes = read_private_file(native, max_secret_bytes)?;
    let credential = parse_native(family, &bytes)?;
    credential.validate(family)?;
    if credential.expires_at <= now()? {
        return Err(UNAVAILABLE);
    }
    let fence = private_file(&sibling(store, ".renewal"))?;
    set_fence(&fence, store, true)?;
    install(store, &credential, replace, max_secret_bytes)?;
    set_fence(&fence, store, false)
}

fn parse_native(family: LoginFamily, bytes: &[u8]) -> Result<Store> {
    #[derive(Deserialize)]
    struct Codex {
        tokens: CodexTokens,
        auth_mode: Option<String>,
    }
    #[derive(Deserialize)]
    struct CodexTokens {
        access_token: Token,
        refresh_token: Token,
        id_token: Token,
        account_id: Token,
    }
    #[derive(Deserialize)]
    struct Grok {
        auth_mode: String,
        oidc_issuer: String,
        oidc_client_id: String,
        key: Token,
        refresh_token: Token,
        expires_at: String,
        principal_type: Option<Token>,
        principal_id: Option<Token>,
    }
    let store = || Store {
        version: 1,
        family,
        issuer: family.issuer().into(),
        client_id: family.client_id().into(),
        access_token: Token(SecretValue::new(String::new())),
        refresh_token: Token(SecretValue::new(String::new())),
        id_token: None,
        account_id: None,
        principal_type: None,
        principal_id: None,
        expires_at: 0,
        email_redacted: None,
        plan_tier: None,
        imported_unix: None,
    };
    match family {
        LoginFamily::ChatgptCodex => {
            let native: Codex = serde_json::from_slice(bytes).map_err(|_| UNAVAILABLE)?;
            if native
                .auth_mode
                .as_deref()
                .is_some_and(|mode| mode != "chatgpt")
            {
                return Err(UNAVAILABLE);
            }
            #[derive(Deserialize)]
            struct Claims {
                iss: String,
                client_id: String,
                exp: u64,
            }
            let claims =
                jwt_claims::<Claims>(native.tokens.access_token.text()).ok_or(UNAVAILABLE)?;
            if claims.iss != family.issuer() || claims.client_id != family.client_id() {
                return Err(UNAVAILABLE);
            }
            let mut store = store();
            store.expires_at = claims.exp;
            store.access_token = native.tokens.access_token;
            store.refresh_token = native.tokens.refresh_token;
            store.id_token = Some(native.tokens.id_token);
            store.account_id = Some(native.tokens.account_id);
            Ok(store)
        }
        LoginFamily::KimiCode => {
            #[derive(Deserialize)]
            struct Kimi {
                access_token: Token,
                refresh_token: Token,
                expires_at: f64,
            }
            let native: Kimi = serde_json::from_slice(bytes).map_err(|_| UNAVAILABLE)?;
            // The CLI stores Unix seconds, including fractional values. Round down
            // into the shared store without accepting negative or overflowing times.
            if !native.expires_at.is_finite()
                || native.expires_at <= 0.0
                || native.expires_at >= u64::MAX as f64
            {
                return Err(UNAVAILABLE);
            }
            let mut store = store();
            store.expires_at = native.expires_at.floor() as u64;
            store.access_token = native.access_token;
            store.refresh_token = native.refresh_token;
            Ok(store)
        }
        LoginFamily::XaiGrok => {
            #[derive(Deserialize)]
            struct GrokFile {
                #[serde(rename = "https://auth.x.ai::b1a00492-073a-47ea-816f-4c329264a828")]
                session: Grok,
            }
            let token = serde_json::from_slice::<GrokFile>(bytes)
                .map_err(|_| UNAVAILABLE)?
                .session;
            if token.auth_mode != "oidc"
                || token.oidc_issuer != family.issuer()
                || token.oidc_client_id != family.client_id()
            {
                return Err(UNAVAILABLE);
            }
            let mut store = store();
            store.expires_at = u64::try_from(
                chrono::DateTime::parse_from_rfc3339(&token.expires_at)
                    .map_err(|_| UNAVAILABLE)?
                    .timestamp(),
            )
            .map_err(|_| UNAVAILABLE)?;
            store.access_token = token.key;
            store.refresh_token = token.refresh_token;
            store.principal_type = token.principal_type;
            store.principal_id = token.principal_id;
            Ok(store)
        }
        LoginFamily::AnthropicClaude => {
            #[derive(Deserialize)]
            #[serde(rename_all = "camelCase")]
            struct ClaudeOAuth {
                access_token: Token,
                refresh_token: Token,
                expires_at: f64,
                subscription_type: Option<String>,
            }
            #[derive(Deserialize)]
            #[serde(rename_all = "camelCase")]
            struct ClaudeFile {
                claude_ai_oauth: ClaudeOAuth,
            }
            let native = serde_json::from_slice::<ClaudeFile>(bytes)
                .map_err(|_| UNAVAILABLE)?
                .claude_ai_oauth;
            if !native.expires_at.is_finite()
                || native.expires_at <= 0.0
                || native.expires_at >= u64::MAX as f64
            {
                return Err(UNAVAILABLE);
            }
            let secs = if native.expires_at >= 100_000_000_000.0 {
                (native.expires_at / 1000.0).floor()
            } else {
                native.expires_at.floor()
            };
            if secs <= 0.0 || secs >= u64::MAX as f64 {
                return Err(UNAVAILABLE);
            }
            let mut store = store();
            store.expires_at = secs as u64;
            store.access_token = native.access_token;
            store.refresh_token = native.refresh_token;
            store.plan_tier = native.subscription_type;
            Ok(store)
        }
    }
}

#[derive(Deserialize)]
struct Renewed {
    access_token: Token,
    refresh_token: Option<Token>,
    id_token: Option<Token>,
    expires_in: Option<u64>,
}
enum ExchangeError {
    BeforeSend,
    Uncertain,
}

fn unavail<E>(_: E) -> OAuthError {
    OAuthError::Unavailable
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum OAuthError {
    NotSupported,
    Unavailable,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum AdminInstallError {
    AccountMismatch,
    Unavailable,
}

#[derive(Clone)]
pub(crate) struct DeviceAuthStart {
    pub(crate) device_code: SecretValue<String>,
    pub(crate) user_code: String,
    pub(crate) verification_uri: String,
    pub(crate) expires_in: u64,
    pub(crate) interval_seconds: u64,
    pub(crate) token_endpoint: Url,
}

pub(crate) enum DevicePollOutcome {
    Pending,
    SlowDown,
    Expired,
    Refused(&'static str),
    Complete(OAuthLoginResult),
}

pub(crate) struct OAuthLoginResult {
    access_token: Token,
    refresh_token: Token,
    id_token: Option<Token>,
    account_id: Option<Token>,
    principal_id: Option<Token>,
    expires_in: Option<u64>,
    email_redacted: Option<String>,
    plan_tier: Option<String>,
}

impl OAuthLoginResult {
    fn into_store(
        self,
        family: LoginFamily,
        now_secs: u64,
        imported_unix: i64,
    ) -> std::result::Result<Store, AdminInstallError> {
        let meta = extract_jwt_identity(self.id_token.as_ref(), &self.access_token);
        let expires_at = self
            .expires_in
            .and_then(|secs| now_secs.checked_add(secs))
            .or_else(|| jwt_exp(self.access_token.text()))
            .filter(|expiry| *expiry > now_secs)
            .ok_or(AdminInstallError::Unavailable)?;
        let account_id = self
            .account_id
            .or_else(|| meta.account_id.map(|s| Token(SecretValue::new(s))));
        let principal_id = self.principal_id;
        let principal_type = (family == LoginFamily::XaiGrok && principal_id.is_some())
            .then(|| Token(SecretValue::new("user".into())));
        Ok(Store {
            version: 1,
            family,
            issuer: family.issuer().into(),
            client_id: family.client_id().into(),
            access_token: self.access_token,
            refresh_token: self.refresh_token,
            id_token: self.id_token,
            account_id,
            principal_type,
            principal_id,
            expires_at,
            email_redacted: self.email_redacted.or(meta.email_redacted),
            plan_tier: self.plan_tier.or(meta.plan_tier),
            imported_unix: Some(imported_unix),
        })
    }
}

pub(crate) fn constant_time_eq(a: &str, b: &str) -> bool {
    let a = a.as_bytes();
    let b = b.as_bytes();
    if a.len() != b.len() {
        return false;
    }
    let mut diff = 0u8;
    for (x, y) in a.iter().zip(b.iter()) {
        diff |= x ^ y;
    }
    diff == 0
}

/// Inspect a `0600` login store locally and return non-secret identity metadata + pin digest.
pub fn inspect_store_identity(
    path: &Path,
    family: LoginFamily,
    max_secret_bytes: usize,
) -> Result<serde_json::Value> {
    crate::process_security::require_protection().map_err(|_| UNAVAILABLE)?;
    if max_secret_bytes == 0 {
        return Err(UNAVAILABLE);
    }
    let bytes = read_private_file(path, max_secret_bytes)?;
    let store: Store = serde_json::from_slice(&bytes).map_err(|_| UNAVAILABLE)?;
    store.validate(family)?;
    let identity = store.redacted_identity();
    Ok(serde_json::json!({
        "family": family,
        "account_redacted": identity.account_redacted,
        "identity_digest": identity.identity_digest,
        "email_redacted": identity.email_redacted,
        "plan_tier": identity.plan_tier,
        "expires_unix": identity.expires_unix,
    }))
}

struct Http {
    client: Client,
    _egress_bridge: Option<crate::cli::egress_bridge::EgressBridge>,
    #[cfg(test)]
    test_override: std::sync::RwLock<Option<(Option<Client>, String)>>,
}
impl Http {
    fn new(proxy: Option<&str>) -> Result<Self> {
        let bridge = crate::unix_egress::bridge(proxy).map_err(|_| UNAVAILABLE)?;
        Ok(Self {
            client: Self::client(bridge.as_ref())?,
            _egress_bridge: bridge,
            #[cfg(test)]
            test_override: std::sync::RwLock::new(None),
        })
    }
    fn effective_client(&self) -> Client {
        #[cfg(test)]
        if let Ok(guard) = self.test_override.read()
            && let Some((Some(client), _)) = guard.as_ref()
        {
            return client.clone();
        }
        self.client.clone()
    }
    fn client(bridge: Option<&crate::cli::egress_bridge::EgressBridge>) -> Result<Client> {
        crate::unix_egress::client(
            Client::builder()
                .https_only(true)
                .retry(reqwest::retry::never())
                .no_proxy()
                .redirect(reqwest::redirect::Policy::none())
                .timeout(Duration::from_secs(30)),
            bridge,
        )
        .map_err(|_| UNAVAILABLE)
    }
    fn allowed(url: &str, family: LoginFamily) -> Result<Url> {
        let url = Url::parse(url).map_err(|_| UNAVAILABLE)?;
        let issuer = Url::parse(family.issuer()).map_err(|_| UNAVAILABLE)?;
        if url.scheme() != "https"
            || url.host_str() != issuer.host_str()
            || url.port_or_known_default() != Some(443)
            || !url.username().is_empty()
            || url.password().is_some()
            || url.fragment().is_some()
        {
            return Err(UNAVAILABLE);
        }
        Ok(url)
    }
    fn wire_url(&self, url: Url) -> Url {
        #[cfg(test)]
        if let Ok(guard) = self.test_override.read()
            && let Some((_, base)) = guard.as_ref()
        {
            return Url::parse(&format!("{base}{}", url.path())).expect("fixture URL");
        }
        url
    }
    async fn endpoint(&self, family: LoginFamily, limit: usize) -> Result<Url> {
        let path = match family {
            LoginFamily::ChatgptCodex => Some("/oauth/token"),
            LoginFamily::KimiCode => Some("/api/oauth/token"),
            LoginFamily::AnthropicClaude => Some("/v1/oauth/token"),
            LoginFamily::XaiGrok => None,
        };
        if let Some(path) = path {
            return Self::allowed(&format!("{}{path}", family.issuer()), family);
        }
        let discovery = Self::allowed(
            &format!("{}/.well-known/openid-configuration", family.issuer()),
            family,
        )?;
        let response = self
            .effective_client()
            .get(self.wire_url(discovery))
            .send()
            .await
            .map_err(|_| UNAVAILABLE)?;
        let bytes = body(response, limit).await?;
        #[derive(Deserialize)]
        struct Discovery {
            token_endpoint: String,
        }
        let document: Discovery = serde_json::from_slice(&bytes).map_err(|_| UNAVAILABLE)?;
        Self::allowed(&document.token_endpoint, family)
    }

    async fn post_form(
        &self,
        url: Url,
        pairs: &[(&str, &str)],
        extra: Option<(&str, &str)>,
    ) -> std::result::Result<reqwest::Response, OAuthError> {
        let form = form_pairs(pairs).map_err(|_| OAuthError::Unavailable)?;
        let mut req = self
            .effective_client()
            .post(self.wire_url(url))
            .header("accept", "application/json")
            .header("content-type", "application/x-www-form-urlencoded");
        if let Some((k, v)) = extra {
            req = req.header(k, v);
        }
        req.body(form.to_string()).send().await.map_err(unavail)
    }

    async fn start_device_flow(
        &self,
        family: LoginFamily,
        limit: usize,
    ) -> std::result::Result<DeviceAuthStart, OAuthError> {
        match family {
            LoginFamily::AnthropicClaude => Err(OAuthError::NotSupported),
            LoginFamily::ChatgptCodex => {
                #[derive(Deserialize)]
                struct CodexStart {
                    device_auth_id: Token,
                    #[serde(alias = "usercode")]
                    user_code: String,
                    #[serde(default)]
                    interval: Option<serde_json::Value>,
                    #[serde(default)]
                    expires_in: Option<u64>,
                }
                let start_url = Self::allowed(
                    &format!("{}/api/accounts/deviceauth/usercode", family.issuer()),
                    family,
                )
                .map_err(unavail)?;
                let token_endpoint =
                    Self::allowed(&format!("{}/oauth/token", family.issuer()), family)
                        .map_err(unavail)?;
                let response = self
                    .effective_client()
                    .post(self.wire_url(start_url))
                    .header("accept", "application/json")
                    .header("originator", "codex_cli_rs")
                    .json(&serde_json::json!({ "client_id": family.client_id() }))
                    .send()
                    .await
                    .map_err(unavail)?;
                let bytes = body(response, limit).await.map_err(unavail)?;
                let p: CodexStart = serde_json::from_slice(&bytes).map_err(unavail)?;
                if p.device_auth_id.text().is_empty() || !valid_text(&p.user_code) {
                    return Err(OAuthError::Unavailable);
                }
                let interval_seconds = p
                    .interval
                    .as_ref()
                    .and_then(|v| {
                        v.as_u64()
                            .or_else(|| v.as_str().and_then(|s| s.parse().ok()))
                    })
                    .unwrap_or(5);
                Ok(DeviceAuthStart {
                    device_code: p.device_auth_id.0,
                    user_code: p.user_code,
                    verification_uri: format!("{}/codex/device", family.issuer()),
                    expires_in: p.expires_in.unwrap_or(900).clamp(30, 1800),
                    interval_seconds,
                    token_endpoint,
                })
            }
            LoginFamily::KimiCode | LoginFamily::XaiGrok => {
                let (start_url, token_endpoint, extra, scope) = if family == LoginFamily::KimiCode {
                    (
                        Self::allowed(
                            &format!("{}/api/oauth/device_authorization", family.issuer()),
                            family,
                        )
                        .map_err(unavail)?,
                        Self::allowed(&format!("{}/api/oauth/token", family.issuer()), family)
                            .map_err(unavail)?,
                        Some(("x-msh-platform", "kimi_cli")),
                        None,
                    )
                } else {
                    let disc = Self::allowed(
                        &format!("{}/.well-known/openid-configuration", family.issuer()),
                        family,
                    )
                    .map_err(unavail)?;
                    let resp = self
                        .effective_client()
                        .get(self.wire_url(disc))
                        .send()
                        .await
                        .map_err(unavail)?;
                    let bytes = body(resp, limit).await.map_err(unavail)?;
                    #[derive(Deserialize)]
                    struct Oidc {
                        token_endpoint: String,
                        #[serde(default)]
                        device_authorization_endpoint: Option<String>,
                    }
                    let doc: Oidc = serde_json::from_slice(&bytes).map_err(unavail)?;
                    let dev = doc
                        .device_authorization_endpoint
                        .ok_or(OAuthError::NotSupported)?;
                    (
                        Self::allowed(&dev, family).map_err(unavail)?,
                        Self::allowed(&doc.token_endpoint, family).map_err(unavail)?,
                        None,
                        Some("openid offline_access"),
                    )
                };
                let mut form: Vec<(&str, &str)> = vec![("client_id", family.client_id())];
                if let Some(s) = scope {
                    form.push(("scope", s));
                }
                let resp = self.post_form(start_url, &form, extra).await?;
                let bytes = body(resp, limit).await.map_err(unavail)?;
                #[derive(Deserialize)]
                struct RfcStart {
                    device_code: Token,
                    user_code: String,
                    verification_uri: String,
                    #[serde(default)]
                    expires_in: Option<u64>,
                    #[serde(default)]
                    interval: Option<u64>,
                }
                let p: RfcStart = serde_json::from_slice(&bytes).map_err(unavail)?;
                if p.device_code.text().is_empty()
                    || !valid_text(&p.user_code)
                    || !p.verification_uri.starts_with("https://")
                    || !valid_text(&p.verification_uri)
                {
                    return Err(OAuthError::Unavailable);
                }
                Ok(DeviceAuthStart {
                    device_code: p.device_code.0,
                    user_code: p.user_code,
                    verification_uri: p.verification_uri,
                    expires_in: p.expires_in.unwrap_or(900).clamp(30, 1800),
                    interval_seconds: p.interval.unwrap_or(5),
                    token_endpoint,
                })
            }
        }
    }

    async fn poll_device_flow(
        &self,
        family: LoginFamily,
        started: &DeviceAuthStart,
        limit: usize,
    ) -> std::result::Result<DevicePollOutcome, OAuthError> {
        match family {
            LoginFamily::AnthropicClaude => Err(OAuthError::NotSupported),
            LoginFamily::ChatgptCodex => {
                let poll_url = Self::allowed(
                    &format!("{}/api/accounts/deviceauth/token", family.issuer()),
                    family,
                )
                .map_err(unavail)?;
                let resp = self
                    .effective_client()
                    .post(self.wire_url(poll_url))
                    .header("accept", "application/json")
                    .header("originator", "codex_cli_rs")
                    .json(&serde_json::json!({"device_auth_id": started.device_code.as_str(), "user_code": started.user_code}))
                    .send()
                    .await
                    .map_err(unavail)?;
                let st = resp.status();
                if st == reqwest::StatusCode::FORBIDDEN || st == reqwest::StatusCode::NOT_FOUND {
                    return Ok(DevicePollOutcome::Pending);
                }
                if st == reqwest::StatusCode::TOO_MANY_REQUESTS {
                    return Ok(DevicePollOutcome::SlowDown);
                }
                if !st.is_success() {
                    return parse_rfc_poll_error(resp).await;
                }
                let bytes = body(resp, limit).await.map_err(unavail)?;
                #[derive(Deserialize)]
                struct CodexCode {
                    authorization_code: Token,
                    code_verifier: Token,
                }
                let approved: CodexCode = serde_json::from_slice(&bytes).map_err(unavail)?;
                let redirect_uri = format!("{}/deviceauth/callback", family.issuer());
                let ex_resp = self
                    .post_form(
                        started.token_endpoint.clone(),
                        &[
                            ("grant_type", "authorization_code"),
                            ("code", approved.authorization_code.text()),
                            ("redirect_uri", &redirect_uri),
                            ("client_id", family.client_id()),
                            ("code_verifier", approved.code_verifier.text()),
                        ],
                        Some(("originator", "codex_cli_rs")),
                    )
                    .await?;
                let token_bytes = body(ex_resp, limit).await.map_err(unavail)?;
                parse_oauth_token_result(&token_bytes)
                    .map(DevicePollOutcome::Complete)
                    .map_err(unavail)
            }
            LoginFamily::KimiCode | LoginFamily::XaiGrok => {
                let extra =
                    (family == LoginFamily::KimiCode).then_some(("x-msh-platform", "kimi_cli"));
                let resp = self
                    .post_form(
                        started.token_endpoint.clone(),
                        &[
                            ("grant_type", "urn:ietf:params:oauth:grant-type:device_code"),
                            ("client_id", family.client_id()),
                            ("device_code", started.device_code.as_str()),
                        ],
                        extra,
                    )
                    .await?;
                let st = resp.status();
                if st == reqwest::StatusCode::TOO_MANY_REQUESTS {
                    return Ok(DevicePollOutcome::SlowDown);
                }
                if !st.is_success() {
                    return parse_rfc_poll_error(resp).await;
                }
                let bytes = body(resp, limit).await.map_err(unavail)?;
                parse_oauth_token_result(&bytes)
                    .map(DevicePollOutcome::Complete)
                    .map_err(unavail)
            }
        }
    }

    async fn exchange_pkce_code(
        &self,
        family: LoginFamily,
        code: &SecretValue<String>,
        state: &SecretValue<String>,
        code_verifier: &SecretValue<String>,
        redirect_uri: &str,
        limit: usize,
    ) -> std::result::Result<OAuthLoginResult, OAuthError> {
        if family != LoginFamily::AnthropicClaude {
            return Err(OAuthError::NotSupported);
        }
        let endpoint = Self::allowed(&format!("{}/v1/oauth/token", family.issuer()), family)
            .map_err(unavail)?;
        let payload = SecretValue::new(
            serde_json::to_vec(&serde_json::json!({
                "grant_type": "authorization_code",
                "code": code.as_str(),
                "state": state.as_str(),
                "client_id": family.client_id(),
                "redirect_uri": redirect_uri,
                "code_verifier": code_verifier.as_str(),
            }))
            .map_err(unavail)?,
        );
        let resp = self
            .effective_client()
            .post(self.wire_url(endpoint))
            .header("accept", "application/json")
            .header("content-type", "application/json")
            .body(payload.to_vec())
            .send()
            .await
            .map_err(unavail)?;
        let bytes = body(resp, limit).await.map_err(unavail)?;
        parse_oauth_token_result(&bytes).map_err(unavail)
    }
    async fn exchange(
        &self,
        endpoint: &Url,
        store: &Store,
        limit: usize,
    ) -> std::result::Result<Renewed, ExchangeError> {
        #[derive(Serialize)]
        struct Grant<'a> {
            grant_type: &'static str,
            client_id: &'a str,
            refresh_token: &'a Token,
            #[serde(skip_serializing_if = "Option::is_none")]
            principal_type: &'a Option<Token>,
            #[serde(skip_serializing_if = "Option::is_none")]
            principal_id: &'a Option<Token>,
        }
        let grant = Grant {
            grant_type: "refresh_token",
            client_id: &store.client_id,
            refresh_token: &store.refresh_token,
            principal_type: &store.principal_type,
            principal_id: &store.principal_id,
        };
        let builder = self
            .effective_client()
            .post(self.wire_url(endpoint.clone()));
        let builder = if store.family == LoginFamily::KimiCode {
            builder.header("accept", "application/json")
        } else {
            builder
        };
        let builder = if store.family == LoginFamily::ChatgptCodex {
            builder
                .json(&grant)
                .header("originator", "codex_cli_rs")
                .header("accept", "*/*")
                .header(
                    "user-agent",
                    format!(
                        "codex_cli_rs/0.159.1 ({}; {}) symbiotic-credential-process",
                        std::env::consts::OS,
                        std::env::consts::ARCH
                    ),
                )
        } else if store.family == LoginFamily::AnthropicClaude {
            builder.json(&grant).header("accept", "application/json")
        } else {
            // Reuse form_pairs to encode application/x-www-form-urlencoded.
            let mut pairs = vec![
                ("grant_type", grant.grant_type),
                ("client_id", grant.client_id),
                ("refresh_token", grant.refresh_token.text()),
            ];
            if let Some(value) = grant.principal_type {
                pairs.push(("principal_type", value.text()));
            }
            if let Some(value) = grant.principal_id {
                pairs.push(("principal_id", value.text()));
            }
            let form = form_pairs(&pairs).map_err(|_| ExchangeError::BeforeSend)?;
            builder
                .header("content-type", "application/x-www-form-urlencoded")
                .body(form.to_string())
        };
        let response = builder.send().await.map_err(|error| {
            if error.is_connect() || error.is_builder() {
                ExchangeError::BeforeSend
            } else {
                ExchangeError::Uncertain
            }
        })?;
        let bytes = body(response, limit)
            .await
            .map_err(|_| ExchangeError::Uncertain)?;
        serde_json::from_slice(&bytes).map_err(|_| ExchangeError::Uncertain)
    }
}
async fn body(mut response: reqwest::Response, limit: usize) -> Result<SecretValue<Vec<u8>>> {
    // Never read or log provider error bodies; they may echo credentials.
    if !response.status().is_success() {
        return Err(UNAVAILABLE);
    }
    let mut bytes = SecretValue::new(Vec::new());
    while let Some(chunk) = response.chunk().await.map_err(|_| UNAVAILABLE)? {
        if chunk.len() > limit.saturating_sub(bytes.len()) {
            return Err(UNAVAILABLE);
        }
        bytes.extend_from_slice(&chunk);
    }
    Ok(bytes)
}

fn form_pairs(pairs: &[(&str, &str)]) -> Result<SecretValue<String>> {
    let mut encoded = Url::parse("https://form.invalid/").map_err(|_| UNAVAILABLE)?;
    {
        let mut q = encoded.query_pairs_mut();
        for (k, v) in pairs {
            q.append_pair(k, v);
        }
    }
    let encoded = SecretValue::new(String::from(encoded));
    let (_, form) = encoded.split_once('?').ok_or(UNAVAILABLE)?;
    Ok(SecretValue::new(form.to_owned()))
}

async fn parse_rfc_poll_error(
    mut response: reqwest::Response,
) -> std::result::Result<DevicePollOutcome, OAuthError> {
    const LIMIT: usize = 4096;
    let mut bytes = SecretValue::new(Vec::new());
    while let Some(chunk) = response
        .chunk()
        .await
        .map_err(|_| OAuthError::Unavailable)?
    {
        if chunk.len() > LIMIT.saturating_sub(bytes.len()) {
            break;
        }
        bytes.extend_from_slice(&chunk);
    }
    #[derive(Deserialize)]
    struct ErrBody {
        #[serde(default)]
        error: Option<serde_json::Value>,
    }
    let parsed: ErrBody = serde_json::from_slice(&bytes).map_err(|_| OAuthError::Unavailable)?;
    let code = parsed.error.as_ref().and_then(|v| {
        v.as_str()
            .or_else(|| v.get("code").and_then(|c| c.as_str()))
    });
    match code {
        Some("authorization_pending") => Ok(DevicePollOutcome::Pending),
        Some("slow_down") => Ok(DevicePollOutcome::SlowDown),
        Some("expired_token") => Ok(DevicePollOutcome::Expired),
        Some("access_denied") => Ok(DevicePollOutcome::Refused("access_denied")),
        _ => Err(OAuthError::Unavailable),
    }
}

fn non_empty(v: Option<&str>) -> Option<&str> {
    v.filter(|s| !s.is_empty())
}

fn parse_oauth_token_result(bytes: &[u8]) -> Result<OAuthLoginResult> {
    #[derive(Deserialize)]
    struct Named {
        #[serde(default)]
        uuid: Option<String>,
        #[serde(default)]
        name: Option<String>,
        #[serde(default)]
        email_address: Option<String>,
    }
    #[derive(Deserialize)]
    struct WireToken {
        access_token: Token,
        refresh_token: Token,
        id_token: Option<Token>,
        expires_in: Option<u64>,
        account_id: Option<Token>,
        principal_id: Option<Token>,
        email: Option<String>,
        plan_tier: Option<String>,
        #[serde(default, alias = "subscriptionType")]
        subscription_type: Option<String>,
        organization: Option<Named>,
        account: Option<Named>,
    }
    let w: WireToken = serde_json::from_slice(bytes).map_err(|_| UNAVAILABLE)?;
    let acct_uuid = [w.account.as_ref(), w.organization.as_ref()]
        .into_iter()
        .flatten()
        .find_map(|n| non_empty(n.uuid.as_deref()).map(|s| Token(SecretValue::new(s.to_owned()))));
    let email_redacted = non_empty(w.email.as_deref())
        .or_else(|| {
            w.account
                .as_ref()
                .and_then(|a| non_empty(a.email_address.as_deref()))
        })
        .map(redact_email);
    let plan_tier = w
        .plan_tier
        .or(w.subscription_type)
        .or_else(|| w.organization.and_then(|o| o.name))
        .filter(|s| !s.is_empty());
    Ok(OAuthLoginResult {
        access_token: w.access_token,
        refresh_token: w.refresh_token,
        id_token: w.id_token,
        account_id: w.account_id.or(acct_uuid),
        principal_id: w.principal_id,
        expires_in: w.expires_in,
        email_redacted,
        plan_tier,
    })
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::{Value, json};
    use std::sync::{
        Arc,
        atomic::{AtomicUsize, Ordering},
    };
    use tokio::io::{AsyncReadExt, AsyncWriteExt};

    const LIMIT: usize = 1024 * 1024;
    #[tokio::test]
    async fn expired_login_uses_unix_connect_and_rejects_proxy_failure() {
        crate::protect_process().unwrap();
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("login");
        let socket = dir.path().join("egress.sock");
        let listener = tokio::net::UnixListener::bind(&socket).unwrap();
        install(
            &path,
            &stored(LoginFamily::XaiGrok, now().unwrap() - 1),
            false,
            LIMIT,
        )
        .unwrap();
        let login = Login::open_with_proxy(
            &path,
            LoginFamily::XaiGrok,
            LIMIT,
            Some(&format!("unix://{}", socket.display())),
        )
        .unwrap();
        let task = tokio::spawn(async move {
            let (mut unix, _) = listener.accept().await.unwrap();
            let mut head = Vec::new();
            while !head.ends_with(b"\r\n\r\n") {
                head.push(unix.read_u8().await.unwrap());
            }
            assert!(
                String::from_utf8_lossy(&head).starts_with("CONNECT auth.x.ai:443 HTTP/1.1\r\n")
            );
            unix.write_all(b"HTTP/1.1 503 Unavailable\r\nContent-Length: 0\r\n\r\n")
                .await
                .unwrap();
        });
        assert!(login.request().await.is_err());
        tokio::time::timeout(Duration::from_secs(3), task)
            .await
            .unwrap()
            .unwrap();
    }
    struct Fixture {
        base: String,
        requests: Arc<std::sync::Mutex<Vec<(String, Value)>>>,
        exchanges: Arc<AtomicUsize>,
        task: tokio::task::JoinHandle<()>,
    }
    impl Drop for Fixture {
        fn drop(&mut self) {
            self.task.abort();
        }
    }
    impl Fixture {
        async fn start(status: u16, discovery: &str) -> Self {
            let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
            let base = format!("http://{}", listener.local_addr().unwrap());
            let requests = Arc::new(std::sync::Mutex::new(Vec::new()));
            let exchanges = Arc::new(AtomicUsize::new(0));
            let captured = requests.clone();
            let counter = exchanges.clone();
            let discovery = discovery.to_owned();
            let task = tokio::spawn(async move {
                loop {
                    let (mut socket, _) = listener.accept().await.unwrap();
                    let mut bytes = Vec::new();
                    let (head, length) = loop {
                        let byte = socket.read_u8().await.unwrap();
                        bytes.push(byte);
                        if bytes.ends_with(b"\r\n\r\n") {
                            let head = String::from_utf8(bytes.clone()).unwrap();
                            let length = head
                                .lines()
                                .find_map(|line| {
                                    line.to_ascii_lowercase()
                                        .strip_prefix("content-length: ")
                                        .map(|n| n.parse::<usize>().unwrap())
                                })
                                .unwrap_or(0);
                            break (head, length);
                        }
                    };
                    let mut body = vec![0; length];
                    socket.read_exact(&mut body).await.unwrap();
                    let is_discovery = head.starts_with("GET ");
                    let value = if body.is_empty() {
                        Value::Null
                    } else if head
                        .to_ascii_lowercase()
                        .contains("content-type: application/json")
                    {
                        serde_json::from_slice(&body).unwrap()
                    } else {
                        json!(String::from_utf8(body).unwrap())
                    };
                    captured.lock().unwrap().push((head, value));
                    let (code, response) = if is_discovery {
                        (200, json!({"token_endpoint":discovery}).to_string())
                    } else {
                        counter.fetch_add(1, Ordering::SeqCst);
                        (
                            status,
                            if status == 200 {
                                json!({"access_token":"new-access","refresh_token":"new-refresh","id_token":"new-id","expires_in":3600}).to_string()
                            } else {
                                "synthetic secret error body".into()
                            },
                        )
                    };
                    let reply = format!(
                        "HTTP/1.1 {code} fixture\r\nContent-Length: {}\r\nContent-Type: application/json\r\nConnection: close\r\n\r\n{response}",
                        response.len()
                    );
                    socket.write_all(reply.as_bytes()).await.unwrap();
                }
            });
            Self {
                base,
                requests,
                exchanges,
                task,
            }
        }
        fn count(&self) -> usize {
            self.exchanges.load(Ordering::SeqCst)
        }
    }
    fn token(value: &str) -> Token {
        Token(SecretValue::new(value.to_owned()))
    }
    fn stored(family: LoginFamily, expiry: u64) -> Store {
        Store {
            version: 1,
            family,
            issuer: family.issuer().into(),
            client_id: family.client_id().into(),
            access_token: token("old-access"),
            refresh_token: token(if family == LoginFamily::XaiGrok {
                "old-refresh+&= /é"
            } else {
                "old-refresh"
            }),
            id_token: Some(token("old-id")),
            account_id: (family == LoginFamily::ChatgptCodex).then(|| token("account")),
            principal_type: (family == LoginFamily::XaiGrok).then(|| token("user")),
            principal_id: (family == LoginFamily::XaiGrok).then(|| token("principal")),
            expires_at: expiry,
            email_redacted: None,
            plan_tier: None,
            imported_unix: None,
        }
    }
    fn login(dir: &Path, family: LoginFamily, expiry: u64, fixture: &Fixture) -> Login {
        crate::protect_process().unwrap();
        let path = dir.join("login");
        install(&path, &stored(family, expiry), false, LIMIT).unwrap();
        let login = Login::open(&path, family, LIMIT).unwrap();
        login.test_transport(&fixture.base, Duration::from_secs(5));
        login
    }

    #[tokio::test]
    async fn kimi_expired_login_renews_once_and_reopens_with_rotated_tokens() {
        let family: LoginFamily = serde_json::from_str("\"kimi_code\"").unwrap();
        let fixture = Fixture::start(200, "https://auth.x.ai/token").await;
        let dir = tempfile::tempdir().unwrap();
        let login = login(dir.path(), family, now().unwrap() - 1, &fixture);
        for _ in 0..2 {
            let request = login.request().await.unwrap();
            assert_eq!(request.headers()[AUTHORIZATION], "Bearer new-access");
            assert_eq!(request.headers().len(), 1);
            let diagnostic = format!("{:?}", request.headers());
            for secret in ["old-access", "old-refresh", "new-access", "new-refresh"] {
                assert!(!diagnostic.contains(secret));
            }
        }
        assert_eq!(fixture.count(), 1);
        {
            let requests = fixture.requests.lock().unwrap();
            assert_eq!(requests.len(), 1);
            let (headers, body) = &requests[0];
            assert!(headers.starts_with("POST /api/oauth/token HTTP/1.1\r\n"));
            assert!(headers.contains("content-type: application/x-www-form-urlencoded\r\n"));
            assert!(headers.contains("accept: application/json\r\n"));
            assert!(!headers.contains("authorization:"));
            assert_eq!(
                body,
                &json!(
                    "grant_type=refresh_token&client_id=17e5f671-d194-4dfb-9706-5516cb48c098&refresh_token=old-refresh"
                )
            );
        }
        let held = login.held_secrets().await;
        for secret in ["old-access", "old-refresh", "new-access", "new-refresh"] {
            assert!(held.iter().any(|value| value == secret));
        }
        drop(login);
        let reopened = Login::open(&dir.path().join("login"), family, LIMIT).unwrap();
        assert_eq!(
            reopened.request().await.unwrap().headers()[AUTHORIZATION],
            "Bearer new-access"
        );
        assert_eq!(fixture.count(), 1);
    }

    #[tokio::test]
    async fn kimi_renewal_failure_requires_login_without_secret_diagnostics() {
        let family: LoginFamily = serde_json::from_str("\"kimi_code\"").unwrap();
        for status in [400, 401, 500, 302] {
            let fixture = Fixture::start(status, "https://auth.x.ai/token").await;
            let dir = tempfile::tempdir().unwrap();
            let login = login(dir.path(), family, now().unwrap() - 1, &fixture);
            let error = login.request().await.err().unwrap();
            assert_eq!(error, GatewayError::CredentialUnavailable);
            let diagnostic = format!("{error:?}: {error}");
            for secret in ["old-access", "old-refresh", "synthetic secret error body"] {
                assert!(!diagnostic.contains(secret));
            }
            assert_eq!(login.health().await.unwrap().0, LoginHealth::LoginRequired);
            assert!(login.request().await.is_err());
            assert_eq!(fixture.count(), 1);
            drop(login);
            let reopened = Login::open(&dir.path().join("login"), family, LIMIT).unwrap();
            assert_eq!(
                reopened.health().await.unwrap().0,
                LoginHealth::LoginRequired
            );
            assert!(reopened.request().await.is_err());
        }
    }

    #[tokio::test]
    async fn ten_expiring_requests_share_one_exchange() {
        let fixture = Fixture::start(200, "https://auth.x.ai/token").await;
        let dir = tempfile::tempdir().unwrap();
        let login = Arc::new(login(
            dir.path(),
            LoginFamily::ChatgptCodex,
            now().unwrap() + 60,
            &fixture,
        ));
        let barrier = Arc::new(tokio::sync::Barrier::new(10));
        let mut tasks = Vec::new();
        for _ in 0..10 {
            let login = login.clone();
            let barrier = barrier.clone();
            tasks.push(tokio::spawn(async move {
                barrier.wait().await;
                login.request().await.unwrap().headers()[AUTHORIZATION].clone()
            }));
        }
        for task in tasks {
            assert_eq!(task.await.unwrap(), "Bearer new-access");
        }
        assert_eq!(fixture.count(), 1);
        assert_eq!(login.health().await.unwrap().0, LoginHealth::Expiring);
    }

    #[tokio::test]
    async fn exchanged_but_uninstalled_rotation_requires_import() {
        let fixture = Fixture::start(200, "https://auth.x.ai/token").await;
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("login");
        let login = login(
            dir.path(),
            LoginFamily::ChatgptCodex,
            now().unwrap() + 60,
            &fixture,
        );
        login.fail_install.store(true, Ordering::Relaxed);
        assert!(login.request().await.is_err());
        assert_eq!(login.health().await.unwrap().0, LoginHealth::LoginRequired);
        let held = login.held_secrets().await;
        for secret in [
            "old-access",
            "old-refresh",
            "new-access",
            "new-refresh",
            "new-id",
            "account",
        ] {
            assert!(held.iter().any(|v| v == secret));
        }
        assert!(fs::metadata(sibling(&path, ".renewal")).unwrap().len() > 0);
        drop(login);
        let reopened = Login::open(&path, LoginFamily::ChatgptCodex, LIMIT).unwrap();
        assert_eq!(
            reopened.health().await.unwrap().0,
            LoginHealth::LoginRequired
        );
        assert!(reopened.request().await.is_err());
        assert_eq!(fixture.count(), 1);
        drop(reopened);
        let native = dir.path().join("auth.json");
        let access = format!(
            "synthetic.{}.sig",
            base64::engine::general_purpose::URL_SAFE_NO_PAD
                .encode(serde_json::to_vec(&json!({"exp":now().unwrap()+3600,"iss":"https://auth.openai.com","client_id":CODEX_CLIENT})).unwrap())
        );
        fs::write(&native, serde_json::to_vec(&json!({"tokens":{"access_token":access,"refresh_token":"fresh-refresh","id_token":"fresh-id","account_id":"account"}})).unwrap()).unwrap();
        use std::os::unix::fs::PermissionsExt;
        fs::set_permissions(&native, fs::Permissions::from_mode(0o600)).unwrap();
        import_native(LoginFamily::ChatgptCodex, &native, &path, true, LIMIT).unwrap();
        let reopened = Login::open(&path, LoginFamily::ChatgptCodex, LIMIT).unwrap();
        assert_eq!(
            reopened.request().await.unwrap().headers()[AUTHORIZATION],
            format!("Bearer {access}")
        );
        assert_eq!(fixture.count(), 1);
    }

    #[tokio::test]
    async fn rotation_is_persisted_and_all_secrets_remain_available() {
        let fixture = Fixture::start(200, "https://auth.x.ai/token").await;
        let dir = tempfile::tempdir().unwrap();
        let login = login(
            dir.path(),
            LoginFamily::ChatgptCodex,
            now().unwrap() + 60,
            &fixture,
        );
        let request = login.request().await.unwrap();
        assert_eq!(request.headers()["chatgpt-account-id"], "account");
        assert_eq!(request.headers()["originator"], "codex_cli_rs");
        let bytes = read_private_file(&login.path, LIMIT).unwrap();
        let record: Store = serde_json::from_slice(&bytes).unwrap();
        assert_eq!(record.refresh_token.text(), "new-refresh");
        assert_eq!(record.access_token.text(), "new-access");
        assert_eq!(record.id_token.as_ref().unwrap().text(), "new-id");
        assert_eq!(
            fs::metadata(sibling(&login.path, ".renewal"))
                .unwrap()
                .len(),
            0
        );
        let mut held = (*login.held_secrets().await).clone();
        held.sort();
        assert_eq!(
            held,
            [
                "account",
                "new-access",
                "new-id",
                "new-refresh",
                "old-access",
                "old-id",
                "old-refresh"
            ]
        );
        drop(login);
        let reopened =
            Login::open(&dir.path().join("login"), LoginFamily::ChatgptCodex, LIMIT).unwrap();
        assert_eq!(
            reopened.request().await.unwrap().headers()[AUTHORIZATION],
            "Bearer new-access"
        );
    }

    #[tokio::test]
    async fn unauthorized_forces_once_and_concurrent_stale_requests_adopt() {
        let fixture = Fixture::start(200, "https://auth.x.ai/token").await;
        let dir = tempfile::tempdir().unwrap();
        let login = login(
            dir.path(),
            LoginFamily::ChatgptCodex,
            now().unwrap() + 3600,
            &fixture,
        );
        let mut first = login.request().await.unwrap();
        let mut second = login.request().await.unwrap();
        assert_eq!(fixture.count(), 0);
        login.after_unauthorized(&mut first).await.unwrap();
        login.after_unauthorized(&mut second).await.unwrap();
        assert_eq!(first.headers()[AUTHORIZATION], "Bearer new-access");
        assert_eq!(second.headers()[AUTHORIZATION], "Bearer new-access");
        assert!(login.after_unauthorized(&mut first).await.is_err());
        assert_eq!(fixture.count(), 1);
        assert_eq!(login.health().await.unwrap().0, LoginHealth::RenewalFailed);
        assert!(login.request().await.is_err());
    }

    #[tokio::test]
    async fn provider_answered_failure_fences_the_account() {
        for status in [400, 401, 500, 302] {
            let fixture = Fixture::start(status, "https://auth.x.ai/token").await;
            let dir = tempfile::tempdir().unwrap();
            let login = login(
                dir.path(),
                LoginFamily::ChatgptCodex,
                now().unwrap() + 60,
                &fixture,
            );
            let error = login.request().await.err().unwrap();
            assert_eq!(error, GatewayError::CredentialUnavailable);
            assert!(!error.to_string().contains("synthetic"));
            assert_eq!(login.health().await.unwrap().0, LoginHealth::LoginRequired);
            assert!(login.request().await.is_err());
            assert_eq!(fixture.count(), 1);
        }
    }

    #[tokio::test]
    async fn connection_refusal_clears_fence_and_next_request_retries() {
        let fixture = Fixture::start(200, "https://auth.x.ai/token").await;
        let dir = tempfile::tempdir().unwrap();
        let login = login(
            dir.path(),
            LoginFamily::ChatgptCodex,
            now().unwrap() + 3600,
            &fixture,
        );
        let mut request = login.request().await.unwrap();
        let listener = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
        let closed = format!("http://{}", listener.local_addr().unwrap());
        drop(listener);
        login.set_test_wire_base_only(&closed);
        assert!(login.after_unauthorized(&mut request).await.is_err());
        assert_eq!(login.health().await.unwrap().0, LoginHealth::RenewalFailed);
        assert_eq!(
            fs::metadata(sibling(&login.path, ".renewal"))
                .unwrap()
                .len(),
            0
        );
        login.set_test_wire_base_only(&fixture.base);
        assert_eq!(
            login.request().await.unwrap().headers()[AUTHORIZATION],
            "Bearer new-access"
        );
        assert_eq!(fixture.count(), 1);
    }

    #[tokio::test]
    async fn codex_renewal_sends_json_and_pinned_identity() {
        let fixture = Fixture::start(200, "https://auth.x.ai/token").await;
        let dir = tempfile::tempdir().unwrap();
        let login = login(
            dir.path(),
            LoginFamily::ChatgptCodex,
            now().unwrap() + 60,
            &fixture,
        );
        login.request().await.unwrap();
        let requests = fixture.requests.lock().unwrap();
        assert_eq!(requests.len(), 1);
        let (headers, body) = &requests[0];
        assert!(headers.starts_with("POST /oauth/token HTTP/1.1\r\n"));
        assert!(headers.contains("content-type: application/json\r\n"));
        assert!(headers.contains("originator: codex_cli_rs\r\n"));
        assert!(headers.contains("user-agent: codex_cli_rs/0.159.1"));
        assert!(!headers.contains("authorization:"));
        assert_eq!(
            body,
            &json!({"grant_type":"refresh_token","client_id":CODEX_CLIENT,"refresh_token":"old-refresh"})
        );
    }

    #[tokio::test]
    async fn grok_discovers_exact_host_then_sends_form_and_family_headers() {
        let fixture = Fixture::start(200, "https://auth.x.ai/token").await;
        let dir = tempfile::tempdir().unwrap();
        let login = login(
            dir.path(),
            LoginFamily::XaiGrok,
            now().unwrap() + 60,
            &fixture,
        );
        assert_eq!(
            login.request().await.unwrap().headers()["x-xai-token-auth"],
            "xai-grok-cli"
        );
        let requests = fixture.requests.lock().unwrap();
        assert_eq!(requests.len(), 2);
        assert!(
            requests[0]
                .0
                .starts_with("GET /.well-known/openid-configuration HTTP/1.1")
        );
        assert_eq!(requests[0].1, Value::Null);
        assert!(requests[1].0.starts_with("POST /token HTTP/1.1"));
        assert!(
            requests[1]
                .0
                .contains("content-type: application/x-www-form-urlencoded\r\n")
        );
        assert_eq!(
            requests[1].1,
            json!(format!(
                "grant_type=refresh_token&client_id={GROK_CLIENT}&refresh_token=old-refresh%2B%26%3D+%2F%C3%A9&principal_type=user&principal_id=principal"
            ))
        );
    }

    #[tokio::test]
    async fn discovery_refuses_untrusted_destinations_before_sending_refresh_token() {
        for endpoint in [
            "https://evil.invalid/token",
            "https://auth.x.ai.evil.invalid/token",
            "http://auth.x.ai/token",
            "https://auth.x.ai:444/token",
            "https://user@auth.x.ai/token",
            "https://auth.x.ai/token#fragment",
        ] {
            let fixture = Fixture::start(200, endpoint).await;
            let dir = tempfile::tempdir().unwrap();
            let login = login(
                dir.path(),
                LoginFamily::XaiGrok,
                now().unwrap() + 60,
                &fixture,
            );
            assert!(login.request().await.is_err(), "accepted {endpoint}");
            assert_eq!(fixture.count(), 0);
            assert_eq!(login.health().await.unwrap().0, LoginHealth::RenewalFailed);
            assert_eq!(
                fs::metadata(sibling(&login.path, ".renewal"))
                    .unwrap()
                    .len(),
                0
            );
        }
    }

    #[tokio::test]
    async fn passthrough_contract_terminal_unauthorized_refusal_requires_import_after_reopen() {
        crate::protect_process().unwrap();
        let directory = tempfile::tempdir().unwrap();
        let path = directory.path().join("login");
        install(
            &path,
            &stored(LoginFamily::ChatgptCodex, now().unwrap() + 3600),
            false,
            LIMIT,
        )
        .unwrap();
        let mut login = Login::open(&path, LoginFamily::ChatgptCodex, LIMIT).unwrap();
        // The real connector targets an absent socket in our own directory.
        // It cannot send a token exchange, so the first failure must clear the fence.
        login.http.client = Client::builder()
            .no_proxy()
            .unix_socket(directory.path().join("absent.sock"))
            .timeout(Duration::from_millis(100))
            .retry(reqwest::retry::never())
            .build()
            .unwrap();
        login.set_test_wire_base_only("http://localhost");
        let mut request = login.request().await.unwrap();
        assert!(login.after_unauthorized(&mut request).await.is_err());
        assert!(fs::read(sibling(&path, ".renewal")).unwrap().is_empty());
        assert!(login.after_unauthorized(&mut request).await.is_err());
        assert_eq!(login.health().await.unwrap().0, LoginHealth::RenewalFailed);
        drop(login);
        let reopened = Login::open(&path, LoginFamily::ChatgptCodex, LIMIT).unwrap();
        assert_eq!(
            reopened.health().await.unwrap().0,
            LoginHealth::LoginRequired
        );
        assert!(reopened.request().await.is_err());
    }

    #[tokio::test]
    async fn terminal_unauthorized_fence_write_failure_still_refuses_new_requests() {
        crate::protect_process().unwrap();
        for seconds in [60, 3600] {
            let directory = tempfile::tempdir().unwrap();
            let path = directory.path().join("login");
            install(
                &path,
                &stored(LoginFamily::ChatgptCodex, now().unwrap() + seconds),
                false,
                LIMIT,
            )
            .unwrap();
            let mut login = Login::open(&path, LoginFamily::ChatgptCodex, LIMIT).unwrap();
            // Start at the second 401 of an already-retried request. This test
            // targets refusal persistence, independent of the exchange fixture.
            let mut request = LoginRequest {
                headers: login
                    .state
                    .lock()
                    .await
                    .store
                    .as_ref()
                    .unwrap()
                    .headers()
                    .unwrap(),
                generation: 0,
                retried: true,
            };
            // Real filesystem I/O fails: the fence descriptor cannot write.
            login.fence = File::open(sibling(&path, ".renewal")).unwrap();
            assert_eq!(
                login.after_unauthorized(&mut request).await,
                Err(UNAVAILABLE)
            );
            assert_eq!(login.health().await.unwrap().0, LoginHealth::RenewalFailed);
            assert!(login.request().await.is_err());
            assert_eq!(login.health().await.unwrap().0, LoginHealth::RenewalFailed);
        }
    }

    #[tokio::test]
    async fn grok_proactively_renews_without_requests_and_releases_store_on_drop() {
        let fixture = Fixture::start(200, "https://auth.x.ai/token").await;
        let dir = tempfile::tempdir().unwrap();
        let expiry = now().unwrap() + 301;
        let login = Arc::new(login(dir.path(), LoginFamily::XaiGrok, expiry, &fixture));
        let mut health = login.health_state.subscribe();
        login.start_proactive_renewal().unwrap();
        tokio::time::timeout(Duration::from_secs(5), async {
            loop {
                let (failure, expires_at, _) = *health.borrow_and_update();
                if failure.is_none() && expires_at > expiry {
                    break;
                }
                health.changed().await.unwrap();
            }
        })
        .await
        .expect("background renewal must complete without a request");
        assert_eq!(fixture.count(), 1);
        let stored: Store =
            serde_json::from_slice(&read_private_file(&dir.path().join("login"), LIMIT).unwrap())
                .unwrap();
        assert!(
            stored.access_token.text() == "new-access",
            "rotated access credential must be persisted"
        );
        assert!(
            stored.refresh_token.text() == "new-refresh",
            "rotated refresh credential must be persisted"
        );
        assert!(stored.expires_at > expiry);
        drop(login);
        let reopened = Login::open(&dir.path().join("login"), LoginFamily::XaiGrok, LIMIT).unwrap();
        assert_eq!(
            reopened.health().await.unwrap(),
            (LoginHealth::Ok, stored.expires_at)
        );
    }

    #[tokio::test]
    async fn grok_health_is_expiring_only_when_renewal_is_due() {
        crate::protect_process().unwrap();
        for (seconds, expected) in [(6 * 60 * 60, LoginHealth::Ok), (300, LoginHealth::Expiring)] {
            let dir = tempfile::tempdir().unwrap();
            let expiry = now().unwrap() + seconds;
            let path = dir.path().join("login");
            install(&path, &stored(LoginFamily::XaiGrok, expiry), false, LIMIT).unwrap();
            let login = Login::open(&path, LoginFamily::XaiGrok, LIMIT).unwrap();
            assert_eq!(login.health().await.unwrap(), (expected, expiry));
        }
    }

    #[tokio::test]
    async fn health_distinguishes_two_day_expiry_without_renewal() {
        crate::protect_process().unwrap();
        for (seconds, expected) in [
            (3 * 24 * 60 * 60, LoginHealth::Ok),
            (2 * 24 * 60 * 60, LoginHealth::Expiring),
        ] {
            let dir = tempfile::tempdir().unwrap();
            let path = dir.path().join("login");
            let expiry = now().unwrap() + seconds;
            install(
                &path,
                &stored(LoginFamily::ChatgptCodex, expiry),
                false,
                LIMIT,
            )
            .unwrap();
            // Health reads only the local store; it needs no provider fixture.
            let login = Login::open(&path, LoginFamily::ChatgptCodex, LIMIT).unwrap();
            let health = login.health().await.unwrap();
            assert_eq!(health, (expected, expiry));
            assert_eq!(
                serde_json::to_value(health.0).unwrap(),
                match expected {
                    LoginHealth::Ok => json!("ok"),
                    _ => json!("expiring"),
                }
            );
        }
    }

    #[tokio::test]
    async fn anthropic_claude_import_native_and_refresh_over_json_exchange() {
        crate::protect_process().unwrap();
        let family: LoginFamily = serde_json::from_str("\"anthropic_claude\"").unwrap();
        let dir = tempfile::tempdir().unwrap();
        let native_path = dir.path().join("native-claude.json");
        let store_path = dir.path().join("claude-login.json");
        let expires_at_ms = (now().unwrap() + 1800) * 1000 + 250;
        let native_json = json!({
            "claudeAiOauth": {
                "accessToken": "synthetic-claude-access",
                "refreshToken": "synthetic-claude-refresh",
                "expiresAt": expires_at_ms,
                "scopes": ["user:inference"],
                "subscriptionType": "max"
            }
        });
        use std::os::unix::fs::PermissionsExt;
        fs::write(&native_path, serde_json::to_vec(&native_json).unwrap()).unwrap();
        fs::set_permissions(&native_path, fs::Permissions::from_mode(0o600)).unwrap();
        import_native(family, &native_path, &store_path, false, LIMIT).unwrap();

        let opened = Login::open(&store_path, family, LIMIT).unwrap();
        let health = opened.health().await.unwrap();
        assert_eq!(health, (LoginHealth::Ok, expires_at_ms / 1000));
        let initial = opened.request().await.unwrap();
        assert_eq!(
            initial.headers()[AUTHORIZATION],
            "Bearer synthetic-claude-access"
        );
        assert_eq!(initial.headers().len(), 1);
        drop(opened);

        let fixture = Fixture::start(200, "").await;
        let expiring_path = dir.path().join("expiring-claude.json");
        install(
            &expiring_path,
            &stored(family, now().unwrap() + 60),
            false,
            LIMIT,
        )
        .unwrap();
        let login = Login::open(&expiring_path, family, LIMIT).unwrap();
        login.test_transport(&fixture.base, Duration::from_secs(5));
        let refreshed = login.request().await.unwrap();
        assert_eq!(refreshed.headers()[AUTHORIZATION], "Bearer new-access");
        assert_eq!(refreshed.headers().len(), 1);
        {
            let requests = fixture.requests.lock().unwrap();
            assert_eq!(requests.len(), 1);
            assert!(
                requests[0]
                    .0
                    .starts_with("POST /v1/oauth/token HTTP/1.1\r\n")
            );
            assert_eq!(
                requests[0].1,
                json!({
                    "grant_type": "refresh_token",
                    "client_id": CLAUDE_CLIENT,
                    "refresh_token": "old-refresh"
                })
            );
        }
        drop(login);

        let reopened = Login::open(&expiring_path, family, LIMIT).unwrap();
        let reused = reopened.request().await.unwrap();
        assert_eq!(reused.headers()[AUTHORIZATION], "Bearer new-access");
    }

    #[tokio::test]
    async fn anthropic_claude_expired_login_dials_unix_connect_proxy() {
        crate::protect_process().unwrap();
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("login");
        let socket = dir.path().join("egress.sock");
        let listener = tokio::net::UnixListener::bind(&socket).unwrap();
        install(
            &path,
            &stored(LoginFamily::AnthropicClaude, now().unwrap() - 1),
            false,
            LIMIT,
        )
        .unwrap();
        let login = Login::open_with_proxy(
            &path,
            LoginFamily::AnthropicClaude,
            LIMIT,
            Some(&format!("unix://{}", socket.display())),
        )
        .unwrap();
        let task = tokio::spawn(async move {
            let (mut unix, _) = listener.accept().await.unwrap();
            let mut head = Vec::new();
            while !head.ends_with(b"\r\n\r\n") {
                head.push(unix.read_u8().await.unwrap());
            }
            assert!(
                String::from_utf8_lossy(&head)
                    .starts_with("CONNECT console.anthropic.com:443 HTTP/1.1\r\n")
            );
            unix.write_all(b"HTTP/1.1 503 Unavailable\r\nContent-Length: 0\r\n\r\n")
                .await
                .unwrap();
        });
        assert!(login.request().await.is_err());
        tokio::time::timeout(Duration::from_secs(3), task)
            .await
            .unwrap()
            .unwrap();
    }
}
