//! Peer-authenticated HTTP forwarding through the runtime's account admission.
//!
//! No-mutation invariant: traffic to external model providers must forward initial and
//! pre-stream caller JSON request bodies and matching client headers unmodified. The
//! gateway only attaches gateway-owned upstream credentials, sets `Accept-Encoding:
//! identity`, and strips hop-by-hop, forwarding, authentication, provider API key,
//! cookie, and `x-symbiotic-*` local headers. Route policies (`allowed_models`) are
//! strictly read-only and never rewrite or re-serialize caller bytes; pre-existing
//! Responses mid-stream continuation retries after partial output (`ItemJoin`) remain
//! the sole authorized exception.
//!
//! Ordering: authenticate peer, parse and match, check credential, acquire adaptive permit and FIFO slot,
//! wait for shared cooldown, renew, pace, recheck cooldown, send. Hold the slot through
//! every retry and the complete filtered response. Dropping a connection drops this
//! entire future, including its admission waiter and upstream request.
//!
//! Responses failures retain provider SSE bytes and order, apart from credential
//! scrubbing. A non-terminal `error` waits for `response.failed`,
//! `response.incomplete` or stream end within the existing byte and timeout limits.
//! A fail decision forwards these events as a 200 SSE stream even before output.
//! The terminal failure supplies the retry code and class when present.
//! Failure warnings use the message `"upstream failure"`; optional `provider_message` contains
//! the full scrubbed provider message from the stream or HTTP error body.
use crate::{
    Gateway, GatewayConfig,
    login::{Login, LoginHealth, LoginRequest},
    secrets::{LoginFamily, SecretSource},
    stream::{ItemJoin, StreamDialect},
};
pub use balance::DecimalAmount;
use chrono::{DateTime, Utc};
#[path = "passthrough_balance.rs"]
mod balance;
#[path = "passthrough_usage.rs"]
mod usage;
use crate::GatewayError;
use crate::unix_connect::{RouteClient, RouteResponse, UnixConnectError};
pub use balance::{BalanceConfig, BalanceProvider, Currency, LowBalance};
use forward::RequestLog;
use reqwest::header::{HeaderMap, HeaderName, HeaderValue};
use serde::{Deserialize, Serialize};
use serde_json::Value;
use std::{
    collections::{HashMap, HashSet},
    path::PathBuf,
    sync::{Arc, Mutex},
    time::Duration,
};
use symbiotic_ai_runtime::model;
use symbiotic_ai_runtime::{
    AccountAdmission, BindingIdentity, ModelQueueConfig, Runtime,
    model::{SecretValue, retry},
};
use symbiotic_core::logging::REQUEST_ID_HEADER;
use tokio::{
    io::{AsyncReadExt, AsyncWriteExt},
    net::{UnixListener, UnixStream},
    sync::{Notify, Semaphore},
};
use tracing::Instrument;

#[path = "passthrough_retry.rs"]
mod retry_policy;
pub use retry_policy::{
    ErrorClass, RetryAction, RetryBackoff, RetryContext, RetryDecision, RetryHook, RetryPolicy,
    RetryRule,
};
#[path = "passthrough_session.rs"]
mod session;
pub use session::NewSessionConfig;
use session::{AccountRetries, SeenSessions};
use symbiotic_ai_runtime::model::item_stream::{ItemEvent, ResponsesAdapter};
use tokio::time::Instant;

type Result<T> = std::result::Result<T, GatewayError>;

/// Configuration for peer-authenticated HTTP/1.1 sockets.
#[derive(Clone, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct PassthroughConfig {
    /// Socket in a provisioned owner-only directory.
    pub socket_path: PathBuf,
    /// Optional Unix HTTP CONNECT egress socket for all routes.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub egress_proxy: Option<String>,
    /// Optional separate socket for a forwarder with trusted run identities.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub forwarder: Option<ForwarderConfig>,
    /// Optional sanitized, atomically replaced health file.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub health_path: Option<PathBuf>,
    /// Maximum handlers, including callers waiting for slots or cooldowns.
    pub max_connections: usize,
    /// Exact caller-method/path bindings.
    pub routes: Vec<PassthroughRoute>,
    /// Named sparse retry overrides, selected by a caller-only header.
    #[serde(default)]
    pub retry_policies: HashMap<String, RetryPolicy>,
}

/// A trusted forwarder channel, isolated by peer user and tenant.
#[derive(Clone, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct ForwarderConfig {
    /// Absolute socket path in a gateway-owned directory of mode 0750 or 02750.
    pub socket_path: PathBuf,
    /// Only this peer user may send `run <identity>\n` followed by HTTP.
    pub peer_uid: u32,
    /// Select only this tenant's routes; records derive tenant from their route.
    pub tenant: String,
}

/// HTTP methods supported by an undecoded route.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum PassthroughMethod {
    /// GET with an optional Content-Length, defaulting to zero.
    Get,
    /// POST with a bounded Content-Length body.
    Post,
}
impl PassthroughMethod {
    fn text(self) -> &'static str {
        match self {
            Self::Get => "GET",
            Self::Post => "POST",
        }
    }
}

/// A route-local message match, used when the provider supplies no `error.code`; it comes before `error.type`.
#[derive(Clone, Debug, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct ErrorMessageRule {
    /// Case-insensitive substring of the provider error message; 1–256 bytes.
    pub contains: String,
    /// Classification code; 1–128 printable ASCII bytes.
    pub code: String,
}

/// How a static credential (`owner_only_file` / `vault_socket`) is injected upstream.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum AuthHeader {
    /// Inject `Authorization: Bearer <secret>` (default).
    #[default]
    Bearer,
    /// Inject `x-api-key: <secret>`.
    XApiKey,
}

/// One exact endpoint with account-owned credentials and limits.
#[derive(Clone, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct PassthroughRoute {
    /// Unique non-secret route name, also used in health.
    pub name: String,
    /// Tenant namespace.
    pub tenant: String,
    /// Concrete account within the tenant.
    pub account: String,
    /// Explicit quota sharing, including across tenants.
    pub account_sharing_key: Option<symbiotic_ai_runtime::AccountSharingKey>,
    /// Exact caller method.
    pub method: PassthroughMethod,
    /// Exact origin-form path without query, fragment, percent or backslash.
    pub path: String,
    /// Exact HTTPS destination; never caller supplied.
    pub destination: String,
    /// Optional override of `passthrough.egress_proxy` for this route and login.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub egress_proxy: Option<String>,
    /// Renewable login, exact static key file, or vault socket.
    pub secret: SecretSource,
    /// Optional header format for static credentials (`bearer` default, or `x_api_key`).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub auth_header: Option<AuthHeader>,
    /// Supported response event dialect.
    pub stream: StreamDialect,
    /// Lowercase request header allowlist, excluding authentication and hop headers.
    pub forward_headers: Vec<String>,
    /// Optional exact caller model allowlist for JSON POST bodies (read-only).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub allowed_models: Option<Vec<String>>,
    /// Lowercase response header allowlist, excluding cookies and hop headers.
    #[serde(default)]
    pub return_headers: Vec<String>,
    /// Maximum buffered caller body bytes.
    pub max_request_bytes: usize,
    /// Maximum upstream body bytes; overflow ends the response.
    pub max_response_bytes: usize,
    /// Provisional retained event-envelope bound per item or SSE event; defaults to 64 MiB.
    #[serde(default = "crate::stream::default_max_held_event_bytes")]
    pub max_held_event_bytes: usize,
    /// Shared account slot cap, required and positive.
    pub max_in_flight: usize,
    /// Shared request pacing, absent means unrestricted.
    pub requests_per_minute: Option<u32>,
    /// Shared burst duration; zero preserves the runtime's one-request default.
    #[serde(default)]
    pub rate_burst_seconds: u64,
    /// Maximum cumulative cooldown wait only; slot and pacing waits are excluded.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub max_queue_wait_seconds: Option<u64>,
    /// Maximum interval between upstream bytes, including response headers.
    pub idle_timeout_seconds: u64,
    /// Adapter code classification extensions.
    #[serde(default)]
    pub error_classes: HashMap<String, ErrorClass>,
    /// Ordered message matches; at most 32, used after `error.code` and before `error.type`.
    #[serde(default)]
    pub error_messages: Vec<ErrorMessageRule>,
    /// Sparse overrides of the default class table.
    #[serde(default)]
    pub retry_policy: RetryPolicy,
    /// Optional route names used only by the switch action, in order.
    #[serde(default)]
    pub fallback_routes: Vec<String>,
    /// Optional provider balance polling and low-balance warning.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub balance: Option<BalanceConfig>,
    /// Optional new-session admission policy.
    #[serde(default)]
    pub new_session: Option<NewSessionConfig>,
}

impl PassthroughRoute {
    fn has_body_policy(&self) -> bool {
        self.allowed_models.is_some()
    }
    /// The account name for records, the quota gate and the core's budgets.
    /// `%` and `/` inside a component are percent-encoded, so `org/team` + `prod`
    /// and `org` + `team/prod` stay distinct, and a shared key never contains a bare `/`.
    pub(crate) fn record_account(&self) -> String {
        let part = |s: &str| s.replace('%', "%25").replace('/', "%2F");
        match &self.account_sharing_key {
            Some(key) => format!("shared:{}", part(&key.0)),
            None => format!("{}/{}", part(&self.tenant), part(&self.account)),
        }
    }
    fn identity(&self) -> BindingIdentity {
        BindingIdentity::new(&self.tenant, &self.name, "passthrough-v1", &self.account)
    }
    fn policy(&self) -> ModelQueueConfig {
        ModelQueueConfig {
            max_in_flight: self.max_in_flight,
            requests_per_minute: self.requests_per_minute,
            rate_burst_seconds: self.rate_burst_seconds,
            ..Default::default()
        }
    }
}

fn valid_model(model: &str) -> bool {
    !model.is_empty()
        && model.trim() == model
        && !model.chars().any(char::is_whitespace)
        && !model.chars().any(char::is_control)
}

fn body_policy_valid(route: &PassthroughRoute) -> bool {
    if route.has_body_policy() && route.method != PassthroughMethod::Post {
        return false;
    }
    if let Some(models) = &route.allowed_models {
        let mut seen = HashSet::new();
        if models.is_empty()
            || models
                .iter()
                .any(|model| !valid_model(model) || !seen.insert(model))
        {
            return false;
        }
    }
    true
}

const MAX_QUERY_BYTES: usize = 256;

fn path_valid(path: &str) -> bool {
    path.starts_with('/')
        && !path.starts_with("//")
        && path
            .bytes()
            .all(|b| (b'!'..=b'~').contains(&b) && !b"?%#\\".contains(&b))
}

fn query_valid(query: &str) -> bool {
    !query.is_empty()
        && query.len() <= MAX_QUERY_BYTES
        && query
            .bytes()
            .all(|b| (b'!'..=b'~').contains(&b) && !b"#\\".contains(&b))
}

#[cfg(kani)]
mod kani_target_proofs {
    use super::*;

    #[kani::proof]
    #[kani::unwind(6)]
    fn prove_path_valid_rejects_protocol_relative_and_control() {
        let len: usize = kani::any();
        kani::assume(len <= 4);
        let mut buf = [0u8; 4];
        for i in 0..4 {
            buf[i] = kani::any();
        }
        if let Ok(s) = std::str::from_utf8(&buf[..len]) {
            let ok = path_valid(s);
            if ok {
                assert!(s.starts_with('/'));
                assert!(!s.starts_with("//"));
                assert!(
                    s.bytes()
                        .all(|b| (b'!'..=b'~').contains(&b) && !b"?%#\\".contains(&b))
                );
            }
        }
    }

    // Short-input (len <= 4) symbolic check; exact 256/257-byte boundary is pinned in
    // `passthrough_tests::anthropic_passthrough`.
    #[kani::proof]
    #[kani::unwind(6)]
    fn prove_query_valid_bounds_and_delimiters() {
        let len: usize = kani::any();
        kani::assume(len <= 4);
        let mut buf = [0u8; 4];
        for i in 0..4 {
            buf[i] = kani::any();
        }
        if let Ok(s) = std::str::from_utf8(&buf[..len]) {
            let ok = query_valid(s);
            if ok {
                assert!(!s.is_empty() && s.len() <= MAX_QUERY_BYTES);
                assert!(
                    s.bytes()
                        .all(|b| (b'!'..=b'~').contains(&b) && !b"#\\".contains(&b))
                );
            }
        }
    }

    #[kani::proof]
    #[kani::unwind(7)]
    fn prove_overlaps_retry_receipt_panic_free() {
        let len: usize = kani::any();
        kani::assume(len <= 5);
        let mut buf = [0u8; 5];
        for i in 0..5 {
            buf[i] = kani::any();
        }
        if let Ok(s) = std::str::from_utf8(&buf[..len]) {
            let _ = overlaps_retry_receipt(s);
        }
    }
}

fn split_request_target(target: &str) -> Option<(&str, Option<&str>)> {
    let (path, query) = match target.split_once('?') {
        Some((path, query)) => {
            if !query_valid(query) {
                return None;
            }
            (path, Some(query))
        }
        None => (target, None),
    };
    path_valid(path).then_some((path, query))
}
fn forbidden_header(name: &str) -> bool {
    matches!(
        name,
        "authorization"
            | "proxy-authorization"
            | "proxy-authenticate"
            | "www-authenticate"
            | "cookie"
            | "cookie2"
            | "set-cookie"
            | "host"
            | "connection"
            | "proxy-connection"
            | "keep-alive"
            | "transfer-encoding"
            | "content-length"
            | "content-encoding"
            | "te"
            | "trailer"
            | "upgrade"
            | "expect"
            | "accept-encoding"
            | "forwarded"
            | "via"
            | "originator"
            | "chatgpt-account-id"
            | "x-api-key"
            | "x-goog-api-key"
            | "x-xai-token-auth"
            | symbiotic_core::logging::REQUEST_ID_HEADER
    ) || name.starts_with("x-forwarded-")
        || name.starts_with("x-symbiotic-")
}
fn header_list_valid(headers: &[String], response: bool) -> bool {
    let mut seen = HashSet::new();
    headers.iter().all(|name| {
        !name.is_empty()
            && name.bytes().all(|b| !b.is_ascii_uppercase())
            && HeaderName::from_bytes(name.as_bytes()).is_ok()
            && !forbidden_header(name)
            && !(response && matches!(name.as_str(), "content-type" | "location"))
            && seen.insert(name)
    })
}

fn valid_forward_header_pattern(pattern: &str) -> bool {
    if pattern == "*" {
        return true;
    }
    if let Some(prefix) = pattern.strip_suffix('*') {
        return !prefix.is_empty()
            && !prefix.contains('*')
            && prefix.bytes().all(|b| !b.is_ascii_uppercase())
            && !prefix.starts_with("x-forwarded-")
            && !prefix.starts_with("x-symbiotic-")
            && HeaderName::from_bytes(format!("{prefix}a").as_bytes()).is_ok();
    }
    !pattern.is_empty()
        && !pattern.contains('*')
        && pattern.bytes().all(|b| !b.is_ascii_uppercase())
        && HeaderName::from_bytes(pattern.as_bytes()).is_ok()
        && !forbidden_header(pattern)
}

fn forward_headers_valid(headers: &[String]) -> bool {
    let mut seen = HashSet::new();
    headers
        .iter()
        .all(|pattern| valid_forward_header_pattern(pattern) && seen.insert(pattern))
}

fn forward_header_allowed(patterns: &[String], name: &str) -> bool {
    patterns.iter().any(|pattern| {
        pattern == "*"
            || pattern
                .strip_suffix('*')
                .is_some_and(|prefix| name.starts_with(prefix))
            || pattern == name
    })
}

pub(crate) type ScopePolicyMap = HashMap<String, (usize, Option<u32>, u64)>;

pub(crate) fn validate(config: &GatewayConfig) -> Result<ScopePolicyMap> {
    let pass = &config.passthrough;
    if pass
        .egress_proxy
        .as_deref()
        .is_some_and(|raw| !crate::unix_egress::valid(raw))
    {
        return Err(GatewayError::InvalidRequest);
    }
    let forwarded = |route: &PassthroughRoute| {
        pass.forwarder
            .as_ref()
            .is_some_and(|f| f.tenant == route.tenant)
    };
    if pass.forwarder.as_ref().is_some_and(|f| {
        !f.socket_path.is_absolute()
            || f.socket_path.parent() == pass.socket_path.parent()
            || [&config.state_dir, &pass.socket_path]
                .into_iter()
                .chain(config.core_socket_path.iter())
                .chain(pass.health_path.iter())
                .chain(pass.routes.iter().map(|r| match &r.secret {
                    SecretSource::LoginFile { path, .. } | SecretSource::OwnerOnlyFile { path } => {
                        path
                    }
                    SecretSource::VaultSocket { socket_path, .. } => socket_path,
                }))
                .any(|p| p == &f.socket_path)
            || f.tenant.trim().is_empty()
            || !pass.routes.iter().any(forwarded)
    }) {
        return Err(GatewayError::InvalidRequest);
    }
    if config
        .core_socket_path
        .as_ref()
        .is_some_and(|path| !path.is_absolute())
        || !pass.socket_path.is_absolute()
        || pass.max_connections == 0
        || pass.max_connections > Semaphore::MAX_PERMITS
        || (pass.routes.is_empty() && config.cli.is_none())
        || (pass.routes.is_empty() && pass.health_path.is_some())
        || pass
            .retry_policies
            .iter()
            .any(|(n, p)| !printable(n.as_bytes(), 128) || !retry_policy::valid(p))
        || pass
            .health_path
            .as_ref()
            .is_some_and(|path| !path.is_absolute() || path == &pass.socket_path)
    {
        return Err(GatewayError::InvalidRequest);
    }
    if let Some(admin) = &config.admin {
        let abs_ok = admin.socket_path.is_absolute()
            && !admin
                .socket_path
                .components()
                .any(|c| matches!(c, std::path::Component::ParentDir))
            && admin.socket_path.file_name().is_some();
        let collides_static = [&config.state_dir, &pass.socket_path]
            .into_iter()
            .chain(config.core_socket_path.iter())
            .chain(pass.health_path.iter())
            .chain(pass.forwarder.iter().map(|f| &f.socket_path))
            .any(|p| p == &admin.socket_path);
        let collides_secret = pass.routes.iter().any(|r| match &r.secret {
            SecretSource::LoginFile { path, .. } | SecretSource::OwnerOnlyFile { path } => {
                let mut fence = path.as_os_str().to_owned();
                fence.push(".renewal");
                let mut lock = path.as_os_str().to_owned();
                lock.push(".lock");
                &admin.socket_path == path
                    || admin.socket_path.as_os_str() == fence
                    || admin.socket_path.as_os_str() == lock
            }
            SecretSource::VaultSocket { socket_path, .. } => &admin.socket_path == socket_path,
        });
        let bad_pins = admin.expected_accounts.iter().any(|(acct, pin)| {
            acct.trim().is_empty()
                || acct.chars().any(|c| c.is_control())
                || pin.is_empty()
                || pin.chars().any(|c| c.is_control() || c.is_whitespace())
        });
        if !abs_ok || collides_static || collides_secret || bad_pins {
            return Err(GatewayError::InvalidRequest);
        }
        let mut acct_cred: HashMap<&str, Option<&PathBuf>> = HashMap::new();
        for route in &pass.routes {
            let cred = match &route.secret {
                SecretSource::LoginFile { path, .. } => Some(path),
                SecretSource::OwnerOnlyFile { .. } | SecretSource::VaultSocket { .. } => None,
            };
            if acct_cred
                .insert(&route.account, cred)
                .is_some_and(|prev| prev != cred)
            {
                return Err(GatewayError::InvalidRequest);
            }
        }
    }
    if let Some(health) = &pass.health_path {
        let sources = pass.routes.iter().map(|r| &r.secret);
        for source in sources {
            match source {
                SecretSource::VaultSocket { socket_path, .. } if health == socket_path => {
                    return Err(GatewayError::InvalidRequest);
                }
                SecretSource::LoginFile { path, .. } | SecretSource::OwnerOnlyFile { path } => {
                    let mut fence = path.as_os_str().to_owned();
                    fence.push(".renewal");
                    let mut lock = path.as_os_str().to_owned();
                    lock.push(".lock");
                    if health == path || health.as_os_str() == fence || health.as_os_str() == lock {
                        return Err(GatewayError::InvalidRequest);
                    }
                }
                SecretSource::VaultSocket { .. } => {}
            }
        }
        if health.starts_with(&config.state_dir) {
            return Err(GatewayError::InvalidRequest);
        }
    }
    let mut names = HashSet::new();
    let mut paths = HashSet::new();
    let mut policies = HashMap::new();
    let mut login_proxies = HashMap::new();
    for route in &pass.routes {
        let proxy = route.egress_proxy.as_ref().or(pass.egress_proxy.as_ref());
        if let SecretSource::LoginFile { path, family } = &route.secret
            && login_proxies
                .insert(path, (*family, proxy))
                .is_some_and(|previous| previous != (*family, proxy))
        {
            return Err(GatewayError::InvalidRequest);
        }
        if route.name.is_empty()
            || route.name.len() > 128
            || !route
                .name
                .bytes()
                .all(|b| b.is_ascii_alphanumeric() || b"_-".contains(&b))
            || !names.insert(&route.name)
            || !paths.insert((forwarded(route), route.method, &route.path))
            || route.tenant.trim().is_empty()
            || route.account.trim().is_empty()
            || !path_valid(&route.path)
            || route
                .egress_proxy
                .as_deref()
                .is_some_and(|raw| !crate::unix_egress::valid(raw))
            || route.max_request_bytes == 0
            || route.max_response_bytes == 0
            || route.max_held_event_bytes == 0
            || route.max_in_flight == 0
            || route.requests_per_minute == Some(0)
            || !body_policy_valid(route)
            || route.idle_timeout_seconds == 0
            || route.error_messages.len() > 32
            || route.error_messages.iter().any(|rule| {
                rule.contains.is_empty()
                    || rule.contains.len() > 256
                    || !printable(rule.code.as_bytes(), 128)
            })
            || !retry_policy::valid(&route.retry_policy)
            || route.fallback_routes.iter().any(|n| {
                !pass.routes.iter().any(|r| {
                    &r.name == n
                        && r.stream == route.stream
                        && r.method == route.method
                        && r.allowed_models == route.allowed_models
                        && forwarded(r) == forwarded(route)
                        && (proxy.is_none()
                            || r.egress_proxy
                                .as_ref()
                                .or(pass.egress_proxy.as_ref())
                                .is_some())
                })
            })
            || route.new_session.as_ref().is_some_and(|c| {
                c.session_headers.is_empty() || !header_list_valid(&c.session_headers, false)
            })
            || !forward_headers_valid(&route.forward_headers)
            || !header_list_valid(&route.return_headers, true)
        {
            return Err(GatewayError::InvalidRequest);
        }
        if route
            .balance
            .as_ref()
            .is_some_and(|b| !b.valid(&route.destination))
        {
            return Err(GatewayError::InvalidRequest);
        }
        route
            .policy()
            .validate()
            .map_err(|_| GatewayError::InvalidRequest)?;
        let url =
            reqwest::Url::parse(&route.destination).map_err(|_| GatewayError::InvalidRequest)?;
        if url.scheme() != "https"
            || url.host_str().is_none()
            || !url.username().is_empty()
            || url.password().is_some()
            || url.query().is_some()
            || url.fragment().is_some()
        {
            return Err(GatewayError::InvalidRequest);
        }
        if !match &route.secret {
            SecretSource::LoginFile { path, .. } | SecretSource::OwnerOnlyFile { path } => {
                path.is_absolute()
            }
            SecretSource::VaultSocket {
                socket_path,
                credential_name,
            } => {
                socket_path.is_absolute()
                    && symbiotic_ai_runtime::vault_socket::valid_credential_name(credential_name)
            }
        } || (route.auth_header.is_some()
            && matches!(route.secret, SecretSource::LoginFile { .. }))
        {
            return Err(GatewayError::InvalidRequest);
        }
        let scope = symbiotic_ai_runtime::account_scope(
            &route.identity(),
            route.account_sharing_key.as_ref(),
        )
        .map_err(|_| GatewayError::InvalidRequest)?;
        let policy = (
            route.max_in_flight,
            route.requests_per_minute,
            route.rate_burst_seconds,
        );
        if policies
            .insert(scope, policy)
            .is_some_and(|existing| existing != policy)
        {
            return Err(GatewayError::InvalidRequest);
        }
    }
    Ok(policies)
}

enum Credential {
    Login(Arc<Login>),
    Static(SecretValue<String>),
}
struct Route {
    config: PassthroughRoute,
    account: AccountAdmission,
    credential: Credential,
    client: RouteClient,
    retries: AccountRetries,
    seen: Mutex<SeenSessions>,
    health: Arc<Mutex<RouteActivity>>,
    balance_refresh: Notify,
}
fn route_client(route: &PassthroughRoute, proxy: Option<&str>) -> Result<RouteClient> {
    if let Some(proxy) = proxy {
        if !crate::unix_egress::valid(proxy) {
            return Err(GatewayError::StateUnavailable);
        }
        return Ok(RouteClient::Proxied(
            crate::unix_connect::UnixConnectClient::new(
                PathBuf::from(&proxy[7..]),
                Duration::from_secs(route.idle_timeout_seconds),
                route.max_in_flight,
            )
            .map_err(|_| GatewayError::StateUnavailable)?,
        ));
    }
    let client = crate::unix_egress::client(
        reqwest::Client::builder()
            .https_only(true)
            .read_timeout(Duration::from_secs(route.idle_timeout_seconds))
            .connect_timeout(Duration::from_secs(route.idle_timeout_seconds))
            .no_gzip()
            .no_brotli()
            .no_deflate()
            .no_zstd()
            .http1_only()
            .no_proxy()
            .redirect(reqwest::redirect::Policy::none())
            .retry(reqwest::retry::never()),
        None,
    )
    .map_err(|_| GatewayError::StateUnavailable)?;
    Ok(RouteClient::Direct(client))
}
pub(crate) struct Passthrough {
    routes: Vec<Route>,
    records: Arc<crate::records::Records>,
    changed: Arc<Notify>,
    retry_policies: HashMap<String, RetryPolicy>,
    pub(crate) retry_hook: Option<RetryHook>,
    #[cfg(test)]
    wire_base: Option<String>,
    clock: symbiotic_queue::jobs::JobClock,
}
impl Passthrough {
    pub(crate) fn open(
        config: &GatewayConfig,
        runtime: &Runtime,
        clock: symbiotic_queue::jobs::JobClock,
    ) -> Result<Self> {
        let pass = &config.passthrough;
        let changed = Arc::new(Notify::new());
        let mut logins: HashMap<PathBuf, (LoginFamily, Option<String>, Arc<Login>)> =
            HashMap::new();
        let mut routes = Vec::new();
        let mut retry_accounts: HashMap<String, Arc<std::sync::atomic::AtomicU32>> = HashMap::new();
        let mut session_accounts: HashMap<String, Arc<session::SessionAdmission>> = HashMap::new();
        let mut concurrency_accounts: HashMap<String, Arc<session::AccountConcurrency>> =
            HashMap::new();
        for config_route in &pass.routes {
            let proxy = config_route
                .egress_proxy
                .as_ref()
                .or(pass.egress_proxy.as_ref());
            let account = runtime
                .account_admission(
                    &config_route.identity(),
                    config_route.account_sharing_key.as_ref(),
                    config_route.policy(),
                )
                .map_err(|_| GatewayError::InvalidRequest)?;
            let credential = match &config_route.secret {
                SecretSource::LoginFile { path, family } => {
                    let entry = match logins.entry(path.clone()) {
                        std::collections::hash_map::Entry::Occupied(entry) => {
                            if entry.get().0 != *family || entry.get().1.as_ref() != proxy {
                                return Err(GatewayError::InvalidRequest);
                            }
                            entry.into_mut()
                        }
                        std::collections::hash_map::Entry::Vacant(entry) => {
                            let mut login = Login::open_optional_with_proxy(
                                path,
                                *family,
                                config.max_secret_bytes,
                                proxy.map(String::as_str),
                                config.admin.is_some(),
                            )?;
                            login.notifications = changed.clone();
                            let login = Arc::new(login);
                            login.start_proactive_renewal()?;
                            entry.insert((*family, proxy.cloned(), login))
                        }
                    };
                    Credential::Login(entry.2.clone())
                }
                SecretSource::OwnerOnlyFile { .. } | SecretSource::VaultSocket { .. } => {
                    let bytes = config_route.secret.load(config.max_secret_bytes)?;
                    let key = SecretValue::new(
                        std::str::from_utf8(&bytes)
                            .map_err(|_| GatewayError::CredentialUnavailable)?
                            .to_owned(),
                    );
                    if key.is_empty() || !key.bytes().all(|b| (b'!'..=b'~').contains(&b)) {
                        return Err(GatewayError::CredentialUnavailable);
                    }
                    Credential::Static(key)
                }
            };
            let client = route_client(config_route, proxy.map(String::as_str))?;
            let scope = symbiotic_ai_runtime::account_scope(
                &config_route.identity(),
                config_route.account_sharing_key.as_ref(),
            )
            .map_err(|_| GatewayError::InvalidRequest)?;
            let session_key = match &config_route.secret {
                SecretSource::LoginFile { path, .. } => format!("login:{}", path.display()),
                _ => scope.clone(),
            };
            let retries = AccountRetries {
                failures: retry_accounts.entry(scope.clone()).or_default().clone(),
                concurrency: concurrency_accounts
                    .entry(scope)
                    .or_insert_with(|| {
                        Arc::new(session::AccountConcurrency::new(config_route.max_in_flight))
                    })
                    .clone(),
                sessions: session_accounts.entry(session_key).or_default().clone(),
            };
            routes.push(Route {
                config: config_route.clone(),
                account,
                credential,
                client,
                retries,
                seen: Default::default(),
                health: Default::default(),
                balance_refresh: Notify::new(),
            });
        }
        Ok(Self {
            records: crate::records::Records::open(config, clock.clone())?,
            routes,
            changed,
            retry_policies: pass.retry_policies.clone(),
            retry_hook: None,
            #[cfg(test)]
            wire_base: None,
            clock,
        })
    }

    pub(crate) fn records_handle(&self) -> Arc<crate::records::Records> {
        self.records.clone()
    }

    pub(crate) fn usage_reader_for_account<'a>(
        &'a self,
        account: &str,
    ) -> Option<crate::records::UsageRead<'a>> {
        self.routes
            .iter()
            .find(|route| {
                route.config.record_account() == account
                    && matches!(
                        (&route.credential, &route.config.secret),
                        (
                            Credential::Login(_),
                            SecretSource::LoginFile {
                                family: LoginFamily::ChatgptCodex,
                                ..
                            }
                        )
                    )
                    && usage::valid_usage_destination(&route.config.destination).is_ok()
            })
            .and_then(|route| self.usage_reader(route))
    }

    pub(crate) fn admin_accounts(&self) -> HashMap<String, Option<Arc<Login>>> {
        let mut map = HashMap::new();
        for route in &self.routes {
            let cred = match &route.credential {
                Credential::Login(login) => Some(login.clone()),
                Credential::Static(_) => None,
            };
            map.entry(route.config.account.clone()).or_insert(cred);
        }
        map
    }

    #[cfg(test)]
    pub(crate) fn set_test_wire_base(&mut self, base: String) {
        self.wire_base = Some(base.clone());
        for route in &mut self.routes {
            if let Credential::Login(login) = &route.credential {
                login.test_transport(&base, Duration::from_secs(5));
            }
            route.client = RouteClient::Direct(
                reqwest::Client::builder()
                    .no_proxy()
                    .no_gzip()
                    .no_brotli()
                    .no_deflate()
                    .redirect(reqwest::redirect::Policy::none())
                    .retry(reqwest::retry::never())
                    .build()
                    .expect("test client"),
            );
        }
    }

    fn now(&self) -> DateTime<Utc> {
        (self.clock)()
    }
}
impl Route {
    async fn secrets(&self) -> SecretValue<Vec<String>> {
        match &self.credential {
            Credential::Login(login) => login.held_secrets().await,
            Credential::Static(key) => SecretValue::new(vec![(**key).clone()]),
        }
    }
    async fn usable(&self) -> Result<()> {
        if let Credential::Login(login) = &self.credential {
            login.usable().await?;
        }
        Ok(())
    }
    async fn headers(&self) -> Result<(HeaderMap, Option<LoginRequest>)> {
        match &self.credential {
            Credential::Login(login) => {
                let request = login.request().await?;
                Ok((request.headers().clone(), Some(request)))
            }
            Credential::Static(key) => {
                let mut headers = HeaderMap::new();
                match self.config.auth_header.unwrap_or_default() {
                    AuthHeader::Bearer => {
                        let mut value = HeaderValue::from_str(&format!("Bearer {}", **key))
                            .map_err(|_| GatewayError::CredentialUnavailable)?;
                        value.set_sensitive(true);
                        headers.insert("authorization", value);
                    }
                    AuthHeader::XApiKey => {
                        let mut value = HeaderValue::from_str(key)
                            .map_err(|_| GatewayError::CredentialUnavailable)?;
                        value.set_sensitive(true);
                        headers.insert("x-api-key", value);
                    }
                }
                Ok((headers, None))
            }
        }
    }
}

/// Bind the configured passthrough socket with the same directory and bind-lock rules.
pub fn bind(process: &Gateway) -> Result<UnixListener> {
    let config = &process.config().passthrough;
    crate::server::bind_path(&config.socket_path)
}

/// Serve HTTP until SIGTERM/SIGINT. Publish `stopping` before closing the listener.
/// Every handler is owned here and cancelled on shutdown or server failure.
pub async fn serve(process: Gateway, listener: UnixListener) -> Result<()> {
    use tokio::signal::unix::{SignalKind, signal};
    let mut term = signal(SignalKind::terminate()).map_err(|_| GatewayError::StateUnavailable)?;
    let mut interrupt =
        signal(SignalKind::interrupt()).map_err(|_| GatewayError::StateUnavailable)?;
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
        current_uid(),
    )
    .await
}

pub(crate) async fn serve_until(
    process: Gateway,
    listener: UnixListener,
    shutdown: impl std::future::Future<Output = Result<()>>,
    owner_uid: u32,
) -> Result<()> {
    let pass = &process.inner.passthrough;
    let config = &process.config().passthrough;
    let forwarder = config
        .forwarder
        .as_ref()
        .map(|f| crate::server::bind_forwarder_path(&f.socket_path))
        .transpose()?;
    let mut cooldown_changes = pass
        .routes
        .first()
        .ok_or(GatewayError::InvalidRequest)?
        .account
        .subscribe_cooldowns();
    pass.publish_health(config, "running").await?;
    let connections = Arc::new(Semaphore::new(config.max_connections));
    let mut handlers = tokio::task::JoinSet::new();
    // Pollers are owned by this server and cancelled when it shuts down or fails.
    let mut balances = tokio::task::JoinSet::new();
    for (index, route) in pass.routes.iter().enumerate() {
        if route.config.balance.is_some() {
            let owner = process.clone();
            balances.spawn(async move {
                let pass = &owner.inner.passthrough;
                pass.balance_loop(&pass.routes[index]).await
            });
        }
    }
    let records = pass.records.clone();
    balances.spawn(async move { records.run().await });
    tokio::pin!(shutdown);
    let mut heartbeat = tokio::time::interval(Duration::from_secs(10));
    loop {
        tokio::select! {
            biased;
            shutdown_result = &mut shutdown => {
                // This awaited durable publication precedes listener drop.
                let stopping_health = pass.publish_health(config, "stopping").await;
                if let Err(ref error) = stopping_health {
                    tracing::warn!(%error, "passthrough stopping health snapshot publication failed");
                }
                handlers.abort_all();
                while handlers.join_next().await.is_some() {}
                pass.records.outbox.flush().await?;
                stopping_health?;
                return shutdown_result;
            }
            _ = heartbeat.tick() => {
                if let Err(error) = pass.publish_health(config, "running").await {
                    tracing::warn!(
                        %error,
                        "passthrough health snapshot publication failed on heartbeat; previous snapshot will age out until storage recovers"
                    );
                }
            }
            () = pass.changed.notified() => {
                if let Err(error) = pass.publish_health(config, "running").await {
                    tracing::warn!(
                        %error,
                        "passthrough health snapshot publication failed on state change; previous snapshot will age out until storage recovers"
                    );
                }
            }
            result = cooldown_changes.changed() => {
                result.map_err(|_| GatewayError::StateUnavailable)?;
                if let Err(error) = pass.publish_health(config, "running").await {
                    tracing::warn!(
                        %error,
                        "passthrough health snapshot publication failed on cooldown change; previous snapshot will age out until storage recovers"
                    );
                }
            }
            Some(result) = balances.join_next(), if !balances.is_empty() => {
                result.map_err(|_| GatewayError::StateUnavailable)??;
            }
            Some(result) = handlers.join_next(), if !handlers.is_empty() => {
                if result.is_err() { return Err(GatewayError::StateUnavailable); }
            }
            accepted = async {
                let permit = connections.clone().acquire_owned().await.map_err(|_| GatewayError::StateUnavailable)?;
                let (accepted, forwarded) = tokio::select! {
                    accepted = listener.accept() => (accepted, false),
                    accepted = async { match &forwarder {
                        Some(listener) => listener.accept().await,
                        None => std::future::pending().await,
                    }} => (accepted, true),
                };
                let (socket, _) = accepted.map_err(|_| GatewayError::Transport)?;
                Ok::<_, GatewayError>((socket, permit, forwarded))
            } => {
                let (socket, permit, forwarded) = accepted?;
                let Ok(peer) = socket.peer_cred() else { continue; };
                let expected = if forwarded { config.forwarder.as_ref().map_or(owner_uid, |f| f.peer_uid) } else { owner_uid };
                if peer.uid() != expected { continue; }
                let process = process.clone();
                handlers.spawn(async move {
                    let _permit = permit;
                    // The handler logs failures inside the request span.
                    let _ = connection(&process, socket, forwarded).await;
                });
            }
        }
    }
}
pub(crate) fn current_uid() -> u32 {
    // SAFETY: geteuid takes no arguments and retains no memory.
    unsafe { libc::geteuid() }
}

fn trim_ows(mut bytes: &[u8]) -> &[u8] {
    while matches!(bytes.first(), Some(b' ' | b'\t')) {
        bytes = &bytes[1..];
    }
    while matches!(bytes.last(), Some(b' ' | b'\t')) {
        bytes = &bytes[..bytes.len() - 1];
    }
    bytes
}

struct Request {
    method: String,
    path: String,
    headers: Vec<(String, Vec<u8>)>,
    length: usize,
}
async fn read_request(socket: &mut UnixStream, max_header_bytes: u32) -> Result<Request> {
    let mut bytes = Vec::new();
    loop {
        if bytes.len() >= max_header_bytes as usize {
            return Err(GatewayError::LimitExceeded);
        }
        bytes.push(
            socket
                .read_u8()
                .await
                .map_err(|_| GatewayError::Transport)?,
        );
        if bytes.ends_with(b"\r\n\r\n") {
            break;
        }
    }
    let lines: Vec<_> = bytes
        .split_inclusive(|b| *b == b'\n')
        .map(|line| {
            line.strip_suffix(b"\r\n")
                .ok_or(GatewayError::InvalidRequest)
        })
        .collect::<Result<_>>()?;
    let first = std::str::from_utf8(lines.first().ok_or(GatewayError::InvalidRequest)?)
        .map_err(|_| GatewayError::InvalidRequest)?;
    let parts: Vec<_> = first.split(' ').collect();
    if parts.len() != 3 || parts[2] != "HTTP/1.1" {
        return Err(GatewayError::InvalidRequest);
    }
    let (method, path) = (parts[0].to_owned(), parts[1].to_owned());
    let mut headers = Vec::new();
    let mut names = HashSet::new();
    for line in lines.iter().skip(1).take(lines.len().saturating_sub(2)) {
        let colon = line
            .iter()
            .position(|b| *b == b':')
            .ok_or(GatewayError::InvalidRequest)?;
        let name = &line[..colon];
        let name = HeaderName::from_bytes(name)
            .map_err(|_| GatewayError::InvalidRequest)?
            .as_str()
            .to_owned();
        if !names.insert(name.clone()) || matches!(name.as_str(), "transfer-encoding" | "expect") {
            return Err(GatewayError::InvalidRequest);
        }
        let value = trim_ows(&line[colon + 1..]);
        if value.contains(&b'\r') || value.contains(&b'\n') {
            return Err(GatewayError::InvalidRequest);
        }
        headers.push((name, value.to_vec()));
    }
    if !names.contains("host") {
        return Err(GatewayError::InvalidRequest);
    }
    let length = headers
        .iter()
        .find(|(k, _)| k == "content-length")
        .map(|(_, v)| v.as_slice())
        .or_else(|| (method == "GET").then_some(b"0".as_slice()))
        .filter(|v| !v.is_empty() && v.iter().all(u8::is_ascii_digit))
        .and_then(|v| std::str::from_utf8(v).ok()?.parse().ok())
        .ok_or(GatewayError::InvalidRequest)?;
    Ok(Request {
        method,
        path,
        headers,
        length,
    })
}

fn policy_media_type(
    headers: &[(String, Vec<u8>)],
) -> std::result::Result<(), (u16, &'static str)> {
    for (name, value) in headers {
        if name == "content-encoding" && !trim_ows(value).eq_ignore_ascii_case(b"identity") {
            return Err((415, "unsupported_content_encoding"));
        }
        if name == "content-type" {
            let media = trim_ows(value.split(|byte| *byte == b';').next().unwrap_or_default());
            let json = media.eq_ignore_ascii_case(b"application/json")
                || (media.len() > b"application/+json".len()
                    && media[..12].eq_ignore_ascii_case(b"application/")
                    && media[12..].to_ascii_lowercase().ends_with(b"+json"));
            if !json {
                return Err((415, "unsupported_media_type"));
            }
        }
    }
    Ok(())
}

fn inspect_json_model(body: &[u8]) -> std::result::Result<Option<String>, (u16, &'static str)> {
    struct ModelVisitor;
    impl<'de> serde::de::Visitor<'de> for ModelVisitor {
        type Value = Option<String>;
        fn expecting(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
            f.write_str("a JSON object")
        }
        fn visit_map<A>(self, mut map: A) -> std::result::Result<Self::Value, A::Error>
        where
            A: serde::de::MapAccess<'de>,
        {
            let mut model: Option<Option<String>> = None;
            while let Some(key) = map.next_key::<String>()? {
                if key == "model" {
                    let value = map.next_value::<Value>()?;
                    if model.is_some() {
                        return Err(serde::de::Error::custom("duplicate model key"));
                    }
                    model = Some(match value {
                        Value::String(s) => Some(s),
                        _ => None,
                    });
                } else {
                    let _ = map.next_value::<serde::de::IgnoredAny>()?;
                }
            }
            Ok(model.flatten())
        }
    }
    let mut de = serde_json::Deserializer::from_slice(body);
    let model = serde::Deserializer::deserialize_any(&mut de, ModelVisitor)
        .map_err(|_| (400, "invalid_json"))?;
    de.end().map_err(|_| (400, "invalid_json"))?;
    Ok(model)
}

fn check_allowed_model(
    route: &PassthroughRoute,
    body: &[u8],
) -> std::result::Result<String, (u16, &'static str)> {
    let model = inspect_json_model(body)?;
    if let Some(models) = &route.allowed_models {
        let Some(model) = model.filter(|model| models.iter().any(|allowed| allowed == model))
        else {
            return Err((403, "model_not_allowed"));
        };
        return Ok(model);
    }
    Ok(model.unwrap_or_default())
}
async fn read_run(socket: &mut UnixStream) -> Result<String> {
    let mut bytes = Vec::new();
    for _ in 0..70 {
        let byte = socket
            .read_u8()
            .await
            .map_err(|_| GatewayError::Transport)?;
        if byte == b'\n' {
            let identity = bytes
                .strip_prefix(b"run ")
                .ok_or(GatewayError::InvalidRequest)?;
            if identity.is_empty()
                || identity.len() > 64
                || !identity
                    .iter()
                    .all(|b| b.is_ascii_alphanumeric() || b"._-".contains(b))
            {
                return Err(GatewayError::InvalidRequest);
            }
            return String::from_utf8(identity.to_vec()).map_err(|_| GatewayError::InvalidRequest);
        }
        bytes.push(byte);
    }
    Err(GatewayError::InvalidRequest)
}
async fn connection(process: &Gateway, mut socket: UnixStream, forwarded: bool) -> Result<()> {
    let mut wait = RequestLog::new();
    if forwarded {
        let run = tokio::time::timeout(
            Duration::from_secs(process.config().io_timeout_seconds),
            read_run(&mut socket),
        )
        .await
        .map_err(|_| GatewayError::Timeout)??;
        wait.request_id = format!("{run}-{}", uuid::Uuid::new_v4().simple());
        wait.span.record("request_id", wait.request_id.as_str());
    }
    let span = wait.span.clone();
    async {
        let result = connection_request(process, socket, wait, forwarded).await;
        if let Err(error) = &result {
            tracing::warn!(code = %error, "passthrough connection ended");
        }
        result
    }
    .instrument(span)
    .await
}
fn overlaps_retry_receipt(id: &str) -> bool {
    id.rsplit_once('.').is_some_and(|(base, suffix)| {
        !base.is_empty()
            && suffix.bytes().all(|byte| byte.is_ascii_digit())
            && !suffix.starts_with('0')
            && suffix.parse::<u32>().is_ok_and(|attempt| attempt >= 2)
    })
}
async fn connection_request(
    process: &Gateway,
    mut socket: UnixStream,
    mut wait: RequestLog,
    forwarded: bool,
) -> Result<()> {
    let timeout = Duration::from_secs(process.config().io_timeout_seconds);
    let request = match tokio::time::timeout(
        timeout,
        read_request(&mut socket, process.config().max_header_bytes),
    )
    .await
    {
        Ok(Ok(request)) => request,
        Ok(Err(GatewayError::Transport)) => return Err(GatewayError::Transport),
        _ => return refuse(process, socket, 400, "invalid_request", wait).await,
    };
    let pass = &process.inner.passthrough;
    let route = pass.routes.iter().find(|route| {
        process
            .config()
            .passthrough
            .forwarder
            .as_ref()
            .is_some_and(|f| f.tenant == route.config.tenant)
            == forwarded
            && split_request_target(&request.path).is_some_and(|(req_path, req_query)| {
                route.config.path == req_path
                    && (req_query.is_none()
                        || route.config.stream == StreamDialect::AnthropicMessages)
            })
            && route.config.method.text() == request.method
    });
    let request_id = request
        .headers
        .iter()
        .find(|(name, _)| !forwarded && name == REQUEST_ID_HEADER)
        .map(|(_, value)| value);
    let mut invalid_id = request_id.is_some_and(|value| !printable(value, 64));
    if let Some(value) = request_id {
        if let Some(route) = route {
            let secrets = route.secrets().await;
            invalid_id = !safe_value(value, &secrets, 64);
        } else {
            // An unmatched request still must not log a configured credential as its ID.
            for route in &pass.routes {
                let secrets = route.secrets().await;
                invalid_id |= !safe_value(value, &secrets, 64);
            }
        }
    }
    let id = request_id
        .filter(|_| !invalid_id)
        .and_then(|value| std::str::from_utf8(value).ok());
    let Some(route) = route else {
        if let Some(id) = id {
            wait.span.record("request_id", id);
            wait.request_id = id.to_owned();
        }
        return refuse(process, socket, 404, "route_not_found", wait).await;
    };
    wait.route = Some(route.config.name.clone());
    wait.account = route.config.record_account();
    wait.record_route = route.config.name.clone();
    // A caller's first-attempt key must not name another request's retry receipt.
    if id.is_some_and(overlaps_retry_receipt) {
        return refuse(process, socket, 400, "request_id_invalid", wait).await;
    }
    if let Some(id) = id {
        wait.span.record("request_id", id);
        wait.request_id = id.to_owned();
    }
    wait.records = Some(pass.records.clone());
    if route.config.has_body_policy() {
        if invalid_id {
            return refuse(process, socket, 400, "request_id_invalid", wait).await;
        }
        if let Err((status, code)) = policy_media_type(&request.headers) {
            return refuse(process, socket, status, code, wait).await;
        }
    }
    if request.length > route.config.max_request_bytes {
        return refuse(process, socket, 413, "request_too_large", wait).await;
    }
    if invalid_id {
        return refuse(process, socket, 400, "request_id_invalid", wait).await;
    }
    let mut body = vec![0; request.length];
    tokio::time::timeout(timeout, socket.read_exact(&mut body))
        .await
        .map_err(|_| GatewayError::Transport)?
        .map_err(|_| GatewayError::Transport)?;
    if route.config.has_body_policy() {
        match check_allowed_model(&route.config, &body) {
            Ok(model) => wait.model = model,
            Err((status, code)) => return refuse(process, socket, status, code, wait).await,
        }
    } else {
        wait.model = serde_json::from_slice::<serde_json::Value>(&body)
            .ok()
            .and_then(|v| v["model"].as_str().map(str::to_owned))
            .unwrap_or_default();
    }
    let (mut read, mut write) = socket.into_split();
    // One request per connection. EOF or extra caller bytes cancel the entire work.
    let cancelled = async {
        let mut byte = [0];
        let _ = read.read(&mut byte).await;
    };
    let result = tokio::select! {
        biased;
        () = cancelled => Ok(()),
        result = pass.forward(route, &request, body, &mut write, id, &mut wait) => result,
    };
    let _ = write.shutdown().await;
    if let Err(error) = &result {
        // These errors carry only static diagnostics, never provider data.
        wait.outcome = error.to_string();
    }
    result
}

fn route_http_error(error: UnixConnectError) -> GatewayError {
    match error {
        UnixConnectError::Timeout => GatewayError::Timeout,
        UnixConnectError::Direct(error) => http_error(error),
        _ => GatewayError::Transport,
    }
}

fn http_error(error: reqwest::Error) -> GatewayError {
    if error.is_timeout() {
        GatewayError::Timeout
    } else {
        GatewayError::Transport
    }
}

fn printable(value: &[u8], max: usize) -> bool {
    !value.is_empty() && value.len() <= max && value.iter().all(|b| (b' '..=b'~').contains(b))
}
fn contains_secret(value: &[u8], secrets: &[String]) -> bool {
    secrets.iter().filter(|s| !s.is_empty()).any(|s| {
        symbiotic_ai_runtime::model::credential_encodings(s).map_or(true, |variants| {
            variants
                .iter()
                .any(|s| value.windows(s.len()).any(|part| part == s.as_bytes()))
        })
    })
}
fn safe_value(value: &[u8], secrets: &[String], max: usize) -> bool {
    printable(value, max) && !contains_secret(value, secrets)
}

pub(crate) fn anthropic_rate_header(name: &str) -> bool {
    name.starts_with("anthropic-ratelimit-") || name == "anthropic-organization-id"
}

pub(crate) fn rate_header(name: &str) -> bool {
    name == "retry-after"
        || name.starts_with("x-ratelimit-")
        || anthropic_rate_header(name)
        || ResponsesAdapter::rate_header(name)
}

fn returned(
    route: &PassthroughRoute,
    upstream: &HeaderMap,
    secrets: &[String],
    status: u16,
) -> Vec<(String, String)> {
    upstream
        .iter()
        .filter_map(|(name, value)| {
            let name = name.as_str();
            let rate = ResponsesAdapter::rate_header(name)
                || anthropic_rate_header(name)
                || (matches!(status, 429 | 503) && rate_header(name));
            if forbidden_header(name)
                || contains_secret(name.as_bytes(), secrets)
                || !(rate || route.return_headers.iter().any(|h| h == name))
                || !safe_value(value.as_bytes(), secrets, if rate { 256 } else { 8192 })
            {
                return None;
            }
            Some((name.to_owned(), value.to_str().ok()?.to_owned()))
        })
        .collect()
}
async fn head(
    write: &mut (impl tokio::io::AsyncWrite + Unpin),
    status: u16,
    content_type: &str,
    headers: &[(String, String)],
) -> Result<()> {
    let mut bytes = format!(
        "HTTP/1.1 {status} Response\r\nConnection: close\r\nTransfer-Encoding: chunked\r\nContent-Type: {content_type}\r\n"
    );
    for (name, value) in headers {
        bytes.push_str(name);
        bytes.push_str(": ");
        bytes.push_str(value);
        bytes.push_str("\r\n");
    }
    if !headers
        .iter()
        .any(|(name, _)| name == "x-symbiotic-queue-waited-ms")
    {
        bytes.push_str("x-symbiotic-queue-waited-ms: 0\r\n");
    }
    bytes.push_str("\r\n");
    write
        .write_all(bytes.as_bytes())
        .await
        .map_err(|_| GatewayError::Transport)
}
async fn chunk(write: &mut (impl tokio::io::AsyncWrite + Unpin), bytes: &[u8]) -> Result<()> {
    if bytes.is_empty() {
        return Ok(());
    }
    write
        .write_all(format!("{:x}\r\n", bytes.len()).as_bytes())
        .await
        .map_err(|_| GatewayError::Transport)?;
    write
        .write_all(bytes)
        .await
        .map_err(|_| GatewayError::Transport)?;
    write
        .write_all(b"\r\n")
        .await
        .map_err(|_| GatewayError::Transport)
}
async fn finish(write: &mut (impl tokio::io::AsyncWrite + Unpin)) -> Result<()> {
    write
        .write_all(b"0\r\n\r\n")
        .await
        .map_err(|_| GatewayError::Transport)
}
/// Answer before the request body is read, then drain the caller's unread bytes.
/// Closing a Unix stream with unread input resets the peer on Linux, which can
/// discard this response before the caller reads it.
async fn refuse(
    process: &Gateway,
    mut socket: UnixStream,
    status: u16,
    code: &str,
    mut wait: RequestLog,
) -> Result<()> {
    wait.outcome = code.into();
    fixed(&mut socket, status, code, &[]).await?;
    wait.status = Some(status);
    drop(wait);
    let _ = socket.shutdown().await;
    let unread = u64::from(process.config().max_header_bytes);
    let timeout = Duration::from_secs(process.config().io_timeout_seconds);
    let _ = tokio::time::timeout(
        timeout,
        tokio::io::copy(&mut (&mut socket).take(unread), &mut tokio::io::sink()),
    )
    .await;
    Ok(())
}
async fn fixed(
    write: &mut (impl tokio::io::AsyncWrite + Unpin),
    status: u16,
    code: &str,
    headers: &[(String, String)],
) -> Result<()> {
    head(write, status, "application/json", headers).await?;
    chunk(
        write,
        format!("{{\"error\":{{\"code\":\"{code}\"}}}}").as_bytes(),
    )
    .await?;
    finish(write).await
}

#[path = "passthrough_forward.rs"]
mod forward;

#[path = "passthrough_health.rs"]
mod health;
use health::RouteActivity;

#[cfg(test)]
#[path = "passthrough_tests/mod.rs"]
mod tests;
