//! Real Unix sockets and loopback providers. Only URL/TLS mapping is test injected.
use super::*;

mod anthropic_passthrough;
mod core_forwarding;
mod logging_and_chat;
mod model_policy;
mod quota_and_forwarder;
mod retries_and_errors;

use serde_json::{Value, json};
use std::{fs, os::unix::fs::PermissionsExt, sync::atomic::Ordering};
use tokio::sync::{mpsc, oneshot};

#[path = "../../../test-support/clock.rs"]
mod test_clock;

async fn advance_clock(duration: Duration) {
    tokio::time::pause();
    tokio::time::advance(duration).await;
    tokio::time::resume();
}

const KEY: &str = "synthetic-passthrough-secret";

struct Reply {
    status: u16,
    headers: Vec<(String, String)>,
    body: Vec<u8>,
}
impl Reply {
    fn json() -> Self {
        Self {
            status: 200,
            headers: vec![("content-type".into(), "application/json".into())],
            body: br#"{"result":"ok"}"#.to_vec(),
        }
    }
    fn status(status: u16) -> Self {
        Self {
            status,
            headers: Vec::new(),
            body: b"discarded upstream body".to_vec(),
        }
    }
    fn rate(seconds: u64) -> Self {
        Self {
            status: 429,
            headers: vec![
                ("retry-after".into(), seconds.to_string()),
                ("x-ratelimit-remaining".into(), "0".into()),
            ],
            body: Vec::new(),
        }
    }
}
struct Upstream {
    head: String,
    body: Vec<u8>,
    reply: oneshot::Sender<Reply>,
}
struct Fixture {
    idle_timeout: Option<Duration>,
    base: String,
    incoming: mpsc::Receiver<Upstream>,
    body_hold: Arc<Mutex<Option<oneshot::Receiver<()>>>>,
    task: tokio::task::JoinHandle<()>,
}
impl Drop for Fixture {
    fn drop(&mut self) {
        self.task.abort();
    }
}
impl Fixture {
    fn without_provider() -> Self {
        let (send, incoming) = mpsc::channel(1);
        Self {
            idle_timeout: None,
            base: "http://127.0.0.1:1".into(),
            incoming,
            body_hold: Arc::new(Mutex::new(None)),
            task: tokio::spawn(async move {
                let _send = send;
                std::future::pending::<()>().await;
            }),
        }
    }
    async fn start() -> Self {
        Self::at("127.0.0.1:0").await
    }
    async fn at(address: &str) -> Self {
        let listener = tokio::net::TcpListener::bind(address).await.unwrap();
        let base = format!("http://{}", listener.local_addr().unwrap());
        let (send, incoming) = mpsc::channel(32);
        let body_hold = Arc::new(Mutex::new(None::<oneshot::Receiver<()>>));
        let pending_hold = body_hold.clone();
        let task = tokio::spawn(async move {
            let mut tasks = tokio::task::JoinSet::new();
            loop {
                tokio::select! {
                    accepted = listener.accept() => {
                        let (mut stream, _) = accepted.unwrap();
                        stream.set_nodelay(true).unwrap();
                        let send = send.clone();
                        let pending_hold = pending_hold.clone();
                        tasks.spawn(async move {
                            let mut bytes = Vec::new();
                            while !bytes.ends_with(b"\r\n\r\n") { bytes.push(stream.read_u8().await.unwrap()); }
                            let head = String::from_utf8(bytes).unwrap();
                            let length = head.lines().find_map(|line| line.strip_prefix("content-length: ")).unwrap_or("0").parse().unwrap();
                            let mut body = vec![0; length];
                            stream.read_exact(&mut body).await.unwrap();
                            let (reply, receive) = oneshot::channel();
                            send.send(Upstream { head, body, reply }).await.unwrap();
                            let Ok(reply) = receive.await else { return; };
                            let mut head = format!("HTTP/1.1 {} Fixture\r\nContent-Length: {}\r\nConnection: close\r\n", reply.status, reply.body.len());
                            for (name, value) in reply.headers { head.push_str(&format!("{name}: {value}\r\n")); }
                            head.push_str("\r\n");
                            let _ = stream.write_all(head.as_bytes()).await;
                            let _ = stream.flush().await;
                            let hold = pending_hold.lock().unwrap().take();
                            if let Some(hold) = hold {
                                let _ = hold.await;
                            }
                            let _ = stream.write_all(&reply.body).await;
                        });
                    }
                    _ = tasks.join_next(), if !tasks.is_empty() => {},
                }
            }
        });
        Self {
            idle_timeout: None,
            base,
            incoming,
            body_hold,
            task,
        }
    }
    fn hold_next_body(&self) -> oneshot::Sender<()> {
        let (release, hold) = oneshot::channel();
        assert!(self.body_hold.lock().unwrap().replace(hold).is_none());
        release
    }
    async fn next(&mut self) -> Upstream {
        tokio::time::timeout(Duration::from_secs(3), self.incoming.recv())
            .await
            .unwrap()
            .unwrap()
    }
}
struct Harness {
    process: Gateway,
    task: tokio::task::JoinHandle<Result<()>>,
    stop: Option<oneshot::Sender<()>>,
    _dir: tempfile::TempDir,
}
impl Drop for Harness {
    fn drop(&mut self) {
        self.task.abort();
    }
}
fn write_private(path: &std::path::Path, bytes: &[u8]) {
    fs::write(path, bytes).unwrap();
    fs::set_permissions(path, fs::Permissions::from_mode(0o600)).unwrap();
}
pub(super) fn config(dir: &std::path::Path) -> GatewayConfig {
    fs::set_permissions(dir, fs::Permissions::from_mode(0o700)).unwrap();
    serde_json::from_value(json!({
        "state_dir":dir.join("state"),"core_socket_path":dir.join("core.sock"),
        "max_secret_bytes":65536,"max_header_bytes":8388608,"io_timeout_seconds":2,
        "passthrough":{"socket_path":dir.join("pass.sock"),"health_path":dir.join("health.json"),"max_connections":16,
        "routes":[{"name":"responses","tenant":"tenant","account":"account","account_sharing_key":null,
            "method":"post","path":"/v1/responses","destination":"https://provider.invalid/answer",
            "secret":{"backend":"owner_only_file","path":dir.join("key")},"stream":"openai_responses",
            "forward_headers":["content-type","session-id","x-codex-turn-state","x-codex-window-id","x-test"],
            "return_headers":["x-codex-turn-state","x-request-id"],"max_request_bytes":65536,"max_response_bytes":65536,
            "max_in_flight":2,"requests_per_minute":null,"idle_timeout_seconds":1}]}
    })).unwrap()
}
pub(super) fn open(config: GatewayConfig) -> Result<Gateway> {
    open_with_clock(config, test_clock::clock())
}
fn open_with_clock(
    config: GatewayConfig,
    clock: symbiotic_queue::jobs::JobClock,
) -> Result<Gateway> {
    let key = config.state_dir.parent().unwrap().join("key");
    if config
        .passthrough
        .routes
        .iter()
        .any(|route| matches!(&route.secret, SecretSource::OwnerOnlyFile { path } if path == &key))
    {
        write_private(&key, KEY.as_bytes());
    }
    Gateway::open_with_clock(config, clock)
}
impl Harness {
    async fn start(fixture: &Fixture, change: impl FnOnce(&mut GatewayConfig)) -> Self {
        Self::with_hook(fixture, change, None).await
    }
    async fn with_hook(
        fixture: &Fixture,
        change: impl FnOnce(&mut GatewayConfig),
        hook: Option<RetryHook>,
    ) -> Self {
        Self::with_clock(fixture, change, hook, None).await
    }
    async fn with_clock(
        fixture: &Fixture,
        change: impl FnOnce(&mut GatewayConfig),
        hook: Option<RetryHook>,
        clock: Option<Arc<dyn Fn() -> DateTime<Utc> + Send + Sync>>,
    ) -> Self {
        let dir = tempfile::tempdir().unwrap();
        let mut config = config(dir.path());
        change(&mut config);
        let mut process = open_with_clock(config, clock.unwrap_or_else(test_clock::clock)).unwrap();
        if let Some(hook) = hook {
            process = process.with_retry_hook(hook).unwrap();
        }
        let pass = &mut Arc::get_mut(&mut process.inner).unwrap().passthrough;
        pass.wire_base = Some(fixture.base.clone());
        for mut route in std::mem::take(&mut pass.routes) {
            route.client = RouteClient::Direct(
                reqwest::Client::builder()
                    .no_proxy()
                    .no_gzip()
                    .no_brotli()
                    .no_deflate()
                    .no_zstd()
                    .http1_only()
                    .redirect(reqwest::redirect::Policy::none())
                    .retry(reqwest::retry::never())
                    .read_timeout(
                        fixture
                            .idle_timeout
                            .unwrap_or(Duration::from_secs(route.config.idle_timeout_seconds)),
                    )
                    .connect_timeout(Duration::from_secs(route.config.idle_timeout_seconds))
                    .build()
                    .unwrap(),
            );
            route.credential = match route.credential {
                Credential::Login(login) => {
                    // Unwrap also detaches the idle task's weak reference before
                    // installing the fixture transport and restarting renewal.
                    let mut login = Arc::try_unwrap(login).ok().unwrap();
                    login.test_transport(
                        &fixture.base,
                        fixture.idle_timeout.unwrap_or(Duration::from_secs(2)),
                    );
                    let login = Arc::new(login);
                    login.start_proactive_renewal().unwrap();
                    Credential::Login(login)
                }
                credential => credential,
            };
            pass.routes.push(route);
        }
        let listener = bind(&process).unwrap();
        let (stop, stopped) = oneshot::channel();
        let owner = process.clone();
        let task = tokio::spawn(serve_until(
            owner,
            listener,
            async {
                let _ = stopped.await;
                Ok(())
            },
            current_uid(),
        ));
        let result = Self {
            process,
            task,
            stop: Some(stop),
            _dir: dir,
        };
        result
            .health_where(|value| value["state"] == "running")
            .await;
        result
    }
    fn path(&self) -> &std::path::Path {
        &self.process.config().passthrough.socket_path
    }
    fn account(&self) -> AccountAdmission {
        self.process.inner.passthrough.routes[0].account.clone()
    }
    async fn connect(&self, path: &str, body: &[u8], extra: &str) -> UnixStream {
        let mut socket = UnixStream::connect(self.path()).await.unwrap();
        let head = format!(
            "POST {path} HTTP/1.1\r\nHost: ignored.invalid\r\nContent-Length: {}\r\n{extra}\r\n",
            body.len()
        );
        socket.write_all(head.as_bytes()).await.unwrap();
        socket.write_all(body).await.unwrap();
        socket
    }
    async fn call(&self) -> tokio::task::JoinHandle<Vec<u8>> {
        let socket = self.connect("/v1/responses", b"{}", "").await;
        tokio::spawn(read(socket))
    }
    async fn health_where(&self, predicate: impl Fn(&Value) -> bool) -> Value {
        let path = self
            .process
            .config()
            .passthrough
            .health_path
            .as_ref()
            .unwrap();
        tokio::time::timeout(Duration::from_secs(2), async {
            loop {
                if let Ok(bytes) = fs::read(path) {
                    let health: Value =
                        serde_json::from_slice(&bytes).expect("atomic complete JSON");
                    if predicate(&health) {
                        return health;
                    }
                }
                tokio::time::sleep(Duration::from_millis(1)).await;
            }
        })
        .await
        .unwrap()
    }
}
async fn read(mut socket: UnixStream) -> Vec<u8> {
    let mut bytes = Vec::new();
    tokio::time::timeout(Duration::from_secs(4), socket.read_to_end(&mut bytes))
        .await
        .unwrap()
        .unwrap();
    bytes
}
fn decoded(bytes: &[u8]) -> (u16, String, Vec<u8>) {
    let split = bytes.windows(4).position(|v| v == b"\r\n\r\n").unwrap() + 4;
    let head = String::from_utf8(bytes[..split].to_vec()).unwrap();
    let status = head.split(' ').nth(1).unwrap().parse().unwrap();
    let mut rest = &bytes[split..];
    let mut body = Vec::new();
    loop {
        let end = rest
            .windows(2)
            .position(|v| v == b"\r\n")
            .expect("complete chunk");
        let size = usize::from_str_radix(std::str::from_utf8(&rest[..end]).unwrap(), 16).unwrap();
        rest = &rest[end + 2..];
        if size == 0 {
            assert_eq!(rest, b"\r\n");
            break;
        }
        body.extend_from_slice(&rest[..size]);
        assert_eq!(&rest[size..size + 2], b"\r\n");
        rest = &rest[size + 2..];
    }
    assert!(head.contains("Connection: close\r\n"));
    (status, head.to_ascii_lowercase(), body)
}

fn login_config(config: &mut GatewayConfig) {
    let path = config.state_dir.parent().unwrap().join("login.json");
    let now = Utc::now().timestamp() as u64;
    write_private(&path,serde_json::to_string(&json!({"version":1,"family":"chatgpt_codex","issuer":"https://auth.openai.com","client_id":"app_EMoamEEZ73f0CkXaXp7hrann","access_token":"synthetic-old-access","refresh_token":"synthetic-old-refresh","id_token":"synthetic-old-id","account_id":"synthetic-account","principal_type":null,"principal_id":null,"expires_at":now+3600})).unwrap().as_bytes());
    config.passthrough.routes[0].secret = SecretSource::LoginFile {
        path,
        family: LoginFamily::ChatgptCodex,
    };
}
fn renewal() -> Reply {
    let mut reply = Reply::json();
    reply.body=serde_json::to_vec(&json!({"access_token":"synthetic-new-access","refresh_token":"synthetic-new-refresh","expires_in":3600})).unwrap();
    reply
}

#[derive(Clone, Default)]
struct LogCapture(Arc<Mutex<Vec<u8>>>);
impl std::io::Write for LogCapture {
    fn write(&mut self, bytes: &[u8]) -> std::io::Result<usize> {
        self.0.lock().unwrap().extend_from_slice(bytes);
        Ok(bytes.len())
    }
    fn flush(&mut self) -> std::io::Result<()> {
        Ok(())
    }
}
impl LogCapture {
    /// Capture this thread's events with the production format and `directives`.
    fn install(directives: &str) -> (Self, tracing::subscriber::DefaultGuard) {
        let capture = Self::default();
        let writer = capture.clone();
        let subscriber =
            symbiotic_core::logging::subscriber(directives, move || writer.clone()).unwrap();
        // With exactly one registered dispatcher, tracing-core caches a new callsite's
        // interest from the registering thread's default: another test thread without a
        // subscriber would disable the callsite for every thread. A second, permanent
        // dispatcher makes interest per thread.
        static SECOND: std::sync::OnceLock<tracing::Dispatch> = std::sync::OnceLock::new();
        SECOND.get_or_init(|| tracing::Dispatch::new(tracing::subscriber::NoSubscriber::default()));
        let guard = tracing::subscriber::set_default(subscriber);
        (capture, guard)
    }
    fn lines(&self) -> Vec<Value> {
        let bytes = self.0.lock().unwrap();
        let output = std::str::from_utf8(&bytes).unwrap();
        for secret in [
            KEY,
            "synthetic-body-token",
            "discarded upstream body",
            "synthetic-old-access",
            "synthetic-old-refresh",
            "synthetic-old-id",
        ] {
            assert!(
                !output.contains(secret),
                "sensitive fixture content in logs"
            );
        }
        output
            .lines()
            .map(|line| serde_json::from_str(line).unwrap())
            .collect()
    }
}

fn chat_config(config: &mut GatewayConfig) {
    let route = &mut config.passthrough.routes[0];
    route.stream = StreamDialect::OpenaiChatCompletions;
    route.path = "/v1/chat/completions".into();
}
fn chat_reply(stream: bool, usage: bool) -> Reply {
    let mut value = json!({"id":"synthetic-chat","model":"synthetic-model","echo":KEY,"choices":[{"index":0,"message":{"content":"answer"},"finish_reason":"stop"}]});
    if usage {
        value["usage"] = json!({"prompt_tokens":7,"completion_tokens":3,"prompt_tokens_details":{"cached_tokens":2},"completion_tokens_details":{"reasoning_tokens":1}});
    }
    Reply {
        status: 200,
        headers: vec![(
            "content-type".into(),
            if stream {
                "text/event-stream"
            } else {
                "application/json"
            }
            .into(),
        )],
        body: if stream {
            let mut wire = String::from(
                "data: {\"choices\":[{\"index\":0,\"delta\":{\"content\":\"answer\"},\"finish_reason\":null}]}\n\ndata: {\"choices\":[{\"index\":0,\"delta\":{},\"finish_reason\":\"stop\"}]}\n\n",
            );
            if usage {
                value["choices"] = json!([]);
                wire.push_str(&format!("data: {value}\n\n"));
            }
            wire.push_str("data: [DONE]\n\n");
            wire.into_bytes()
        } else {
            serde_json::to_vec(&value).unwrap()
        },
    }
}
async fn request_records(harness: &Harness) -> Vec<Value> {
    harness
        .process
        .inner
        .passthrough
        .records
        .outbox
        .flush()
        .await
        .unwrap();
    let conn = rusqlite::Connection::open(harness.process.config().state_dir.join("outbox.sqlite"))
        .unwrap();
    conn.prepare("SELECT record FROM outbox ORDER BY seq")
        .unwrap()
        .query_map([], |r| r.get::<_, String>(0))
        .unwrap()
        .map(|r| serde_json::from_str(&r.unwrap()).unwrap())
        .collect()
}

#[path = "../request_record_tests.rs"]
mod request_record_tests;

fn quota_config(config: &mut GatewayConfig) {
    let mut route = serde_json::to_value(&config.passthrough.routes[0]).unwrap();
    route["error_classes"] = json!({
        "exceeded_current_quota_error":"final",
        "provider_quota_exhausted":"final",
        "provider_risk_control":"final"
    });
    route["error_messages"] = json!([
        {"contains":"usage limit","code":"provider_quota_exhausted"},
        {"contains":"token plan has been exhausted","code":"provider_quota_exhausted"},
        {"contains":"concurrent request limit","code":"provider_risk_control"}
    ]);
    config.passthrough.routes[0] = serde_json::from_value(route).unwrap();
}

async fn chat_stream_fixture() -> (Fixture, mpsc::Sender<Vec<u8>>) {
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let base = format!("http://{}", listener.local_addr().unwrap());
    let (send, incoming) = mpsc::channel(1);
    let (progress, mut chunks) = mpsc::channel::<Vec<u8>>(1);
    let task = tokio::spawn(async move {
        let _send = send;
        let (mut stream, _) = listener.accept().await.unwrap();
        let mut head = Vec::new();
        while !head.ends_with(b"\r\n\r\n") {
            head.push(stream.read_u8().await.unwrap());
        }
        let mut body = [0; 2];
        stream.read_exact(&mut body).await.unwrap();
        stream
            .write_all(
                b"HTTP/1.1 200 OK\r\nContent-Type: text/event-stream\r\nConnection: close\r\n\r\n",
            )
            .await
            .unwrap();
        while let Some(bytes) = chunks.recv().await {
            stream.write_all(&bytes).await.unwrap();
        }
    });
    (
        Fixture {
            idle_timeout: None,
            base,
            incoming,
            body_hold: Arc::new(Mutex::new(None)),
            task,
        },
        progress,
    )
}

fn balance_config(config: &mut GatewayConfig) {
    chat_config(config);
    let route = &mut config.passthrough.routes[0];
    route.destination = "https://api.deepseek.com/chat/completions".into();
    route.balance=Some(serde_json::from_value(json!({"provider":"deepseek","interval_seconds":10,"debounce_seconds":1,"low_balance":{"currency":"USD","amount":"5"}})).unwrap());
}

fn balance_reply(amount: &str, available: bool) -> Reply {
    Reply {status:200,headers:vec![("content-type".into(),"application/json".into())],body:serde_json::to_vec(&json!({"is_available":available,"balance_infos":[{"currency":"CNY","total_balance":"110.00","granted_balance":"10.00","topped_up_balance":"100.00"},{"currency":"USD","total_balance":amount,"granted_balance":"0","topped_up_balance":amount}]})).unwrap()}
}

async fn waiting_ids(harness: &Harness, ids: &[&str]) {
    harness
        .health_where(|h| {
            let waiting = h["routes"][0]["waiting"].as_array().unwrap();
            ids.iter()
                .all(|id| waiting.iter().any(|w| w["request_id"] == *id))
        })
        .await;
}

#[test]
fn vault_socket_source_validates_and_loads() {
    use std::io::{Read, Write};
    use std::os::unix::net::UnixListener;
    let dir = tempfile::tempdir().unwrap();
    let socket_dir = dir.path().join("vault");
    fs::create_dir(&socket_dir).unwrap();
    fs::set_permissions(&socket_dir, fs::Permissions::from_mode(0o700)).unwrap();
    let socket_path = socket_dir.join("entry.sock");
    let source = SecretSource::VaultSocket {
        socket_path: socket_path.clone(),
        credential_name: "entry".into(),
    };
    let encoded = serde_json::to_value(&source).unwrap();
    assert_eq!(encoded["backend"], "vault_socket");
    assert_eq!(format!("{source:?}"), "VaultSocket { .. }");
    let decoded: SecretSource = serde_json::from_value(encoded.clone()).unwrap();
    assert_eq!(serde_json::to_value(decoded).unwrap(), encoded);
    let mut unexpected = encoded;
    unexpected["extra"] = json!(true);
    assert!(serde_json::from_value::<SecretSource>(unexpected).is_err());

    let mut conf = config(dir.path());
    conf.passthrough.routes[0].secret = source.clone();
    assert!(super::validate(&conf).is_ok());
    for name in [".", "..", "bad/name", "bad name"] {
        conf.passthrough.routes[0].secret = SecretSource::VaultSocket {
            socket_path: socket_path.clone(),
            credential_name: name.into(),
        };
        assert!(super::validate(&conf).is_err());
    }
    conf.passthrough.routes[0].secret = source.clone();
    conf.passthrough.health_path = Some(socket_path.clone());
    assert!(super::validate(&conf).is_err());
    conf.passthrough.health_path = Some(dir.path().join("health.json"));
    conf.passthrough.forwarder = Some(ForwarderConfig {
        socket_path: socket_path.clone(),
        peer_uid: 1,
        tenant: "tenant".into(),
    });
    assert!(super::validate(&conf).is_err());
    conf.passthrough.forwarder = None;
    conf.passthrough.routes[0].secret = SecretSource::VaultSocket {
        socket_path: "relative.sock".into(),
        credential_name: "entry".into(),
    };
    assert!(super::validate(&conf).is_err());

    let listener = UnixListener::bind(&socket_path).unwrap();
    fs::set_permissions(&socket_path, fs::Permissions::from_mode(0o600)).unwrap();
    let server = std::thread::spawn(move || {
        let (mut stream, _) = listener.accept().unwrap();
        let mut length = [0; 4];
        stream.read_exact(&mut length).unwrap();
        let mut body = vec![0; u32::from_be_bytes(length) as usize];
        stream.read_exact(&mut body).unwrap();
        let request: Value = serde_json::from_slice(&body).unwrap();
        assert_eq!(request, json!({"version":1,"credential_id":"entry"}));
        stream.write_all(&9u32.to_be_bytes()).unwrap();
        stream.write_all(b"fake-key!").unwrap();
    });
    crate::protect_process().unwrap();
    assert_eq!(&*source.load(64).unwrap(), b"fake-key!");
    server.join().unwrap();
}
