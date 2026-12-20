//! Real Unix sockets and loopback providers. Only URL/TLS mapping is test injected.
use super::*;
use serde_json::{Value, json};
use std::{fs, os::unix::fs::PermissionsExt, sync::atomic::Ordering};
use tokio::sync::{mpsc, oneshot};

#[path = "../../test-support/clock.rs"]
mod test_clock;

async fn advance_clock(duration: Duration) {
    tokio::time::pause();
    tokio::time::advance(duration).await;
    tokio::time::resume();
}

const KEY: &str = "synthetic-passthrough-secret";

#[tokio::test]
async fn unix_egress_proxy_connects_to_original_tls_host_and_rejects_bad_tls() {
    let dir = tempfile::tempdir().unwrap();
    let socket = dir.path().join("egress.sock");
    let listener = UnixListener::bind(&socket).unwrap();
    let mut config = config(dir.path());
    config.passthrough.egress_proxy = Some(format!("unix://{}", socket.display()));
    let gateway = open(config).unwrap();
    let client = gateway.inner.passthrough.routes[0].client.clone();
    let task = tokio::spawn(async move {
        let (mut unix, _) = listener.accept().await.unwrap();
        let mut head = Vec::new();
        while !head.ends_with(b"\r\n\r\n") {
            head.push(unix.read_u8().await.unwrap());
        }
        assert!(
            String::from_utf8_lossy(&head).starts_with("CONNECT provider.invalid:443 HTTP/1.1\r\n")
        );
        unix.write_all(b"HTTP/1.1 200 Connection Established\r\n\r\n")
            .await
            .unwrap();
        let mut record = [0u8; 5];
        unix.read_exact(&mut record).await.unwrap();
        assert_eq!(record[0], 22);
        let mut hello = vec![0u8; usize::from(u16::from_be_bytes([record[3], record[4]]))];
        unix.read_exact(&mut hello).await.unwrap();
        assert!(
            hello
                .windows(b"provider.invalid".len())
                .any(|w| w == b"provider.invalid")
        );
        // A plaintext reply cannot satisfy the upstream TLS handshake.
        unix.write_all(b"HTTP/1.1 200 OK\r\n\r\n").await.unwrap();
    });
    assert!(
        client
            .get("https://provider.invalid/answer")
            .send()
            .await
            .is_err()
    );
    tokio::time::timeout(Duration::from_secs(3), task)
        .await
        .unwrap()
        .unwrap();
}

#[tokio::test]
async fn unix_egress_proxy_rejection_and_missing_socket_never_dial_direct() {
    let dir = tempfile::tempdir().unwrap();
    let socket = dir.path().join("egress.sock");
    let listener = UnixListener::bind(&socket).unwrap();
    let mut config = config(dir.path());
    config.passthrough.egress_proxy = Some(format!("unix://{}", socket.display()));
    let gateway = open(config).unwrap();
    let client = gateway.inner.passthrough.routes[0].client.clone();
    let direct = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let url = format!(
        "https://127.0.0.1:{}/answer",
        direct.local_addr().unwrap().port()
    );
    let task = tokio::spawn(async move {
        let (mut unix, _) = listener.accept().await.unwrap();
        let mut head = Vec::new();
        while !head.ends_with(b"\r\n\r\n") {
            head.push(unix.read_u8().await.unwrap());
        }
        assert!(String::from_utf8_lossy(&head).starts_with("CONNECT 127.0.0.1:"));
        unix.write_all(b"HTTP/1.1 403 Forbidden\r\nContent-Length: 0\r\n\r\n")
            .await
            .unwrap();
    });
    assert!(client.get(&url).send().await.is_err());
    tokio::time::timeout(Duration::from_secs(3), task)
        .await
        .unwrap()
        .unwrap();
    fs::remove_file(&socket).unwrap();
    assert!(client.get(&url).send().await.is_err());
    assert!(
        tokio::time::timeout(Duration::from_millis(100), direct.accept())
            .await
            .is_err()
    );
}
#[tokio::test]
async fn proxied_passthrough_route_reuses_pooled_connect_tunnel_across_sends() {
    use tokio::io::{AsyncReadExt as _, AsyncWriteExt as _};
    let dir = tempfile::tempdir().unwrap();
    let socket = dir.path().join("egress.sock");
    let listener = UnixListener::bind(&socket).unwrap();
    let mut cfg = config(dir.path());
    cfg.core_socket_path = None;
    cfg.passthrough.egress_proxy = Some(format!("unix://{}", socket.display()));
    let mut process = open(cfg).unwrap();
    Arc::get_mut(&mut process.inner).unwrap().passthrough.routes[0].client =
        crate::unix_connect::RouteClient::Proxied(crate::unix_connect::tests::client(socket));
    let server = tokio::spawn(async move {
        let (mut unix, _) = listener.accept().await.unwrap();
        let mut head = Vec::new();
        while !head.ends_with(b"\r\n\r\n") {
            head.push(unix.read_u8().await.unwrap());
        }
        assert!(
            String::from_utf8_lossy(&head).starts_with("CONNECT provider.invalid:443 HTTP/1.1\r\n")
        );
        unix.write_all(b"HTTP/1.1 200 Connection Established\r\n\r\n")
            .await
            .unwrap();
        let tls_cfg = crate::unix_connect::tests::server_config(
            crate::unix_connect::tests::PROVIDER_CERT,
            crate::unix_connect::tests::PROVIDER_KEY,
        );
        let mut tls = tokio_rustls::TlsAcceptor::from(tls_cfg)
            .accept(unix)
            .await
            .unwrap();
        for _ in 0..2 {
            let mut req = Vec::new();
            while !req.ends_with(b"\r\n\r\n") {
                req.push(tls.read_u8().await.unwrap());
            }
            let mut body = [0u8; 2];
            tls.read_exact(&mut body).await.unwrap();
            tls.write_all(b"HTTP/1.1 200 OK\r\nContent-Type: application/json\r\nContent-Length: 15\r\n\r\n{\"result\":\"ok\"}").await.unwrap();
        }
    });
    for _ in 0..2 {
        let (mut caller, srv) = UnixStream::pair().unwrap();
        caller
            .write_all(b"POST /v1/responses HTTP/1.1\r\nHost: local\r\nContent-Length: 2\r\n\r\n{}")
            .await
            .unwrap();
        let owner = process.clone();
        let handler = tokio::spawn(async move { connection(&owner, srv, false).await });
        assert_eq!(decoded(&read(caller).await).0, 200);
        handler.await.unwrap().unwrap();
    }
    tokio::time::timeout(Duration::from_secs(3), server)
        .await
        .unwrap()
        .unwrap();
}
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

#[tokio::test]
async fn forwarding_preserves_body_and_only_allowed_headers_and_scrubs_return_headers() {
    let mut fixture = Fixture::start().await;
    let harness = Harness::start(&fixture, |config| {
        config.passthrough.routes[0]
            .forward_headers
            .extend(["x-long", "x-empty", "x-nonascii"].map(str::to_owned));
    })
    .await;
    let body = b"{ \"input\" : \"unchanged\" }\n";
    // This valid block exceeds the removed draft64KiB limit but fits the configured frame.
    let padding = (0..9)
        .map(|i| format!("X-Padding-{i}: {}\r\n", "v".repeat(8192)))
        .collect::<String>();
    let extra = format!(
        "Authorization: Bearer attacker\r\nCookie: attacker\r\nX-Forwarded-For: attacker\r\nSession-Id: session\r\nX-Codex-Turn-State: turn\r\nX-Codex-Window-Id: window\r\nX-Test: \x0bdrop\r\nX-Unlisted: drop\r\nX-Long: {}\r\nX-Empty:\r\nX-Nonascii: é\r\n{padding}",
        "v".repeat(8193)
    );
    let socket = harness.connect("/v1/responses", body, &extra).await;
    let reply = tokio::spawn(read(socket));
    let upstream = fixture.next().await;
    assert_eq!(upstream.body, body);
    assert!(
        upstream
            .head
            .contains(&format!("authorization: Bearer {KEY}\r\n"))
    );
    for line in [
        "session-id: session\r\n",
        "x-codex-turn-state: turn\r\n",
        "x-codex-window-id: window\r\n",
        "accept-encoding: identity\r\n",
    ] {
        assert!(upstream.head.contains(line), "{line}");
    }
    for value in [
        "attacker",
        "x-unlisted",
        "x-test:",
        "x-long:",
        "x-empty:",
        "x-nonascii:",
        "x-padding-",
    ] {
        assert!(!upstream.head.contains(value));
    }
    let mut answer = Reply::json();
    answer.headers.extend([
        ("x-codex-turn-state".into(), "next-turn".into()),
        ("x-request-id".into(), KEY.into()),
        ("set-cookie".into(), "discard".into()),
    ]);
    upstream.reply.send(answer).ok().unwrap();
    let (status, head, body) = decoded(&reply.await.unwrap());
    assert_eq!(status, 200);
    assert!(head.contains("x-codex-turn-state: next-turn\r\n"));
    assert!(!head.contains(KEY));
    assert!(!head.contains("set-cookie"));
    assert!(!head.contains("x-request-id"));
    assert_eq!(body, br#"{"result":"ok"}"#);
}

#[tokio::test]
async fn unmatched_and_ambiguous_requests_never_reach_provider() {
    let mut fixture = Fixture::start().await;
    let harness = Harness::start(&fixture, |_| {}).await;
    for path in [
        "/unknown",
        "/v1/responses?query",
        "/v1/%72esponses",
        "//v1/responses",
        "/v1/responses#fragment",
        "/v1/\\responses",
    ] {
        let (status, _, body) = decoded(&read(harness.connect(path, b"{}", "").await).await);
        assert_eq!(status, 404);
        assert_eq!(body, br#"{"error":{"code":"route_not_found"}}"#);
    }
    for extra in [
        "Content-Length: 2\r\n",
        "Transfer-Encoding: chunked\r\n",
        "Expect: 100-continue\r\n",
        "Session-Id: one\r\nsession-id: two\r\n",
    ] {
        assert_eq!(
            decoded(&read(harness.connect("/v1/responses", b"{}", extra).await).await).0,
            400
        );
    }
    assert!(fixture.incoming.try_recv().is_err());
}

#[tokio::test]
async fn redirects_and_provider_failures_return_fixed_bodies_and_safe_headers() {
    let mut fixture = Fixture::start().await;
    let harness = Harness::start(&fixture, |c| {
        c.passthrough.routes[0].retry_policy.insert(
            ErrorClass::Server,
            RetryRule {
                action: RetryAction::Fail,
                max_attempts: None,
                backoff: Default::default(),
            },
        );
    })
    .await;
    for status in [302, 401, 403, 500, 503] {
        let call = harness.call().await;
        let upstream = fixture.next().await;
        let mut answer = Reply::status(status);
        answer.headers = vec![
            ("location".into(), format!("{}/stolen", fixture.base)),
            ("set-cookie".into(), KEY.into()),
            ("x-codex-turn-state".into(), "state".into()),
            ("x-ratelimit-remaining".into(), "0".into()),
        ];
        upstream.reply.send(answer).ok().unwrap();
        let (actual, head, body) = decoded(&call.await.unwrap());
        assert_eq!(actual, status);
        assert_eq!(body, br#"{"error":{"code":"upstream_status"}}"#);
        assert_eq!(head.contains("x-codex-turn-state: state"), status != 401);
        assert!(!head.contains("location:"));
        assert!(!head.contains("set-cookie"));
        assert_eq!(head.contains("x-ratelimit-remaining:"), status == 503);
        assert!(fixture.incoming.try_recv().is_err());
    }
}

#[tokio::test]
async fn rate_limit_waits_and_resends_identical_body_without_exposing_429() {
    let mut fixture = Fixture::start().await;
    let harness = Harness::start(&fixture, |_| {}).await;
    let call = harness.call().await;
    let first = fixture.next().await;
    let body = first.body.clone();
    let before = Instant::now();
    first.reply.send(Reply::rate(1)).ok().unwrap();
    harness
        .health_where(|h| !h["routes"][0]["cooldown_until"].is_null())
        .await;
    let second = harness.call().await;
    assert!(
        tokio::time::timeout(Duration::from_millis(40), fixture.incoming.recv())
            .await
            .is_err()
    );
    advance_clock(Duration::from_secs(1)).await;
    let resend = fixture.next().await;
    assert!(before.elapsed() >= Duration::from_millis(900));
    assert_eq!(resend.body, body);
    resend.reply.send(Reply::json()).ok().unwrap();
    fixture.next().await.reply.send(Reply::json()).ok().unwrap();
    assert_eq!(decoded(&call.await.unwrap()).0, 200);
    assert_eq!(decoded(&second.await.unwrap()).0, 200);
}

#[tokio::test]
async fn concurrent_429s_both_wait_and_resend_under_the_shared_deadline() {
    let mut fixture = Fixture::start().await;
    let harness = Harness::start(&fixture, |_| {}).await;
    let a = harness.call().await;
    let b = harness.call().await;
    let first = fixture.next().await;
    let second = fixture.next().await;
    first.reply.send(Reply::rate(1)).ok().unwrap();
    second.reply.send(Reply::rate(1)).ok().unwrap();
    harness
        .health_where(|h| h["routes"][0]["retried_events"]["429"] == 2)
        .await;
    assert!(
        tokio::time::timeout(Duration::from_millis(40), fixture.incoming.recv())
            .await
            .is_err()
    );
    advance_clock(Duration::from_secs(1)).await;
    for _ in 0..2 {
        fixture.next().await.reply.send(Reply::json()).ok().unwrap();
    }
    assert_eq!(decoded(&a.await.unwrap()).0, 200);
    assert_eq!(decoded(&b.await.unwrap()).0, 200);
}

#[tokio::test]
async fn five_callers_share_two_slots_and_slot_wait_never_uses_cooldown_budget() {
    let mut fixture = Fixture::start().await;
    let harness = Harness::start(&fixture, |c| {
        c.passthrough.routes[0].max_queue_wait_seconds = Some(0)
    })
    .await;
    let mut calls = Vec::new();
    for _ in 0..5 {
        calls.push(harness.call().await);
    }
    let first = fixture.next().await;
    let second = fixture.next().await;
    assert!(
        tokio::time::timeout(Duration::from_millis(40), fixture.incoming.recv())
            .await
            .is_err()
    );
    first.reply.send(Reply::json()).ok().unwrap();
    for _ in 0..3 {
        fixture.next().await.reply.send(Reply::json()).ok().unwrap();
    }
    second.reply.send(Reply::json()).ok().unwrap();
    for call in calls {
        assert_eq!(decoded(&call.await.unwrap()).0, 200);
    }
}

#[tokio::test]
async fn a_cooldown_recorded_during_slot_wait_is_checked_before_dispatch() {
    let mut fixture = Fixture::start().await;
    let harness = Harness::start(&fixture, |c| c.passthrough.routes[0].max_in_flight = 1).await;
    let first = harness.call().await;
    let upstream = fixture.next().await;
    let second = harness.call().await;
    upstream.reply.send(Reply::rate(1)).ok().unwrap();
    harness
        .health_where(|h| !h["routes"][0]["cooldown_until"].is_null())
        .await;
    assert!(
        tokio::time::timeout(Duration::from_millis(40), fixture.incoming.recv())
            .await
            .is_err()
    );
    advance_clock(Duration::from_secs(1)).await;
    fixture.next().await.reply.send(Reply::json()).ok().unwrap();
    fixture.next().await.reply.send(Reply::json()).ok().unwrap();
    assert_eq!(decoded(&first.await.unwrap()).0, 200);
    assert_eq!(decoded(&second.await.unwrap()).0, 200);
}

#[tokio::test]
async fn disconnect_during_slot_or_cooldown_wait_cancels_without_sending() {
    let mut fixture = Fixture::start().await;
    let harness = Harness::start(&fixture, |c| c.passthrough.routes[0].max_in_flight = 1).await;
    let slot = harness.account().acquire().await.unwrap();
    let pending = harness.connect("/v1/responses", b"{}", "").await;
    drop(pending);
    drop(slot);
    harness
        .account()
        .note_cooldown(Utc::now() + chrono::Duration::milliseconds(100))
        .await
        .unwrap();
    let pending = harness.connect("/v1/responses", b"{}", "").await;
    drop(pending);
    assert!(
        tokio::time::timeout(Duration::from_millis(160), fixture.incoming.recv())
            .await
            .is_err()
    );
    let call = harness.call().await;
    fixture.next().await.reply.send(Reply::json()).ok().unwrap();
    assert_eq!(decoded(&call.await.unwrap()).0, 200);
}

#[tokio::test]
async fn maximum_cooldown_wait_returns_fixed_429_and_rounded_remaining_retry_after() {
    let mut fixture = Fixture::start().await;
    let harness = Harness::start(&fixture, |c| {
        c.passthrough.routes[0].max_queue_wait_seconds = Some(1)
    })
    .await;
    let call = tokio::spawn(read(
        harness
            .connect(
                "/v1/responses",
                b"{}",
                "x-symbiotic-request-id: synthetic-wait\r\n",
            )
            .await,
    ));
    let upstream = fixture.next().await;
    let mut answer = Reply::rate(10);
    answer.headers.push(("set-cookie".into(), KEY.into()));
    answer
        .headers
        .push(("x-codex-turn-state".into(), "held-answer".into()));
    upstream.reply.send(answer).ok().unwrap();
    harness
        .health_where(|h| !h["routes"][0]["waiting"].as_array().unwrap().is_empty())
        .await;
    advance_clock(Duration::from_secs(1)).await;
    let (status, head, body) = decoded(&call.await.unwrap());
    assert_eq!(status, 429);
    assert_eq!(body, br#"{"error":{"code":"rate_limited"}}"#);
    assert!(head.contains("retry-after: 9\r\n"));
    assert!(!head.contains("x-ratelimit-remaining:"));
    assert!(!head.contains("x-codex-turn-state"));
    assert!(!head.contains("set-cookie"));
    assert!(fixture.incoming.try_recv().is_err());
}

#[tokio::test]
async fn passthrough_contract_retry_after_rounds_fractional_seconds_up() {
    let directory = tempfile::tempdir().unwrap();
    let mut settings = config(directory.path());
    settings.passthrough.routes[0].max_queue_wait_seconds = Some(0);
    let frozen_at = Utc::now() + chrono::Duration::seconds(60);
    let mut process = open_with_clock(settings, Arc::new(move || frozen_at)).unwrap();
    let pass = &mut Arc::get_mut(&mut process.inner).unwrap().passthrough;
    let account = pass.routes[0].account.clone();
    for (nanoseconds, seconds) in [(1, 1), (1_000_000_000, 1), (1_000_000_001, 2)] {
        account
            .note_cooldown(frozen_at + chrono::Duration::nanoseconds(nanoseconds))
            .await
            .unwrap();
        let (mut caller, server) = UnixStream::pair().unwrap();
        caller
            .write_all(b"POST /v1/responses HTTP/1.1\r\nHost: local\r\nContent-Length: 0\r\n\r\n")
            .await
            .unwrap();
        let owner = process.clone();
        let handler = tokio::spawn(async move { connection(&owner, server, false).await });
        let (status, headers, body) = decoded(&read(caller).await);
        assert_eq!(status, 429);
        assert!(
            headers.contains(&format!("retry-after: {seconds}\r\n")),
            "{headers}"
        );
        assert_eq!(body, br#"{"error":{"code":"rate_limited"}}"#);
        handler.await.unwrap().unwrap();
    }
}

#[tokio::test]
async fn gateway_connect_retry_after_is_capped_at_five_seconds() {
    let directory = tempfile::tempdir().unwrap();
    let proxy_path = directory.path().join("egress.sock");
    let proxy = tokio::net::UnixListener::bind(&proxy_path).unwrap();
    let mut settings = config(directory.path());
    settings.core_socket_path = None;
    settings.passthrough.egress_proxy = Some(format!("unix://{}", proxy_path.display()));
    settings.passthrough.routes[0].max_queue_wait_seconds = Some(0);
    let frozen_at = Utc::now() + chrono::Duration::seconds(60);
    let process = open_with_clock(settings, Arc::new(move || frozen_at)).unwrap();
    let (mut caller, server) = UnixStream::pair().unwrap();
    let request = async {
        caller
            .write_all(b"POST /v1/responses HTTP/1.1\r\nHost: local\r\nContent-Length: 2\r\n\r\n{}")
            .await
            .unwrap();
        let owner = process.clone();
        let handler = tokio::spawn(async move { connection(&owner, server, false).await });
        let reply = read(caller).await;
        handler.await.unwrap().unwrap();
        reply
    };
    let proxy_exchange = async {
        let (mut tunnel, _) = proxy.accept().await.unwrap();
        let mut head = Vec::new();
        while !head.ends_with(b"\r\n\r\n") {
            head.push(tunnel.read_u8().await.unwrap());
        }
        assert!(
            String::from_utf8_lossy(&head).starts_with("CONNECT provider.invalid:443 HTTP/1.1\r\n"),
            "{}",
            String::from_utf8_lossy(&head)
        );
        tunnel
            .write_all(b"HTTP/1.1 429 Rejected\r\nRetry-After: 30\r\nContent-Length: 0\r\n\r\n")
            .await
            .unwrap();
    };
    let (reply, ()) = tokio::time::timeout(Duration::from_secs(3), async {
        tokio::join!(request, proxy_exchange)
    })
    .await
    .expect("capped retry check must return promptly");
    let (status, headers, body) = decoded(&reply);
    assert_eq!(status, 429);
    assert!(headers.contains("retry-after: 5\r\n"), "{headers}");
    assert_eq!(body, br#"{"error":{"code":"rate_limited"}}"#);
}

#[tokio::test]
async fn invalid_content_encoding_and_type_and_response_overflow_end_without_final_chunk() {
    let mut fixture = Fixture::start().await;
    let harness =
        Harness::start(&fixture, |c| c.passthrough.routes[0].max_response_bytes = 8).await;
    for headers in [
        vec![("content-type".into(), "text/plain".into())],
        vec![
            ("content-type".into(), "application/json".into()),
            ("content-encoding".into(), "gzip".into()),
        ],
        vec![("content-type".into(), "application/json".into())],
        vec![],
    ] {
        let call = harness.call().await;
        let upstream = fixture.next().await;
        let mut reply = Reply::json();
        reply.headers = headers;
        upstream.reply.send(reply).ok().unwrap();
        let response = call.await.unwrap();
        assert_eq!(decoded(&response).0, 502);
    }
}

#[tokio::test]
async fn upstream_idle_timeout_with_fail_policy_releases_the_shared_slot() {
    let mut fixture = Fixture::start().await;
    fixture.idle_timeout = Some(Duration::from_secs(2));
    let harness = Harness::start(&fixture, |c| {
        c.passthrough.routes[0].max_in_flight = 1;
        c.passthrough.routes[0].retry_policy.insert(
            ErrorClass::Network,
            RetryRule {
                action: RetryAction::Fail,
                max_attempts: None,
                backoff: Default::default(),
            },
        );
    })
    .await;
    let call = harness.call().await;
    let held = fixture.next().await;
    advance_clock(fixture.idle_timeout.unwrap()).await;
    assert_eq!(decoded(&call.await.unwrap()).0, 502);
    drop(held);
    let next = harness.call().await;
    fixture.next().await.reply.send(Reply::json()).ok().unwrap();
    assert_eq!(decoded(&next.await.unwrap()).0, 200);
}

#[tokio::test]
async fn cooldown_is_durable_across_runtime_restart() {
    let mut fixture = Fixture::start().await;
    let now = Arc::new(std::sync::atomic::AtomicI64::new(
        (Utc::now() + chrono::Duration::days(1)).timestamp_millis(),
    ));
    let clock: symbiotic_queue::jobs::JobClock = {
        let now = now.clone();
        Arc::new(move || DateTime::from_timestamp_millis(now.load(Ordering::SeqCst)).unwrap())
    };
    let mut harness = Harness::with_clock(
        &fixture,
        |config| config.passthrough.routes[0].max_queue_wait_seconds = Some(0),
        None,
        Some(clock.clone()),
    )
    .await;
    let config = harness.process.config().clone();
    let until = clock() + chrono::Duration::seconds(1);
    harness.account().note_cooldown(until).await.unwrap();
    harness.task.abort();
    let _ = (&mut harness.task).await;
    let retained = std::mem::replace(&mut harness._dir, tempfile::tempdir().unwrap());
    drop(harness);
    let mut process = open_with_clock(config, clock).unwrap();
    let pass = &mut Arc::get_mut(&mut process.inner).unwrap().passthrough;
    pass.wire_base = Some(fixture.base.clone());
    for route in &mut pass.routes {
        route.client = RouteClient::Direct(
            reqwest::Client::builder()
                .no_proxy()
                .redirect(reqwest::redirect::Policy::none())
                .retry(reqwest::retry::never())
                .read_timeout(Duration::from_secs(1))
                .build()
                .unwrap(),
        );
    }
    let listener = bind(&process).unwrap();
    let owner = process.clone();
    let task = tokio::spawn(serve_until(
        owner,
        listener,
        std::future::pending(),
        current_uid(),
    ));
    let restarted = Harness {
        process,
        task,
        stop: None,
        _dir: retained,
    };
    assert_eq!(
        restarted
            .account()
            .cooldown_until()
            .await
            .unwrap()
            .unwrap()
            .timestamp(),
        until.timestamp()
    );
    let refused = restarted.call().await;
    let (status, headers, body) = decoded(&refused.await.unwrap());
    assert_eq!(status, 429);
    assert!(headers.contains("retry-after: 1\r\n"), "{headers}");
    assert_eq!(body, br#"{"error":{"code":"rate_limited"}}"#);
    assert!(fixture.incoming.try_recv().is_err());
    now.fetch_add(1_000, Ordering::SeqCst);
    let mut call = restarted.call().await;
    let upstream = tokio::select! {
        upstream = fixture.next() => upstream,
        response = &mut call => panic!("expired durable cooldown refused dispatch: {:?}", decoded(&response.unwrap())),
    };
    assert!(
        restarted.process.inner.passthrough.now() >= until,
        "restarted process dispatched inside its durable cooldown"
    );
    upstream.reply.send(Reply::json()).ok().unwrap();
    assert_eq!(decoded(&call.await.unwrap()).0, 200);
}

#[tokio::test(start_paused = true)]
async fn health_heartbeat_replaces_complete_sanitized_json_and_stopping_precedes_close() {
    let fixture = Fixture::without_provider();
    let mut harness = Harness::start(&fixture, |_| {}).await;
    let config = &harness.process.config().passthrough;
    let path = config.health_path.as_ref().unwrap();
    let initial = harness.health_where(|h| h["state"] == "running").await;
    assert_eq!(
        initial,
        json!({"version":1,"state":"running","updated_at":initial["updated_at"],"routes":[{"name":"responses","login":"static","expires_at":null,"cooldown_until":null,"retried_events":{},"waiting":[],"rate_limits":{},"rate_limits_seen_at":null,"new_session_hold_until":null,"balance":null}]})
    );
    assert_eq!(
        fs::metadata(path).unwrap().permissions().mode() & 0o777,
        0o640
    );
    fs::write(path, b"{\"updated_at\":0}").unwrap();
    tokio::time::advance(Duration::from_secs(10)).await;
    harness.health_where(|h| h["updated_at"] != 0).await;
    harness.stop.take().unwrap().send(()).unwrap();
    let stopping = harness.health_where(|h| h["state"] == "stopping").await;
    assert!(!stopping.to_string().contains(KEY));
    assert_eq!((&mut harness.task).await.unwrap(), Ok(()));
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
#[tokio::test]
async fn unauthorized_renews_and_resends_once_and_codex_accepts_missing_stream_type() {
    let mut fixture = Fixture::start().await;
    let harness = Harness::start(&fixture, login_config).await;
    let call = harness.call().await;
    let first = fixture.next().await;
    assert!(
        first
            .head
            .contains("authorization: Bearer synthetic-old-access")
    );
    assert!(first.head.contains("chatgpt-account-id: synthetic-account"));
    assert!(first.head.contains("originator: codex_cli_rs"));
    first.reply.send(Reply::status(401)).ok().unwrap();
    let exchange = fixture.next().await;
    assert!(exchange.head.starts_with("POST /oauth/token HTTP/1.1"));
    assert_eq!(
        serde_json::from_slice::<Value>(&exchange.body).unwrap()["refresh_token"],
        "synthetic-old-refresh"
    );
    exchange.reply.send(renewal()).ok().unwrap();
    let resend = fixture.next().await;
    assert!(
        resend
            .head
            .contains("authorization: Bearer synthetic-new-access")
    );
    assert_eq!(resend.body, b"{}");
    resend
        .reply
        .send(Reply {
            status: 200,
            headers: vec![],
            body: b"data: {\"type\":\"response.completed\",\"response\":{}}\n\n".to_vec(),
        })
        .ok()
        .unwrap();
    let (status, head, _) = decoded(&call.await.unwrap());
    assert_eq!(status, 200);
    assert!(head.contains("content-type: text/event-stream"));
    let health = harness
        .health_where(|h| h["routes"][0]["login"] == "expiring")
        .await;
    assert!(!health.to_string().contains("synthetic"));
}

#[tokio::test]
async fn second_unauthorized_marks_login_failed_and_future_call_is_unavailable() {
    let mut fixture = Fixture::start().await;
    let mut harness = Harness::start(&fixture, login_config).await;
    let call = harness.call().await;
    fixture
        .next()
        .await
        .reply
        .send(Reply::status(401))
        .ok()
        .unwrap();
    fixture.next().await.reply.send(renewal()).ok().unwrap();
    fixture
        .next()
        .await
        .reply
        .send(Reply::status(401))
        .ok()
        .unwrap();
    let (status, _, body) = decoded(&call.await.unwrap());
    assert_eq!(status, 401);
    assert_eq!(body, br#"{"error":{"code":"upstream_status"}}"#);
    harness
        .health_where(|h| h["routes"][0]["login"] == "renewal_failed")
        .await;
    let (status, _, body) = decoded(&harness.call().await.await.unwrap());
    assert_eq!(status, 503);
    assert_eq!(body, br#"{"error":{"code":"credential_unavailable"}}"#);
    assert!(fixture.incoming.try_recv().is_err());
    let store = match &harness.process.config().passthrough.routes[0].secret {
        SecretSource::LoginFile { path, .. } => path.clone(),
        _ => unreachable!(),
    };
    harness.task.abort();
    let _ = (&mut harness.task).await;
    let retained = std::mem::replace(&mut harness._dir, tempfile::tempdir().unwrap());
    drop(harness);
    let reopened = Login::open(&store, LoginFamily::ChatgptCodex, 65536).unwrap();
    assert_eq!(
        reopened.health().await.unwrap().0,
        LoginHealth::LoginRequired
    );
    assert!(reopened.request().await.is_err());
    assert!(fixture.incoming.try_recv().is_err());
    drop(reopened);
    drop(retained);
}

#[tokio::test]
async fn fenced_login_never_sends_a_request() {
    let mut fixture = Fixture::start().await;
    let harness = Harness::start(&fixture, |c| {
        login_config(c);
        let SecretSource::LoginFile { path, .. } = &c.passthrough.routes[0].secret else {
            panic!()
        };
        let mut fence = path.as_os_str().to_owned();
        fence.push(".renewal");
        write_private(std::path::Path::new(&fence), b"pending");
    })
    .await;
    assert_eq!(decoded(&harness.call().await.await.unwrap()).0, 503);
    assert!(fixture.incoming.try_recv().is_err());
    harness
        .health_where(|h| h["routes"][0]["login"] == "login_required")
        .await;
}

#[tokio::test]
async fn peer_uid_check_refuses_a_foreign_uid_before_parsing() {
    let dir = tempfile::tempdir().unwrap();
    let process = open(config(dir.path())).unwrap();
    let listener = bind(&process).unwrap();
    let socket_path = process.config().passthrough.socket_path.clone();
    let task = tokio::spawn(serve_until(
        process,
        listener,
        std::future::pending(),
        current_uid().wrapping_add(1),
    ));
    let mut socket = UnixStream::connect(socket_path).await.unwrap();
    // No request bytes are necessary: credential refusal happens before parsing.
    let mut byte = [0];
    let closed = tokio::time::timeout(Duration::from_secs(1), socket.read(&mut byte))
        .await
        .unwrap();
    assert!(matches!(closed, Ok(0)) || closed.is_err());
    task.abort();
}

#[tokio::test]
async fn disconnect_during_an_upstream_call_frees_the_slot_immediately() {
    let mut fixture = Fixture::start().await;
    let harness = Harness::start(&fixture, |c| c.passthrough.routes[0].max_in_flight = 1).await;
    let socket = harness.connect("/v1/responses", b"{}", "").await;
    let held = fixture.next().await;
    drop(socket);
    let next = harness.call().await;
    let upstream = tokio::time::timeout(Duration::from_millis(300), fixture.next())
        .await
        .expect("disconnect frees the slot without waiting for the upstream timeout");
    upstream.reply.send(Reply::json()).ok().unwrap();
    assert_eq!(decoded(&next.await.unwrap()).0, 200);
    drop(held);
}

#[tokio::test]
async fn missing_retry_after_uses_account_backoff_and_resends() {
    let mut fixture = Fixture::start().await;
    let harness = Harness::start(&fixture, |_| {}).await;
    let call = harness.call().await;
    let upstream = fixture.next().await;
    let started = Instant::now();
    upstream.reply.send(Reply::status(429)).ok().unwrap();
    harness
        .health_where(|h| !h["routes"][0]["cooldown_until"].is_null())
        .await;
    advance_clock(Duration::from_secs(1)).await;
    let retry = fixture.next().await;
    assert!(started.elapsed() >= Duration::from_millis(900));
    retry.reply.send(Reply::json()).ok().unwrap();
    assert_eq!(decoded(&call.await.unwrap()).0, 200);
}

#[tokio::test]
async fn failed_forced_renewal_returns_unavailable_and_retains_the_fence() {
    let mut fixture = Fixture::start().await;
    let harness = Harness::start(&fixture, login_config).await;
    let call = harness.call().await;
    fixture
        .next()
        .await
        .reply
        .send(Reply::status(401))
        .ok()
        .unwrap();
    let exchange = fixture.next().await;
    assert!(exchange.head.starts_with("POST /oauth/token "));
    exchange.reply.send(Reply::status(400)).ok().unwrap();
    let (status, _, body) = decoded(&call.await.unwrap());
    assert_eq!(status, 503);
    assert_eq!(body, br#"{"error":{"code":"credential_unavailable"}}"#);
    harness
        .health_where(|h| h["routes"][0]["login"] == "login_required")
        .await;
    assert_eq!(decoded(&harness.call().await.await.unwrap()).0, 503);
    assert!(fixture.incoming.try_recv().is_err());
}

#[tokio::test]
async fn stream_progress_can_exceed_the_idle_timeout_without_a_total_deadline() {
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let base = format!("http://{}", listener.local_addr().unwrap());
    let (send, incoming) = mpsc::channel::<Upstream>(1);
    let (progress, mut chunks) = mpsc::channel::<Vec<u8>>(1);
    let task = tokio::spawn(async move {
        let _send = send;
        let (mut stream, _) = listener.accept().await.unwrap();
        stream.set_nodelay(true).unwrap();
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
    let fixture = Fixture {
        idle_timeout: None,
        base,
        incoming,
        body_hold: Arc::new(Mutex::new(None)),
        task,
    };
    let harness = Harness::start(&fixture, |_| {}).await;
    let mut caller = harness.connect("/v1/responses", b"{}", "").await;
    let mut received = Vec::new();
    let types = [
        "response.created",
        "response.in_progress",
        "response.completed",
    ];
    for (index, kind) in types.iter().enumerate() {
        if index != 0 {
            // Each gap is below the one-second idle limit. Together they exceed it.
            // Advance only after the caller receives the preceding complete event.
            advance_clock(Duration::from_millis(600)).await;
        }
        let event = json!({"type":kind,"response":{"id":"slow-answer"}});
        progress
            .send(format!("data: {event}\n\n").into_bytes())
            .await
            .unwrap();
        tokio::time::timeout(Duration::from_secs(2), async {
            loop {
                received.push(
                    caller
                        .read_u8()
                        .await
                        .expect("stream ended before progress"),
                );
                if received.ends_with(b"\n\n\r\n") {
                    break;
                }
            }
        })
        .await
        .expect("each complete event must reach the caller");
    }
    drop(progress);
    received.extend(read(caller).await);
    let (status, _, body) = decoded(&received);
    assert_eq!(status, 200);
    let events = ResponsesAdapter::default().feed(&body, 100_000).unwrap();
    assert_eq!(
        events
            .iter()
            .map(|event| event.record().value["type"].as_str().unwrap())
            .collect::<Vec<_>>(),
        types
    );
}

#[tokio::test]
async fn account_slot_stays_held_after_response_headers_until_the_stream_finishes() {
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let base = format!("http://{}", listener.local_addr().unwrap());
    let (send, incoming) = mpsc::channel::<Upstream>(1);
    let (ready, ready_receive) = oneshot::channel();
    let task = tokio::spawn(async move {
        let _send = send;
        let (mut first, _) = listener.accept().await.unwrap();
        let mut head = Vec::new();
        while !head.ends_with(b"\r\n\r\n") {
            head.push(first.read_u8().await.unwrap());
        }
        let mut body = [0; 2];
        first.read_exact(&mut body).await.unwrap();
        first.write_all(b"HTTP/1.1 200 OK\r\nContent-Type: application/json\r\nContent-Length: 15\r\nConnection: close\r\n\r\n{\"result\":").await.unwrap();
        ready.send(()).unwrap();
        assert!(
            tokio::time::timeout(Duration::from_millis(60), listener.accept())
                .await
                .is_err(),
            "another request reached the provider before the first response body ended"
        );
        first.write_all(b"\"ok\"}").await.unwrap();
        drop(first);
        let (mut second, _) = listener.accept().await.unwrap();
        let mut head = Vec::new();
        while !head.ends_with(b"\r\n\r\n") {
            head.push(second.read_u8().await.unwrap());
        }
        second.read_exact(&mut body).await.unwrap();
        second.write_all(b"HTTP/1.1 200 OK\r\nContent-Type: application/json\r\nContent-Length: 15\r\nConnection: close\r\n\r\n{\"result\":\"ok\"}").await.unwrap();
    });
    let mut fixture = Fixture {
        idle_timeout: None,
        base,
        incoming,
        body_hold: Arc::new(Mutex::new(None)),
        task,
    };
    let harness = Harness::start(&fixture, |c| c.passthrough.routes[0].max_in_flight = 1).await;
    let first = harness.call().await;
    ready_receive.await.unwrap();
    let second = harness.call().await;
    assert_eq!(decoded(&first.await.unwrap()).0, 200);
    assert_eq!(decoded(&second.await.unwrap()).0, 200);
    (&mut fixture.task).await.unwrap();
}

#[tokio::test]
async fn route_event_hold_limit_returns_a_visible_error_for_oversized_items() {
    let mut fixture = Fixture::start().await;
    for (limit, earlier_item_released) in [(1, false), (256, false), (256, true)] {
        let harness = Harness::start(&fixture, |config| {
            config.passthrough.routes[0].max_held_event_bytes = limit;
        })
        .await;
        let complete = b"data: {\"type\":\"response.output_item.done\",\"output_index\":0,\"item\":{\"id\":\"complete\",\"type\":\"message\",\"content\":[]}}\n\n";
        let mut body = Vec::new();
        if earlier_item_released {
            body.extend_from_slice(complete);
        }
        // At 256 bytes, each event fits; together they exceed the item's bound.
        let delta = format!(
            "data: {{\"type\":\"response.output_text.delta\",\"item_id\":\"partial\",\"output_index\":1,\"content_index\":0,\"delta\":\"{KEY}\"}}\n\n"
        );
        for _ in 0..3 {
            body.extend_from_slice(delta.as_bytes());
        }
        body.extend_from_slice(b"data: {\"type\":\"response.completed\",\"response\":{}}\n\n");
        let call = harness.call().await;
        fixture
            .next()
            .await
            .reply
            .send(Reply {
                status: 200,
                headers: vec![("content-type".into(), "text/event-stream".into())],
                body,
            })
            .ok()
            .unwrap();
        let (status, headers, body) = decoded(&call.await.unwrap());
        if earlier_item_released {
            assert_eq!(status, 200);
            assert!(headers.contains("content-type: text/event-stream\r\n"));
            let mut expected = complete.to_vec();
            expected.extend_from_slice(
                b"event: error\ndata: {\"type\":\"error\",\"code\":\"max_held_event_bytes\"}\n\n",
            );
            assert_eq!(body, expected);
        } else {
            assert_eq!(status, 502);
            assert!(headers.contains("content-type: application/json\r\n"));
            assert_eq!(body, br#"{"error":{"code":"max_held_event_bytes"}}"#);
        }
    }
}

#[tokio::test]
async fn token_exchange_timeout_after_request_bytes_keeps_the_durable_fence() {
    let mut fixture = Fixture::start().await;
    fixture.idle_timeout = Some(Duration::from_secs(2));
    let harness = Harness::start(&fixture, login_config).await;
    let call = harness.call().await;
    fixture
        .next()
        .await
        .reply
        .send(Reply::status(401))
        .ok()
        .unwrap();
    let exchange = fixture.next().await;
    assert!(exchange.head.starts_with("POST /oauth/token HTTP/1.1\r\n"));
    // Drive the timeout only after the server has received the request bytes.
    advance_clock(fixture.idle_timeout.unwrap()).await;
    let (status, _, body) = decoded(&call.await.unwrap());
    assert_eq!(status, 503);
    assert_eq!(body, br#"{"error":{"code":"credential_unavailable"}}"#);
    harness
        .health_where(|h| h["routes"][0]["login"] == "login_required")
        .await;
    assert!(
        !fs::read(harness._dir.path().join("login.json.renewal"))
            .unwrap()
            .is_empty()
    );
    assert!(fixture.incoming.try_recv().is_err());
    drop(exchange);
}

#[tokio::test]
async fn discovery_timeout_before_exchange_leaves_an_empty_retryable_fence() {
    let mut fixture = Fixture::start().await;
    fixture.idle_timeout = Some(Duration::from_secs(2));
    let harness = Harness::start(&fixture, |config| {
        login_config(config);
        let path = config.state_dir.parent().unwrap().join("login.json");
        let mut store: Value = serde_json::from_slice(&fs::read(&path).unwrap()).unwrap();
        store["family"] = json!("xai_grok");
        store["issuer"] = json!("https://auth.x.ai");
        store["client_id"] = json!("b1a00492-073a-47ea-816f-4c329264a828");
        store["expires_at"] = json!(Utc::now().timestamp() + 60);
        write_private(&path, &serde_json::to_vec(&store).unwrap());
        config.passthrough.routes[0].secret = SecretSource::LoginFile {
            path,
            family: LoginFamily::XaiGrok,
        };
    })
    .await;
    // The token is inside the renewal window, so background renewal starts
    // discovery without a request.
    let discovery = fixture.next().await;
    assert!(
        discovery
            .head
            .starts_with("GET /.well-known/openid-configuration HTTP/1.1\r\n")
    );
    // Drive the timeout only after the server has received the request bytes.
    advance_clock(fixture.idle_timeout.unwrap()).await;
    harness
        .health_where(|h| h["routes"][0]["login"] == "renewal_failed")
        .await;
    assert!(
        fs::read(harness._dir.path().join("login.json.renewal"))
            .unwrap()
            .is_empty()
    );
    assert!(fixture.incoming.try_recv().is_err());
    drop(discovery);
}

#[tokio::test]
async fn rate_limit_and_unauthorized_resends_charge_pacing_while_keeping_the_slot() {
    for status in [429, 401] {
        let mut fixture = Fixture::start().await;
        let harness = Harness::start(&fixture, |config| {
            if status == 401 {
                login_config(config);
            }
            let route = &mut config.passthrough.routes[0];
            route.requests_per_minute = Some(60);
            route.max_in_flight = 1;
        })
        .await;
        let call = tokio::spawn(read(
            harness
                .connect(
                    "/v1/responses",
                    b"{}",
                    "x-symbiotic-request-id: synthetic-wait\r\n",
                )
                .await,
        ));
        let first = fixture.next().await;
        let body = first.body.clone();
        let started = Instant::now();
        first
            .reply
            .send(if status == 429 {
                Reply::rate(0)
            } else {
                Reply::status(401)
            })
            .ok()
            .unwrap();
        if status == 401 {
            let exchange = fixture.next().await;
            assert!(exchange.head.starts_with("POST /oauth/token HTTP/1.1\r\n"));
            exchange.reply.send(renewal()).ok().unwrap();
        }
        let account = harness.account();
        assert!(
            tokio::time::timeout(Duration::from_millis(40), account.acquire())
                .await
                .is_err()
        );
        harness
            .health_where(|h| !h["routes"][0]["waiting"].as_array().unwrap().is_empty())
            .await;
        advance_clock(Duration::from_secs(1)).await;
        let resend = fixture.next().await;
        assert!(started.elapsed() >= Duration::from_millis(900));
        assert_eq!(resend.body, body);
        resend.reply.send(Reply::json()).ok().unwrap();
        assert_eq!(decoded(&call.await.unwrap()).0, 200);
        let available = tokio::time::timeout(Duration::from_millis(200), account.acquire())
            .await
            .unwrap()
            .unwrap();
        drop(available);
        assert!(fixture.incoming.try_recv().is_err());
    }
}

#[tokio::test]
async fn unusable_login_after_slot_cooldown_pacing_or_gate_wait_never_dispatches() {
    for state in ["login_required", "renewal_failed"] {
        for waiting in ["slot", "cooldown", "pacing", "gate"] {
            let mut fixture = Fixture::start().await;
            let harness = Harness::start(&fixture, |config| {
                login_config(config);
                let route = &mut config.passthrough.routes[0];
                route.max_in_flight = if waiting == "slot" { 1 } else { 2 };
                if waiting == "pacing" {
                    route.requests_per_minute = Some(60);
                }
            })
            .await;
            let first = tokio::spawn(read(
                harness
                    .connect(
                        "/v1/responses",
                        b"{}",
                        "x-symbiotic-request-id: synthetic-wait\r\n",
                    )
                    .await,
            ));
            fixture
                .next()
                .await
                .reply
                .send(Reply::status(401))
                .ok()
                .unwrap();
            fixture.next().await.reply.send(renewal()).ok().unwrap();
            if waiting == "pacing" {
                harness
                    .health_where(|h| !h["routes"][0]["waiting"].as_array().unwrap().is_empty())
                    .await;
                advance_clock(Duration::from_secs(1)).await;
            }
            let rejected = fixture.next().await;
            if waiting == "cooldown" {
                harness
                    .account()
                    .note_cooldown(Utc::now() + chrono::Duration::milliseconds(200))
                    .await
                    .unwrap();
            }
            let held_gate = if waiting == "gate" {
                let symbiotic_ai_runtime::model::ModelRequestAdmission::Ready(grant) =
                    harness.account().request_admission().await.unwrap()
                else {
                    panic!("unpaced healthy account must grant dispatch");
                };
                Some(grant)
            } else {
                None
            };
            let waiting_call = harness.call().await;
            assert!(
                tokio::time::timeout(Duration::from_millis(40), fixture.incoming.recv())
                    .await
                    .is_err()
            );
            if state == "login_required" {
                write_private(
                    &harness._dir.path().join("login.json.renewal"),
                    b"uncertain_rotation",
                );
                rejected.reply.send(Reply::json()).ok().unwrap();
            } else {
                rejected.reply.send(Reply::status(401)).ok().unwrap();
            }
            assert_eq!(
                decoded(&first.await.unwrap()).0,
                if state == "login_required" { 200 } else { 401 }
            );
            drop(held_gate);
            if waiting == "pacing" {
                advance_clock(Duration::from_secs(1)).await;
            }
            if waiting == "cooldown" {
                advance_clock(Duration::from_millis(200)).await;
            }
            let (status, _, body) = decoded(&waiting_call.await.unwrap());
            assert_eq!(status, 503);
            assert_eq!(body, br#"{"error":{"code":"credential_unavailable"}}"#);
            assert!(fixture.incoming.try_recv().is_err());
        }
    }
}

#[tokio::test]
async fn concurrent_expiring_callers_share_a_failed_renewal_and_send_no_provider_request() {
    let mut fixture = Fixture::start().await;
    let harness = Harness::start(&fixture, |config| {
        login_config(config);
        let path = config.state_dir.parent().unwrap().join("login.json");
        let mut store: Value = serde_json::from_slice(&fs::read(&path).unwrap()).unwrap();
        store["expires_at"] = json!(Utc::now().timestamp() + 60);
        write_private(&path, &serde_json::to_vec(&store).unwrap());
    })
    .await;
    let first = harness.call().await;
    let exchange = fixture.next().await;
    assert!(exchange.head.starts_with("POST /oauth/token HTTP/1.1\r\n"));
    let second = harness.call().await;
    exchange.reply.send(Reply::status(400)).ok().unwrap();
    for call in [first, second] {
        let (status, _, body) = decoded(&call.await.unwrap());
        assert_eq!(status, 503);
        assert_eq!(body, br#"{"error":{"code":"credential_unavailable"}}"#);
    }
    assert!(fixture.incoming.try_recv().is_err());
}

#[tokio::test]
async fn passthrough_contract_parser_refuses_bare_newlines_before_or_within_the_request() {
    let directory = tempfile::tempdir().unwrap();
    let process = open(config(directory.path())).unwrap();
    // Exercise the HTTP connection boundary without a listening socket or provider.
    // A valid unknown path returns 404. Malformed framing must return 400 instead.
    for (bytes, status) in [
        (
            b"POST /unknown HTTP/1.1\r\nHost: local\r\nContent-Length: 0\r\n\r\n".as_slice(),
            404,
        ),
        (
            b"\nPOST /unknown HTTP/1.1\r\nHost: local\r\nContent-Length: 0\r\n\r\n",
            400,
        ),
        (
            b"\r\nPOST /unknown HTTP/1.1\r\nHost: local\r\nContent-Length: 0\r\n\r\n",
            400,
        ),
        (
            b"POST /unknown HTTP/1.1\nHost: local\r\nContent-Length: 0\r\n\r\n",
            400,
        ),
        (
            b"POST /unknown HTTP/1.1\r\n\nHost: local\r\nContent-Length: 0\r\n\r\n",
            400,
        ),
    ] {
        let (mut caller, server) = UnixStream::pair().unwrap();
        caller.write_all(bytes).await.unwrap();
        let owner = process.clone();
        let handler = tokio::spawn(async move { connection(&owner, server, false).await });
        let (actual, _, body) = decoded(&read(caller).await);
        assert_eq!(actual, status, "framing: {bytes:?}");
        assert_eq!(
            body,
            if status == 404 {
                br#"{"error":{"code":"route_not_found"}}"#.as_slice()
            } else {
                br#"{"error":{"code":"invalid_request"}}"#
            }
        );
        handler.await.unwrap().unwrap();
    }
}

#[tokio::test]
async fn retry_policy_header_selects_named_table_and_unknown_name_is_local_400() {
    let mut fixture = Fixture::start().await;
    let harness = Harness::start(&fixture, |c| {
        c.passthrough.retry_policies.insert(
            "stop".into(),
            HashMap::from([(
                ErrorClass::Throttle,
                RetryRule {
                    action: RetryAction::Fail,
                    max_attempts: None,
                    backoff: Default::default(),
                },
            )]),
        );
    })
    .await;
    let caller = harness
        .connect(
            "/v1/responses",
            b"{}",
            "x-symbiotic-retry-policy: unknown\r\n",
        )
        .await;
    assert_eq!(decoded(&read(caller).await).0, 400);
    assert!(fixture.incoming.try_recv().is_err());
    let caller = harness
        .connect("/v1/responses", b"{}", "x-symbiotic-retry-policy: stop\r\n")
        .await;
    let first = fixture.next().await;
    assert!(!first.head.contains("x-symbiotic-retry-policy"));
    first.reply.send(Reply::rate(0)).ok().unwrap();
    let (status, _, body) = decoded(&read(caller).await);
    assert_eq!(
        (status, body),
        (429, br#"{"error":{"code":"upstream_status"}}"#.to_vec())
    );
    assert!(fixture.incoming.try_recv().is_err());
}

#[tokio::test]
async fn throttle_503_and_429_resend_before_first_byte_and_health_counts_codes() {
    for (status, code) in [
        (429, "rate_limit_exceeded"),
        (429, "egress_proxy_unavailable"),
        (503, "server_is_overloaded"),
    ] {
        let mut fixture = Fixture::start().await;
        let harness = Harness::start(&fixture, |_| {}).await;
        let caller = harness
            .connect(
                "/v1/responses",
                b"{}",
                "x-symbiotic-request-id: synthetic-request\r\n",
            )
            .await;
        let first = fixture.next().await;
        assert!(!first.head.contains("x-symbiotic-request-id"));
        let mut reply = Reply::status(status);
        reply.headers.push(("retry-after".into(), "1".into()));
        reply.body = serde_json::to_vec(&json!({"error":{"code":code}})).unwrap();
        first.reply.send(reply).ok().unwrap();
        let health = harness
            .health_where(|h| {
                h["routes"][0]["waiting"]
                    .as_array()
                    .is_some_and(|a| !a.is_empty())
            })
            .await;
        assert_eq!(health["routes"][0]["retried_events"][code], 1);
        assert_eq!(
            health["routes"][0]["waiting"][0]["request_id"],
            "synthetic-request"
        );
        assert_eq!(health["routes"][0]["waiting"][0]["reason"], "cooldown");
        assert!(
            health["routes"][0]["waiting"][0]["since"].as_i64().unwrap() <= Utc::now().timestamp()
        );
        advance_clock(Duration::from_secs(1)).await;
        fixture.next().await.reply.send(Reply::json()).ok().unwrap();
        let (status, headers, body) = decoded(&read(caller).await);
        assert_eq!((status, body), (200, br#"{"result":"ok"}"#.to_vec()));
        let waited: u64 = headers
            .lines()
            .find_map(|l| l.strip_prefix("x-symbiotic-queue-waited-ms: "))
            .unwrap()
            .parse()
            .unwrap();
        assert!(waited >= 800);
        harness
            .health_where(|h| h["routes"][0]["waiting"] == json!([]))
            .await;
    }
}

#[tokio::test]
async fn server_stops_on_third_attempt_and_switch_without_fallback_fails() {
    for switch in [false, true] {
        let mut fixture = Fixture::start().await;
        let harness = Harness::start(&fixture, |c| {
            let route = &mut c.passthrough.routes[0];
            route.retry_policy.insert(
                ErrorClass::Server,
                RetryRule {
                    action: if switch {
                        RetryAction::Switch
                    } else {
                        RetryAction::RetrySame
                    },
                    max_attempts: Some(3),
                    backoff: RetryBackoff {
                        base_delay_ms: Some(1),
                    },
                },
            );
        })
        .await;
        let call = harness.call().await;
        for _ in 0..if switch { 1 } else { 3 } {
            fixture
                .next()
                .await
                .reply
                .send(Reply::status(500))
                .ok()
                .unwrap();
        }
        let (status, _, body) = decoded(&call.await.unwrap());
        assert_eq!(
            (status, body),
            (500, br#"{"error":{"code":"upstream_status"}}"#.to_vec())
        );
        assert!(fixture.incoming.try_recv().is_err());
    }
}

#[tokio::test]
async fn provider_rate_headers_on_success_reach_health_and_caller_without_promotion() {
    let mut fixture = Fixture::start().await;
    let harness = Harness::start(&fixture, |_| {}).await;
    let call = harness.call().await;
    let first = fixture.next().await;
    let mut reply = Reply::json();
    reply.headers.extend([
        ("x-server-family-primary-used-percent".into(), "17".into()),
        ("x-codex-promo-message".into(), "promotion".into()),
    ]);
    first.reply.send(reply).ok().unwrap();
    let (status, head, _) = decoded(&call.await.unwrap());
    assert_eq!(status, 200);
    assert!(head.contains("x-server-family-primary-used-percent: 17\r\n"));
    assert!(!head.contains("promo"));
    let health = harness
        .health_where(|h| !h["routes"][0]["rate_limits_seen_at"].is_null())
        .await;
    assert_eq!(
        health["routes"][0]["rate_limits"],
        json!({"x-server-family-primary-used-percent":"17"})
    );
}

#[tokio::test]
async fn new_sessions_flow_freely_then_hold_and_probe_without_blocking_seen_sessions() {
    let mut fixture = Fixture::start().await;
    let now = Arc::new(std::sync::atomic::AtomicI64::new(
        (Utc::now() + chrono::Duration::days(1)).timestamp_millis(),
    ));
    let clock: symbiotic_queue::jobs::JobClock = {
        let now = now.clone();
        Arc::new(move || DateTime::from_timestamp_millis(now.load(Ordering::SeqCst)).unwrap())
    };
    let harness = Harness::with_clock(
        &fixture,
        |c| {
            let route = &mut c.passthrough.routes[0];
            route.max_in_flight = 8;
            route.new_session = Some(NewSessionConfig {
                session_headers: vec!["session-id".into(), "thread-id".into()],
            });
        },
        None,
        Some(clock.clone()),
    )
    .await;
    let seen = harness
        .connect("/v1/responses", b"{}", "session-id: seen\r\n")
        .await;
    fixture.next().await.reply.send(Reply::json()).ok().unwrap();
    assert_eq!(decoded(&read(seen).await).0, 200);
    let mut calls = Vec::new();
    for i in 0..3 {
        calls.push(
            harness
                .connect(
                    "/v1/responses",
                    b"{}",
                    &format!("session-id: freely-{i}\r\n"),
                )
                .await,
        );
    }
    let mut sent = Vec::new();
    for _ in 0..3 {
        sent.push(fixture.next().await);
    }
    for sent in sent {
        sent.reply.send(Reply::json()).ok().unwrap();
    }
    for call in calls {
        assert_eq!(decoded(&read(call).await).0, 200);
    }
    let first = harness
        .connect(
            "/v1/responses",
            b"{}",
            "session-id: refused\r\nx-symbiotic-request-id: refused\r\n",
        )
        .await;
    fixture
        .next()
        .await
        .reply
        .send(Reply::rate(1))
        .ok()
        .unwrap();
    let h = harness
        .health_where(|h| !h["routes"][0]["new_session_hold_until"].is_null())
        .await;
    assert!(h["routes"][0]["cooldown_until"].is_null());
    assert_eq!(
        h["routes"][0]["new_session_hold_until"],
        json!((clock() + chrono::Duration::seconds(1)).timestamp())
    );
    let second = harness
        .connect(
            "/v1/responses",
            b"{}",
            "session-id: pending\r\nx-symbiotic-request-id: pending\r\n",
        )
        .await;
    let seen = harness
        .connect("/v1/responses", b"{}", "session-id: seen\r\n")
        .await;
    let fast = fixture.next().await;
    assert!(fast.head.contains("session-id: seen\r\n"));
    fast.reply.send(Reply::json()).ok().unwrap();
    assert_eq!(decoded(&read(seen).await).0, 200);
    now.fetch_add(1_000, Ordering::SeqCst);
    advance_clock(Duration::from_secs(1)).await;
    let probe = fixture.next().await;
    assert!(
        tokio::time::timeout(Duration::from_millis(30), fixture.incoming.recv())
            .await
            .is_err()
    );
    probe.reply.send(Reply::rate(1)).ok().unwrap();
    harness
        .health_where(|h| h["routes"][0]["retried_events"]["429"] == 2)
        .await;
    assert!(
        tokio::time::timeout(Duration::from_millis(30), fixture.incoming.recv())
            .await
            .is_err()
    );
    now.fetch_add(1_000, Ordering::SeqCst);
    advance_clock(Duration::from_secs(1)).await;
    let probe = fixture.next().await;
    assert!(
        tokio::time::timeout(Duration::from_millis(30), fixture.incoming.recv())
            .await
            .is_err()
    );
    probe.reply.send(Reply::json()).ok().unwrap();
    fixture.next().await.reply.send(Reply::json()).ok().unwrap();
    assert_eq!(decoded(&read(first).await).0, 200);
    assert_eq!(decoded(&read(second).await).0, 200);
}

#[tokio::test(flavor = "current_thread")]
async fn cyber_policy_refusal_reaches_caller_as_provider_failure_event_without_retry() {
    cyber_policy_refusal(false, true).await;
}

#[tokio::test(flavor = "current_thread")]
async fn cyber_policy_refusal_reaches_caller_as_both_provider_failure_events_without_retry() {
    cyber_policy_refusal(true, true).await;
}

#[tokio::test(flavor = "current_thread")]
async fn cyber_policy_refusal_before_output_reaches_caller_as_200_sse() {
    for preceding_error in [false, true] {
        cyber_policy_refusal(preceding_error, false).await;
    }
}

async fn cyber_policy_refusal(preceding_error: bool, output: bool) {
    for message in [
        "Synthetic refusal".to_owned(),
        format!("Synthetic refusal {KEY} {}", "detail ".repeat(700)),
    ] {
        let (capture, _subscriber) = LogCapture::install("info");
        let mut fixture = Fixture::start().await;
        let harness = Harness::start(&fixture, |_| {}).await;
        let caller = harness.connect("/v1/responses", b"{}", "").await;
        let created = "data: {\"type\":\"response.created\",\"response\":{\"id\":\"synthetic-response\"}}\n\n";
        let item = "data: {\"type\":\"response.output_item.done\",\"output_index\":0,\"item\":{\"id\":\"synthetic-item\",\"type\":\"message\",\"content\":[]}}\n\n";
        let quoted_message = serde_json::to_string(&message).unwrap();
        let error = format!(
            "event: error\r\ndata: {{\"type\":\"error\", \"error\":{{\"code\":\"cyber_policy\",\"message\":{quoted_message}}}}}\r\n\r\n"
        );
        let failed = format!(
            "event: response.failed\r\ndata: {{\"type\":\"response.failed\", \"response\":{{\"id\":\"synthetic-response\",\"error\":{{\"code\":\"cyber_policy\",\"message\":{quoted_message}}}}}}}\r\n\r\n"
        );
        let failures = format!("{}{failed}", if preceding_error { &error } else { "" });
        let prefix = if output {
            format!("{created}{item}")
        } else {
            String::new()
        };
        fixture
            .next()
            .await
            .reply
            .send(Reply {
                status: 200,
                headers: vec![("content-type".into(), "text/event-stream".into())],
                body: format!("{prefix}{failures}").into_bytes(),
            })
            .ok()
            .unwrap();
        let (status, head, body) = decoded(&read(caller).await);
        assert_eq!(status, 200);
        assert!(head.contains("content-type: text/event-stream\r\n"));
        assert!(
            fixture.incoming.try_recv().is_err(),
            "exactly one upstream request"
        );
        let events = ResponsesAdapter::default().feed(&body, 65536).unwrap();
        let mut expected_types = Vec::new();
        if output {
            expected_types.extend(["response.created", "response.output_item.done"]);
        }
        if preceding_error {
            expected_types.push("error");
        }
        expected_types.push("response.failed");
        assert_eq!(
            events
                .iter()
                .map(|event| event.record().value["type"].as_str().unwrap())
                .collect::<Vec<_>>(),
            expected_types
        );
        assert_eq!(
            String::from_utf8(body).unwrap(),
            format!("{prefix}{failures}").replace(KEY, "[REDACTED]")
        );
        let lines = capture.lines();
        let failures: Vec<_> = lines
            .iter()
            .filter(|line| line["message"] == "upstream failure")
            .collect();
        assert_eq!(failures.len(), 1);
        assert_eq!(
            (
                failures[0]["provider_message"].as_str(),
                failures[0]["code"].as_str(),
                failures[0]["class"].as_str(),
                failures[0]["action"].as_str()
            ),
            (
                Some(message.replace(KEY, "[REDACTED]").as_str()),
                Some("cyber_policy"),
                Some("Final"),
                Some("fail")
            )
        );
    }
}

#[tokio::test]
async fn passthrough_nonterminal_error_waits_for_terminal_code_or_stream_end() {
    for terminal in [None, Some("response.failed"), Some("response.incomplete")] {
        let (capture, _subscriber) = LogCapture::install("warn");
        let mut fixture = Fixture::start().await;
        let harness = Harness::start(&fixture, |_| {}).await;
        let caller = harness.connect("/v1/responses", b"{}", "").await;
        // A terminal refusal must override this retryable preliminary error.
        let code = if terminal.is_some() {
            "slow_down"
        } else {
            "cyber_policy"
        };
        let message = format!("Synthetic error {KEY}");
        let error = json!({"type":"error","code":code,"message":message});
        let mut wire = format!("event: error\ndata: {error}\n\n");
        if let Some(terminal) = terminal {
            wire.push_str(": synthetic heartbeat\n\n");
            let value = json!({"type":terminal,"response":{"error":{"code":"cyber_policy","message":"Synthetic terminal refusal"}}});
            wire.push_str(&format!("event: {terminal}\ndata: {value}\n\n"));
        }
        fixture
            .next()
            .await
            .reply
            .send(Reply {
                status: 200,
                headers: vec![("content-type".into(), "text/event-stream".into())],
                body: wire.as_bytes().to_vec(),
            })
            .ok()
            .unwrap();
        let (status, _, body) = decoded(&read(caller).await);
        assert_eq!(
            (status, String::from_utf8(body).unwrap()),
            (200, wire.replace(KEY, "[REDACTED]"))
        );
        assert!(
            fixture.incoming.try_recv().is_err(),
            "exactly one upstream request"
        );
        let lines = capture.lines();
        let failure = lines
            .iter()
            .find(|line| line["message"] == "upstream failure")
            .unwrap();
        assert_eq!(
            (
                failure["code"].as_str(),
                failure["class"].as_str(),
                failure["provider_message"].as_str()
            ),
            (
                Some("cyber_policy"),
                Some("Final"),
                Some(if terminal.is_some() {
                    "Synthetic terminal refusal"
                } else {
                    "Synthetic error [REDACTED]"
                })
            )
        );
    }
}

#[tokio::test(flavor = "current_thread")]
async fn passthrough_http_failure_logs_full_scrubbed_message_without_retry() {
    for status in [429, 503] {
        let (capture, _subscriber) = LogCapture::install("warn");
        let mut fixture = Fixture::start().await;
        let harness = Harness::start(&fixture, |_| {}).await;
        let caller = harness.connect("/v1/responses", b"{}", "").await;
        let message = format!("Synthetic refusal {KEY} {}", "detail ".repeat(700));
        fixture
            .next()
            .await
            .reply
            .send(Reply {
                status,
                headers: vec![],
                body: serde_json::to_vec(
                    &json!({"error":{"code":"cyber_policy","message":message}}),
                )
                .unwrap(),
            })
            .ok()
            .unwrap();
        let (actual_status, _, body) = decoded(&read(caller).await);
        assert_eq!(
            (
                actual_status,
                serde_json::from_slice::<Value>(&body).unwrap()
            ),
            (status, json!({"error":{"code":"upstream_status"}}))
        );
        assert!(
            fixture.incoming.try_recv().is_err(),
            "exactly one upstream request"
        );
        let lines = capture.lines();
        let failure = lines
            .iter()
            .find(|line| line["message"] == "upstream failure")
            .unwrap();
        assert_eq!(
            failure["provider_message"],
            message.replace(KEY, "[REDACTED]")
        );
        assert_eq!(
            (failure["class"].as_str(), failure["action"].as_str()),
            (Some("Final"), Some("fail"))
        );
    }
}

#[tokio::test]
async fn passthrough_pending_failure_events_respect_held_and_response_byte_limits() {
    for held_limit in [false, true] {
        let mut fixture = Fixture::start().await;
        let error = "event: error\ndata: {\"type\":\"error\",\"code\":\"cyber_policy\"}\n\n";
        let harness = Harness::start(&fixture, |c| {
            let route = &mut c.passthrough.routes[0];
            if held_limit {
                route.max_held_event_bytes = error.len();
            } else {
                route.max_response_bytes = error.len();
            }
        })
        .await;
        let caller = harness.connect("/v1/responses", b"{}", "").await;
        fixture
            .next()
            .await
            .reply
            .send(Reply {
                status: 200,
                headers: vec![("content-type".into(), "text/event-stream".into())],
                body: error.repeat(2).into_bytes(),
            })
            .ok()
            .unwrap();
        let (status, _, body) = decoded(&read(caller).await);
        assert_eq!(
            (status, serde_json::from_slice::<Value>(&body).unwrap()),
            (
                502,
                json!({"error":{"code":if held_limit { "max_held_event_bytes" } else { "response_too_large" }}})
            )
        );
        assert!(fixture.incoming.try_recv().is_err());
    }
}

#[tokio::test]
async fn mid_answer_failure_and_disconnect_continue_with_exact_items_and_one_joined_answer() {
    for disconnect in [false, true] {
        let mut fixture = Fixture::start().await;
        let harness = Harness::start(&fixture, |c| {
            let route = &mut c.passthrough.routes[0];
            for class in [ErrorClass::Network, ErrorClass::Throttle] {
                route.retry_policy.insert(
                    class,
                    RetryRule {
                        action: RetryAction::RetrySame,
                        max_attempts: Some(3),
                        backoff: RetryBackoff {
                            base_delay_ms: Some(1),
                        },
                    },
                );
            }
        })
        .await;
        let original = json!({"input":[{"role":"user","content":"question"}],"store":false,"include":["reasoning.encrypted_content"]});
        let caller = harness
            .connect("/v1/responses", &serde_json::to_vec(&original).unwrap(), "")
            .await;
        let first = fixture.next().await;
        let reasoning = json!({"id":"reason","type":"reasoning","encrypted_content":"opaque-encrypted-reasoning","summary":[],"extra":17});
        let values = vec![
            json!({"type":"response.created","sequence_number":0,"response":{"id":"first"}}),
            json!({"type":"response.output_item.done","sequence_number":1,"output_index":0,"item":reasoning}),
            json!({"type":"response.output_text.delta","sequence_number":2,"output_index":1,"item_id":"partial","delta":"must not escape"}),
        ];
        let mut stream: String = values
            .into_iter()
            .map(|v| format!("data: {v}\n\n"))
            .collect();
        if !disconnect {
            stream.push_str(&format!("data: {}\n\n",json!({"type":"response.failed","sequence_number":3,"response":{"id":"first","error":{"code":"slow_down"},"usage":{"input_tokens":5,"output_tokens":2}}})));
        }
        first
            .reply
            .send(Reply {
                status: 200,
                headers: vec![("content-type".into(), "text/event-stream".into())],
                body: stream.into_bytes(),
            })
            .ok()
            .unwrap();
        let continuation = fixture.next().await;
        let mut expected = original.clone();
        expected["input"]
            .as_array_mut()
            .unwrap()
            .push(reasoning.clone());
        assert_eq!(
            serde_json::from_slice::<Value>(&continuation.body).unwrap(),
            expected
        );
        let answer = json!({"id":"answer","type":"message","content":[{"type":"output_text","text":"complete"}]});
        let values = vec![
            json!({"type":"response.created","sequence_number":0,"response":{"id":"second"}}),
            json!({"type":"response.in_progress","sequence_number":1,"response":{"id":"second"}}),
            json!({"type":"response.output_item.done","sequence_number":2,"output_index":0,"item":answer}),
            json!({"type":"response.completed","sequence_number":3,"response":{"id":"second","output":[answer],"usage":{"input_tokens":7,"output_tokens":3}}}),
        ];
        continuation
            .reply
            .send(Reply {
                status: 200,
                headers: vec![("content-type".into(), "text/event-stream".into())],
                body: values
                    .into_iter()
                    .flat_map(|v| format!("data: {v}\n\n").into_bytes())
                    .collect(),
            })
            .ok()
            .unwrap();
        let (status, _, body) = decoded(&read(caller).await);
        assert_eq!(status, 200);
        let events = ResponsesAdapter::default().feed(&body, 100_000).unwrap();
        let values: Vec<_> = events.iter().map(|e| e.record().value.clone()).collect();
        assert_eq!(
            values
                .iter()
                .map(|v| v["type"].as_str().unwrap())
                .collect::<Vec<_>>(),
            [
                "response.created",
                "response.output_item.done",
                "response.output_item.done",
                "response.completed"
            ]
        );
        assert_eq!(
            values
                .iter()
                .map(|v| v["sequence_number"].as_u64().unwrap())
                .collect::<Vec<_>>(),
            [0, 1, 2, 3]
        );
        assert_eq!(values[2]["output_index"], 1);
        assert_eq!(values[3]["response"]["id"], "first");
        assert_eq!(values[3]["response"]["output"], json!([reasoning, answer]));
        assert_eq!(
            values[3]["response"]["usage"],
            if disconnect {
                json!({"input_tokens":7,"output_tokens":3,"total_tokens":10})
            } else {
                json!({"input_tokens":12,"output_tokens":5,"total_tokens":17})
            }
        );
        let code = if disconnect {
            "upstream_disconnect"
        } else {
            "slow_down"
        };
        harness
            .health_where(|h| h["routes"][0]["retried_events"][code] == 1)
            .await;
    }
}

#[tokio::test]
async fn unreachable_provider_recovers_after_several_backoffs_with_one_late_answer() {
    let reserved = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let address = reserved.local_addr().unwrap();
    drop(reserved);
    let mut absent = Fixture::without_provider();
    absent.base = format!("http://{address}");
    let (send, mut failures) = mpsc::unbounded_channel();
    let hook: RetryHook = Arc::new(move |c| {
        if c.class == ErrorClass::Network {
            let _ = send.send(c.attempt);
        }
        None
    });
    let harness = Harness::with_hook(
        &absent,
        |c| {
            c.passthrough.routes[0].retry_policy.insert(
                ErrorClass::Network,
                RetryRule {
                    action: RetryAction::RetrySame,
                    max_attempts: Some(8),
                    backoff: RetryBackoff {
                        base_delay_ms: Some(10),
                    },
                },
            );
        },
        Some(hook),
    )
    .await;
    let call = harness.call().await;
    for attempt in 1..=3 {
        assert_eq!(
            tokio::time::timeout(Duration::from_secs(2), failures.recv())
                .await
                .unwrap(),
            Some(attempt)
        );
    }
    let mut restored = Fixture::at(&address.to_string()).await;
    restored
        .next()
        .await
        .reply
        .send(Reply::json())
        .ok()
        .unwrap();
    assert_eq!(decoded(&call.await.unwrap()).2, br#"{"result":"ok"}"#);
}

#[tokio::test(start_paused = true)]
async fn slot_wait_publishes_request_identity_and_wait_header_then_removes_waiter() {
    let dir = tempfile::tempdir().unwrap();
    let mut settings = config(dir.path());
    login_config(&mut settings);
    settings.passthrough.routes[0].max_in_flight = 1;
    let process = open(settings).unwrap();
    assert!(!dir.path().join("key").exists());
    let pass = &process.inner.passthrough;
    let permit = pass.routes[0].account.acquire().await.unwrap();
    let (mut caller, server) = UnixStream::pair().unwrap();
    caller.write_all(b"POST /v1/responses HTTP/1.1\r\nHost: local\r\nContent-Length: 2\r\nx-symbiotic-request-id: synthetic-job\r\n\r\n{}").await.unwrap();
    let owner = process.clone();
    let handler = tokio::spawn(async move { connection(&owner, server, false).await });
    tokio::time::timeout(Duration::from_secs(2), pass.changed.notified())
        .await
        .unwrap();
    let settings = &process.config().passthrough;
    pass.publish_health(settings, "running").await.unwrap();
    let health: Value =
        serde_json::from_slice(&fs::read(settings.health_path.as_ref().unwrap()).unwrap()).unwrap();
    let waiting = &health["routes"][0]["waiting"][0];
    let since = waiting["since"].as_i64().unwrap();
    assert!(since <= Utc::now().timestamp());
    assert_eq!(
        waiting,
        &json!({"request_id":"synthetic-job","reason":"slot","since":since})
    );
    tokio::time::advance(Duration::from_millis(250)).await;
    write_private(
        &dir.path().join("login.json.renewal"),
        b"uncertain_rotation",
    );
    drop(permit);
    let (status, headers, body) = decoded(&read(caller).await);
    assert_eq!(
        (status, body),
        (
            503,
            br#"{"error":{"code":"credential_unavailable"}}"#.to_vec()
        )
    );
    let waited = headers
        .lines()
        .find_map(|l| l.strip_prefix("x-symbiotic-queue-waited-ms: "))
        .unwrap();
    assert_eq!(waited.parse::<u64>().unwrap(), 250);
    handler.await.unwrap().unwrap();
    pass.publish_health(settings, "running").await.unwrap();
    let health: Value =
        serde_json::from_slice(&fs::read(settings.health_path.as_ref().unwrap()).unwrap()).unwrap();
    assert_eq!(health["routes"][0]["waiting"], json!([]));
}

#[tokio::test]
async fn safe_presend_renewal_failure_recovers_on_the_next_socket_request() {
    let provider = Fixture::start().await;
    let address = provider.base.strip_prefix("http://").unwrap().to_owned();
    let mut unavailable = Fixture::without_provider();
    unavailable.base = provider.base.clone();
    drop(provider);
    let harness = Harness::start(&unavailable, |config| {
        login_config(config);
        let path = config.state_dir.parent().unwrap().join("login.json");
        let mut store: Value = serde_json::from_slice(&fs::read(&path).unwrap()).unwrap();
        store["expires_at"] = json!(Utc::now().timestamp() + 30);
        write_private(&path, &serde_json::to_vec(&store).unwrap());
    })
    .await;
    assert_eq!(decoded(&harness.call().await.await.unwrap()).0, 503);
    let mut restored = Fixture::at(&address).await;
    let call = harness.call().await;
    let exchange = restored.next().await;
    assert!(exchange.head.starts_with("POST /oauth/token HTTP/1.1"));
    exchange.reply.send(renewal()).ok().unwrap();
    let request = restored.next().await;
    assert!(
        request
            .head
            .contains("authorization: Bearer synthetic-new-access")
    );
    request.reply.send(Reply::json()).ok().unwrap();
    assert_eq!(decoded(&call.await.unwrap()).2, br#"{"result":"ok"}"#);
}

#[tokio::test]
async fn completed_item_behind_partial_before_headers_survives_disconnect() {
    let mut fixture = Fixture::start().await;
    let harness = Harness::start(&fixture, |_| {}).await;
    let original = json!({"input":[{"role":"user","content":"question"}]});
    let caller = harness
        .connect("/v1/responses", &serde_json::to_vec(&original).unwrap(), "")
        .await;
    let retained = json!({"id":"retained","type":"reasoning","encrypted_content":"opaque"});
    let events = [
        json!({"type":"response.output_text.delta","item_id":"partial","output_index":0,"delta":"discard me"}),
        json!({"type":"response.output_item.done","output_index":1,"item":retained}),
    ];
    fixture
        .next()
        .await
        .reply
        .send(Reply {
            status: 200,
            headers: vec![("content-type".into(), "text/event-stream".into())],
            body: events
                .into_iter()
                .flat_map(|v| format!("data: {v}\n\n").into_bytes())
                .collect(),
        })
        .ok()
        .unwrap();
    harness
        .health_where(|h| !h["routes"][0]["cooldown_until"].is_null())
        .await;
    advance_clock(Duration::from_secs(1)).await;
    let continuation = fixture.next().await;
    let mut expected = original;
    expected["input"]
        .as_array_mut()
        .unwrap()
        .push(retained.clone());
    assert_eq!(
        serde_json::from_slice::<Value>(&continuation.body).unwrap(),
        expected
    );
    let answer = json!({"id":"answer","type":"message","content":[]});
    let events = [
        json!({"type":"response.created","response":{"id":"second"}}),
        json!({"type":"response.output_item.done","output_index":0,"item":answer}),
        json!({"type":"response.completed","response":{"id":"second","output":[answer]}}),
    ];
    continuation
        .reply
        .send(Reply {
            status: 200,
            headers: vec![("content-type".into(), "text/event-stream".into())],
            body: events
                .into_iter()
                .flat_map(|v| format!("data: {v}\n\n").into_bytes())
                .collect(),
        })
        .ok()
        .unwrap();
    let (status, _, body) = decoded(&read(caller).await);
    assert_eq!(status, 200);
    let events = ResponsesAdapter::default().feed(&body, 100_000).unwrap();
    assert_eq!(
        events
            .iter()
            .map(|e| e.record().value["type"].clone())
            .collect::<Vec<_>>(),
        vec![
            json!("response.output_item.done"),
            json!("response.output_item.done"),
            json!("response.completed")
        ]
    );
    assert_eq!(
        events.last().unwrap().record().value["response"]["output"],
        json!([retained, answer])
    );
    assert!(!String::from_utf8(body).unwrap().contains("discard me"));
}

#[tokio::test]
async fn account_gate_wait_does_not_consume_the_upstream_timeout() {
    let mut fixture = Fixture::start().await;
    let harness = Harness::start(&fixture, |_| {}).await;
    let model::ModelRequestAdmission::Ready(grant) =
        harness.account().request_admission().await.unwrap()
    else {
        panic!("ready account");
    };
    let call = harness.call().await;
    // A pending receive proves no provider dispatch while holding the gate.
    // Its duration exceeds the configured one-second upstream read timeout.
    tokio::time::pause();
    assert!(
        tokio::time::timeout(Duration::from_millis(1100), fixture.incoming.recv())
            .await
            .is_err()
    );
    tokio::time::resume();
    drop(grant);
    fixture.next().await.reply.send(Reply::json()).ok().unwrap();
    assert_eq!(decoded(&call.await.unwrap()).2, br#"{"result":"ok"}"#);
}

#[tokio::test]
async fn static_unauthorized_ignores_retry_overrides() {
    let mut fixture = Fixture::start().await;
    let hook: RetryHook = Arc::new(|_| {
        Some(RetryRule {
            action: RetryAction::RetrySame,
            max_attempts: Some(2),
            backoff: RetryBackoff {
                base_delay_ms: Some(1),
            },
        })
    });
    let harness = Harness::with_hook(&fixture, |_| {}, Some(hook)).await;
    let call = harness.call().await;
    fixture
        .next()
        .await
        .reply
        .send(Reply {
            status: 401,
            headers: Vec::new(),
            body: b"discarded upstream body".to_vec(),
        })
        .ok()
        .unwrap();
    let bytes = tokio::select! {
        response = call => response.unwrap(),
        _ = fixture.incoming.recv() => panic!("static-key 401 resent the rejected credential"),
    };
    let (status, _, body) = decoded(&bytes);
    assert_eq!(
        (status, body),
        (401, br#"{"error":{"code":"upstream_status"}}"#.to_vec())
    );
    assert!(fixture.incoming.try_recv().is_err());
}

#[tokio::test]
async fn credential_in_response_header_name_is_dropped_from_reply_and_health() {
    let mut fixture = Fixture::start().await;
    let configured = format!("x-{KEY}-reply");
    let recognized = format!("x-{KEY}-limit-name");
    let harness = Harness::start(&fixture, |config| {
        config.passthrough.routes[0]
            .return_headers
            .push(configured.clone());
    })
    .await;
    let call = harness.call().await;
    let mut reply = Reply::json();
    reply.headers.extend([
        (configured, "safe".into()),
        (recognized, "1".into()),
        ("x-codex-primary-used-percent".into(), "7".into()),
    ]);
    fixture.next().await.reply.send(reply).ok().unwrap();
    let (status, headers, body) = decoded(&call.await.unwrap());
    assert_eq!((status, body), (200, br#"{"result":"ok"}"#.to_vec()));
    assert!(!headers.contains(KEY));
    assert!(headers.contains("x-codex-primary-used-percent: 7\r\n"));
    let health = harness
        .health_where(|h| h["routes"][0]["rate_limits"]["x-codex-primary-used-percent"] == "7")
        .await;
    assert_eq!(
        health["routes"][0]["rate_limits"],
        json!({"x-codex-primary-used-percent":"7"})
    );
}

#[tokio::test]
async fn deadline_crossing_between_clock_reads_allows_socket_dispatch() {
    for session_hold in [false, true] {
        let mut fixture = Fixture::start().await;
        let deadline = Utc::now() - chrono::Duration::seconds(1);
        let reads = std::sync::atomic::AtomicUsize::new(0);
        let clock = Arc::new(move || {
            if reads.fetch_add(1, std::sync::atomic::Ordering::SeqCst) == 0 {
                deadline - chrono::Duration::milliseconds(1)
            } else {
                deadline + chrono::Duration::milliseconds(1)
            }
        });
        let harness = Harness::with_clock(
            &fixture,
            |config| {
                if session_hold {
                    config.passthrough.routes[0].new_session = Some(NewSessionConfig {
                        session_headers: vec!["session-id".into()],
                    });
                }
            },
            None,
            Some(clock),
        )
        .await;
        if session_hold {
            let pass = &harness.process.inner.passthrough;
            pass.routes[0].retries.sessions.state.lock().unwrap().until = Some(deadline);
        } else {
            harness.account().note_cooldown(deadline).await.unwrap();
        }
        let caller = harness
            .connect("/v1/responses", b"{}", "session-id: synthetic-session\r\n")
            .await;
        fixture.next().await.reply.send(Reply::json()).ok().unwrap();
        assert_eq!(decoded(&read(caller).await).2, br#"{"result":"ok"}"#);
    }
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

#[tokio::test(flavor = "current_thread")]
async fn passthrough_retry_logs_share_validated_request_id_and_complete_once() {
    let (capture, _subscriber) = LogCapture::install("off,symbiotic_gateway::passthrough=debug");
    let mut fixture = Fixture::start().await;
    let harness = Harness::start(&fixture, |_| {}).await;
    let caller = harness
        .connect(
            "/v1/responses",
            br#"{"token":"synthetic-body-token"}"#,
            "x-symbiotic-request-id: synthetic-request\r\n",
        )
        .await;
    fixture
        .next()
        .await
        .reply
        .send(Reply::rate(0))
        .ok()
        .unwrap();
    fixture.next().await.reply.send(Reply::json()).ok().unwrap();
    assert_eq!(decoded(&read(caller).await).0, 200);
    let lines = capture.lines();
    assert!(!lines.is_empty(), "request logging must not pass vacuously");
    for message in [
        "request admitted",
        "queue wait",
        "request sent",
        "upstream status",
        "upstream failure",
        "request completed",
    ] {
        assert!(
            lines.iter().any(|line| line["message"] == message),
            "missing {message}: {lines:?}"
        );
    }
    for line in &lines {
        assert_eq!(
            line["spans"][0]["request_id"], "synthetic-request",
            "{line}"
        );
        assert_eq!(line["spans"][0]["name"], "model_request");
        assert!(line["target"].as_str().is_some());
        assert!(line.get("fields").is_none());
        assert!(line.get("span").is_none());
    }
    let completed: Vec<_> = lines
        .iter()
        .filter(|line| line["message"] == "request completed")
        .collect();
    assert_eq!(completed.len(), 1);
    let completed = completed[0];
    assert_eq!(
        (
            completed["route"].as_str(),
            completed["outcome"].as_str(),
            completed["status"].as_u64(),
            completed["attempts"].as_u64()
        ),
        (Some("responses"), Some("complete"), Some(200), Some(2))
    );
    assert!(completed["queue_waited_ms"].is_u64());
    assert!(completed["elapsed_ms"].is_u64());
    println!("captured request completed: {completed}");
}

#[tokio::test(flavor = "current_thread")]
async fn passthrough_absent_request_id_logs_one_local_uuid() {
    let (capture, _subscriber) = LogCapture::install("off,symbiotic_gateway::passthrough=info");
    let mut fixture = Fixture::start().await;
    let harness = Harness::start(&fixture, |_| {}).await;
    let caller = harness.connect("/v1/responses", b"{}", "").await;
    fixture.next().await.reply.send(Reply::json()).ok().unwrap();
    assert_eq!(decoded(&read(caller).await).0, 200);
    let lines = capture.lines();
    assert!(!lines.is_empty(), "request logging must not pass vacuously");
    let id = lines[0]["spans"][0]["request_id"].as_str().unwrap();
    let uuid = uuid::Uuid::parse_str(id.strip_prefix("local-").expect("local request ID")).unwrap();
    assert_eq!(uuid.get_version_num(), 4);
    for line in &lines {
        assert_eq!(line["spans"][0]["request_id"], id);
    }
    assert_eq!(
        lines
            .iter()
            .filter(|line| line["message"] == "request completed")
            .count(),
        1
    );
}

#[tokio::test(flavor = "current_thread")]
async fn passthrough_local_refusals_log_one_completion_with_returned_code_and_status() {
    for (headers, status, code) in [
        (
            format!("x-symbiotic-request-id: {KEY}\r\n"),
            400,
            "request_id_invalid",
        ),
        (
            "x-symbiotic-request-id: synthetic-request\r\nx-symbiotic-retry-policy: unknown\r\n"
                .into(),
            400,
            "retry_policy_unknown",
        ),
        (
            "x-symbiotic-request-id: synthetic-request\r\n".into(),
            429,
            "rate_limited",
        ),
        (
            "x-symbiotic-request-id: synthetic-request\r\n".into(),
            503,
            "credential_unavailable",
        ),
    ] {
        let (capture, _subscriber) = LogCapture::install("off,symbiotic_gateway::passthrough=info");
        let mut fixture = Fixture::start().await;
        let harness = Harness::start(&fixture, |c| {
            if status == 503 {
                login_config(c);
            }
            c.passthrough.routes[0].max_queue_wait_seconds = Some(0);
        })
        .await;
        if status == 503 {
            write_private(
                &harness._dir.path().join("login.json.renewal"),
                b"uncertain_rotation",
            );
        }
        let caller = harness.connect("/v1/responses", b"{}", &headers).await;
        if status == 429 {
            fixture
                .next()
                .await
                .reply
                .send(Reply::rate(1))
                .ok()
                .unwrap();
        }
        let (actual, _, body) = decoded(&read(caller).await);
        assert_eq!(
            (actual, serde_json::from_slice::<Value>(&body).unwrap()),
            (status, json!({"error":{"code":code}}))
        );
        let lines = capture.lines();
        let completed: Vec<_> = lines
            .iter()
            .filter(|line| line["message"] == "request completed")
            .collect();
        assert_eq!(completed.len(), 1, "{lines:?}");
        assert_eq!(
            (
                completed[0]["outcome"].as_str(),
                completed[0]["status"].as_u64(),
                completed[0]["attempts"].as_u64()
            ),
            (
                Some(code),
                Some(u64::from(status)),
                Some(u64::from(status == 429))
            )
        );
        let id = completed[0]["spans"][0]["request_id"].as_str().unwrap();
        if code == "request_id_invalid" {
            assert!(id.starts_with("local-"));
        } else {
            assert_eq!(id, "synthetic-request");
        }
        assert!(fixture.incoming.try_recv().is_err());
    }
}

#[tokio::test(flavor = "current_thread")]
async fn passthrough_warn_only_logging_keeps_request_id_on_upstream_failure() {
    let (capture, _subscriber) = LogCapture::install("warn");
    let mut fixture = Fixture::start().await;
    let harness = Harness::start(&fixture, |_| {}).await;
    let caller = harness
        .connect(
            "/v1/responses",
            b"{}",
            "x-symbiotic-request-id: synthetic-request\r\n",
        )
        .await;
    fixture
        .next()
        .await
        .reply
        .send(Reply::rate(0))
        .ok()
        .unwrap();
    fixture.next().await.reply.send(Reply::json()).ok().unwrap();
    assert_eq!(decoded(&read(caller).await).0, 200);
    let lines = capture.lines();
    let failure = lines
        .iter()
        .find(|line| line["message"] == "upstream failure")
        .expect("upstream failure is a warning");
    assert_eq!(failure["spans"][0]["request_id"], "synthetic-request");
    assert!(
        failure.get("provider_message").is_none(),
        "absent provider message stays absent"
    );
    assert!(lines.iter().all(|line| line["level"] != "INFO"));
}

#[tokio::test(flavor = "current_thread")]
async fn passthrough_early_refusals_and_body_disconnect_log_one_completion() {
    for (request, status, outcome, expected_id) in [
        ("MALFORMED\r\n\r\n", Some(400), "invalid_request", None),
        (
            "POST /v1/unknown HTTP/1.1\r\nHost: ignored.invalid\r\nContent-Length: 0\r\nx-symbiotic-request-id: synthetic-request\r\n\r\n",
            Some(404),
            "route_not_found",
            Some("synthetic-request"),
        ),
        (
            "POST /v1/responses HTTP/1.1\r\nHost: ignored.invalid\r\nContent-Length: 3\r\nx-symbiotic-request-id: synthetic-request\r\n\r\nabc",
            Some(413),
            "request_too_large",
            Some("synthetic-request"),
        ),
        (
            "POST /v1/responses HTTP/1.1\r\nHost: ignored.invalid\r\nContent-Length: 2\r\nx-symbiotic-request-id: synthetic-request\r\n\r\n{",
            None,
            "cancelled",
            Some("synthetic-request"),
        ),
    ] {
        let (capture, _subscriber) = LogCapture::install("off,symbiotic_gateway::passthrough=info");
        let mut fixture = Fixture::start().await;
        let harness = Harness::start(&fixture, |config| {
            config.passthrough.routes[0].max_request_bytes = 2;
        })
        .await;
        let mut caller = UnixStream::connect(harness.path()).await.unwrap();
        caller.write_all(request.as_bytes()).await.unwrap();
        if let Some(status) = status {
            caller.shutdown().await.unwrap();
            let (actual, _, body) = decoded(&read(caller).await);
            assert_eq!(
                (actual, serde_json::from_slice::<Value>(&body).unwrap()),
                (status, json!({"error":{"code":outcome}})),
            );
        } else {
            // Keep the peer connected until accept; EOF before Content-Length
            // bytes still cancels body receipt before forwarding.
            caller.shutdown().await.unwrap();
        }
        let lines = tokio::time::timeout(Duration::from_secs(4), async {
            loop {
                let lines = capture.lines();
                if lines
                    .iter()
                    .any(|line| line["message"] == "request completed")
                {
                    break lines;
                }
                tokio::task::yield_now().await;
            }
        })
        .await
        .expect("early exit must complete its request record");
        let completed: Vec<_> = lines
            .iter()
            .filter(|line| line["message"] == "request completed")
            .collect();
        assert_eq!(completed.len(), 1, "{lines:?}");
        let completed = completed[0];
        assert_eq!(
            (
                completed["outcome"].as_str(),
                completed["status"].as_u64(),
                completed["attempts"].as_u64(),
                completed["queue_waited_ms"].as_u64()
            ),
            (Some(outcome), status.map(u64::from), Some(0), Some(0)),
        );
        if status.is_none() {
            assert!(completed.get("status").is_none());
        }
        assert!(completed["elapsed_ms"].is_u64());
        let id = completed["spans"][0]["request_id"].as_str().unwrap();
        if let Some(expected) = expected_id {
            assert_eq!(id, expected);
        } else {
            let uuid = uuid::Uuid::parse_str(id.strip_prefix("local-").unwrap()).unwrap();
            assert_eq!(uuid.get_version_num(), 4);
        }
        for line in &lines {
            assert_ne!(line["message"], "request refused");
            assert_eq!(line["spans"][0]["name"], "model_request");
            assert_eq!(line["spans"][0]["request_id"], id);
        }
        assert!(fixture.incoming.try_recv().is_err());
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

#[tokio::test]
async fn owner_socket_retry_receipt_cannot_be_reused_as_a_caller_id() {
    let mut provider = Fixture::start().await;
    let harness = Harness::start(&provider, |_| {}).await;

    let caller = harness
        .connect("/v1/responses", b"{}", "x-symbiotic-request-id: ticket\r\n")
        .await;
    let first = provider.next().await;
    first.reply.send(Reply::rate(0)).ok().unwrap();
    let retry = provider.next().await;
    retry.reply.send(Reply::json()).ok().unwrap();
    assert_eq!(decoded(&read(caller).await).0, 200);

    let records = request_records(&harness).await;
    assert_eq!(records.len(), 2);
    assert_eq!(records[0]["request_id"], "ticket");
    assert_eq!(records[1]["request_id"], "ticket.2");

    let caller = harness
        .connect(
            "/v1/responses",
            b"{}",
            "x-symbiotic-request-id: ticket.2\r\n",
        )
        .await;
    let (status, _, body) = decoded(&read(caller).await);
    assert_eq!(status, 400);
    assert_eq!(
        serde_json::from_slice::<Value>(&body).unwrap(),
        json!({"error":{"code":"request_id_invalid"}})
    );
    assert!(provider.incoming.try_recv().is_err());
    assert_eq!(request_records(&harness).await.len(), 2);
}

#[tokio::test]
async fn chat_completions_static_key_stream_and_json_preserve_wire_and_record_reported_usage() {
    for stream in [false, true] {
        for usage in [false, true] {
            let mut fixture = Fixture::start().await;
            let harness = Harness::start(&fixture, chat_config).await;
            let caller = harness
                .connect(
                    "/v1/chat/completions",
                    br#"{"stream_options":{"include_usage":true}}"#,
                    "",
                )
                .await;
            let upstream = fixture.next().await;
            assert!(
                upstream
                    .head
                    .contains(&format!("authorization: Bearer {KEY}\r\n"))
            );
            assert_eq!(
                upstream.body,
                br#"{"stream_options":{"include_usage":true}}"#
            );
            let reply = chat_reply(stream, usage);
            let expected = String::from_utf8(reply.body.clone())
                .unwrap()
                .replace(KEY, "[REDACTED]")
                .into_bytes();
            upstream.reply.send(reply).ok().unwrap();
            let (status, _, body) = decoded(&read(caller).await);
            assert_eq!((status, body), (200, expected));
            let records = request_records(&harness).await;
            assert_eq!(records.len(), 1);
            assert_eq!(
                records[0]["usage"]["normalized"],
                if usage {
                    json!({"input_tokens":7,"cached_input_tokens":2,"output_tokens":3,"reasoning_tokens":1})
                } else {
                    Value::Null
                }
            );
        }
    }
}

#[tokio::test]
async fn chat_completions_pre_byte_throttle_and_server_failure_retry_through_shared_cooldown() {
    for status in [429, 503] {
        let mut fixture = Fixture::start().await;
        let harness = Harness::start(&fixture, chat_config).await;
        let caller = harness.connect("/v1/chat/completions", b"{}", "").await;
        let mut failure = Reply::rate(60);
        failure.status = status;
        fixture.next().await.reply.send(failure).ok().unwrap();
        harness
            .health_where(|h| h["routes"][0]["retried_events"][status.to_string()] == 1)
            .await;
        assert!(harness.account().cooldown_until().await.unwrap().is_some());
        assert!(fixture.incoming.try_recv().is_err());
        advance_clock(Duration::from_secs(61)).await;
        let reply = chat_reply(true, true);
        let expected = String::from_utf8(reply.body.clone())
            .unwrap()
            .replace(KEY, "[REDACTED]")
            .into_bytes();
        fixture.next().await.reply.send(reply).ok().unwrap();
        assert_eq!(decoded(&read(caller).await).2, expected);
        let records = request_records(&harness).await;
        assert_eq!(records.len(), 2);
        assert_eq!(records[0]["status"], status);
        assert_eq!(records[0]["usage"], Value::Null);
        assert_eq!(records[0]["meter"]["provider"]["retry-after"], "60");
        assert_eq!(
            records[1]["request_id"],
            format!("{}.2", records[0]["request_id"].as_str().unwrap())
        );
        assert_eq!(records[1]["status"], 200);
        assert_eq!(
            records[1]["usage"]["normalized"],
            json!({"input_tokens":7,"cached_input_tokens":2,"output_tokens":3,"reasoning_tokens":1})
        );
    }
}

#[tokio::test(flavor = "current_thread")]
async fn kimi_429_account_limits_reach_caller_after_one_attempt_as_final() {
    for message in [
        "You've reached your 5-hour usage limit. Your quota will reset when the current 5-hour window ends. To continue now, purchase extra usage or upgrade your plan: https://www.kimi.com/membership/subscription?tab=quota",
        "You've reached your weekly (7-day) usage limit. Your quota will reset when the current 7-day window ends.",
        "You've reached your monthly usage limit for this billing cycle. Your quota will be refreshed in the next cycle.",
        "Your credit balance is insufficient. To continue, purchase extra usage or upgrade your plan.",
        "Your organization's Extra Usage balance has run out. Please contact your organization admin to add more Extra Usage.",
        "You've reached the Extra Usage limit set for your account by your organization. Please contact your organization admin to increase your limit.",
        "You've reached your concurrent request limit. Please wait for your ongoing requests to finish and try again.",
    ] {
        let (capture, _subscriber) = LogCapture::install("warn");
        let mut fixture = Fixture::start().await;
        let harness = Harness::start(&fixture, |config| {
            chat_config(config);
            quota_config(config);
            config.passthrough.routes[0].error_messages.extend(
                [
                    "credit balance is insufficient",
                    "Extra Usage balance has run out",
                    "Extra Usage limit set for your account",
                ]
                .map(|contains| ErrorMessageRule {
                    contains: contains.into(),
                    code: "provider_quota_exhausted".into(),
                }),
            );
        })
        .await;
        let caller = harness.connect("/v1/chat/completions", b"{}", "").await;
        fixture
            .next()
            .await
            .reply
            .send(Reply {
                status: 429,
                headers: vec![("retry-after".into(), "60".into())],
                body: serde_json::to_vec(
                    &json!({"error":{"type":"rate_limit_error","message":message}}),
                )
                .unwrap(),
            })
            .ok()
            .unwrap();
        let (status, _, body) = decoded(&read(caller).await);
        assert_eq!(
            (status, serde_json::from_slice::<Value>(&body).unwrap()),
            (429, json!({"error":{"code":"upstream_status"}})),
            "{message}"
        );
        assert!(
            fixture.incoming.try_recv().is_err(),
            "exactly one upstream request: {message}"
        );
        let failures: Vec<_> = capture
            .lines()
            .into_iter()
            .filter(|line| line["message"] == "upstream failure")
            .map(|line| {
                json!([
                    line["status"],
                    line["code"],
                    line["class"],
                    line["action"],
                    line["attempt"],
                    line["provider_message"]
                ])
            })
            .collect();
        assert_eq!(
            failures,
            vec![json!([
                429,
                if message.contains("concurrent request limit") {
                    "provider_risk_control"
                } else {
                    "provider_quota_exhausted"
                },
                "Final",
                "fail",
                1,
                message
            ])]
        );
    }
}

#[tokio::test(flavor = "current_thread")]
async fn kimi_429_transient_and_unknown_messages_still_retry_as_throttle() {
    for message in [
        "We're receiving too many requests at the moment. Please wait a moment and try again.",
        "The engine is currently overloaded, please try again later",
        "Synthetic unknown throttle",
    ] {
        let (capture, _subscriber) = LogCapture::install("warn");
        let mut fixture = Fixture::start().await;
        let harness = Harness::start(&fixture, chat_config).await;
        let caller = harness.connect("/v1/chat/completions", b"{}", "").await;
        fixture
            .next()
            .await
            .reply
            .send(Reply {
                status: 429,
                headers: vec![("retry-after".into(), "60".into())],
                body: serde_json::to_vec(
                    &json!({"error":{"type":"rate_limit_error","message":message}}),
                )
                .unwrap(),
            })
            .ok()
            .unwrap();
        harness
            .health_where(|h| h["routes"][0]["retried_events"]["rate_limit_error"] == 1)
            .await;
        advance_clock(Duration::from_secs(61)).await;
        let reply = chat_reply(false, true);
        let expected = String::from_utf8(reply.body.clone())
            .unwrap()
            .replace(KEY, "[REDACTED]")
            .into_bytes();
        fixture.next().await.reply.send(reply).ok().unwrap();
        let (status, _, body) = decoded(&read(caller).await);
        assert_eq!((status, body), (200, expected), "{message}");
        assert!(
            fixture.incoming.try_recv().is_err(),
            "exactly two upstream requests: {message}"
        );
        let failures: Vec<_> = capture
            .lines()
            .into_iter()
            .filter(|line| line["message"] == "upstream failure")
            .map(|line| {
                json!([
                    line["status"],
                    line["code"],
                    line["class"],
                    line["action"],
                    line["attempt"],
                    line["provider_message"]
                ])
            })
            .collect();
        assert_eq!(
            failures,
            vec![json!([
                429,
                "rate_limit_error",
                "Throttle",
                "retry_same",
                1,
                message
            ])]
        );
    }
}

// Controlled provider bytes use a channel, never a sleep or reqwest chunk assumptions.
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

#[tokio::test]
async fn chat_completions_scrubs_credentials_split_across_provider_chunks() {
    let (fixture, progress) = chat_stream_fixture().await;
    let harness = Harness::start(&fixture, chat_config).await;
    let caller = harness.connect("/v1/chat/completions", b"{}", "").await;
    let wire = format!(
        "data: {{\"choices\":[{{\"index\":0,\"delta\":{{\"content\":\"{KEY}\"}}}}]}}\n\ndata: [DONE]\n\n"
    );
    for byte in wire.bytes() {
        progress.send(vec![byte]).await.unwrap();
    }
    drop(progress);
    assert_eq!(
        decoded(&read(caller).await).2,
        wire.replace(KEY, "[REDACTED]").as_bytes()
    );
}

#[tokio::test]
async fn chat_completions_failure_after_first_byte_is_visible_even_with_retry_override() {
    for provider_error in [false, true] {
        let (fixture, progress) = chat_stream_fixture().await;
        let hook: RetryHook = Arc::new(|_| {
            Some(RetryRule {
                action: RetryAction::RetrySame,
                max_attempts: Some(3),
                backoff: RetryBackoff {
                    base_delay_ms: Some(1),
                },
            })
        });
        let harness = Harness::with_hook(&fixture, chat_config, Some(hook)).await;
        let mut caller = harness.connect("/v1/chat/completions", b"{}", "").await;
        let first = b"data: {\"choices\":[{\"index\":0,\"delta\":{\"content\":\"answer\"}}]}\n\n";
        progress.send(first.to_vec()).await.unwrap();
        let mut received = Vec::new();
        tokio::time::timeout(Duration::from_secs(2), async {
            while !received.ends_with(b"\n\n\r\n") {
                received.push(caller.read_u8().await.unwrap());
            }
        })
        .await
        .unwrap();
        if provider_error {
            progress
                .send(b"data: {\"error\":{\"code\":\"slow_down\"}}\n\n".to_vec())
                .await
                .unwrap();
        }
        drop(progress);
        received.extend(read(caller).await);
        let (status, _, body) = decoded(&received);
        let mut expected = first.to_vec();
        expected.extend_from_slice(if provider_error {
            b"data: {\"error\":{\"code\":\"slow_down\"}}\n\n"
        } else {
            b"event: error\ndata: {\"type\":\"error\",\"code\":\"upstream_disconnect\"}\n\n"
        });
        assert_eq!((status, body), (200, expected));
        let records = request_records(&harness).await;
        assert_eq!(records.len(), 1);
        assert_eq!(records[0]["usage"], Value::Null);
    }
}

#[tokio::test]
async fn chat_completions_disconnect_before_first_byte_retries_original_request() {
    let mut fixture = Fixture::start().await;
    let harness = Harness::start(&fixture, |c| {
        chat_config(c);
        c.passthrough.routes[0].retry_policy.insert(
            ErrorClass::Network,
            RetryRule {
                action: RetryAction::RetrySame,
                max_attempts: Some(2),
                backoff: RetryBackoff {
                    base_delay_ms: Some(1),
                },
            },
        );
    })
    .await;
    let caller = harness.connect("/v1/chat/completions", b"{}", "").await;
    drop(fixture.next().await.reply);
    let retried = fixture.next().await;
    assert_eq!(retried.body, b"{}");
    let reply = chat_reply(true, false);
    let expected = reply.body.clone();
    retried.reply.send(reply).ok().unwrap();
    assert_eq!(decoded(&read(caller).await).2, expected);
}

#[tokio::test]
async fn chat_completions_get_model_listing_relays_json_with_scrubbing() {
    let mut fixture = Fixture::start().await;
    let harness = Harness::start(&fixture, |c| {
        chat_config(c);
        let route = &mut c.passthrough.routes[0];
        route.method = PassthroughMethod::Get;
        route.path = "/v1/models".into();
        route.destination = "https://provider.invalid/v1/models".into();
    })
    .await;
    let mut caller = UnixStream::connect(harness.path()).await.unwrap();
    caller
        .write_all(b"GET /v1/models HTTP/1.1\r\nHost: ignored.invalid\r\n\r\n")
        .await
        .unwrap();
    let upstream = fixture.next().await;
    assert!(upstream.head.starts_with("GET /v1/models HTTP/1.1\r\n"));
    assert_eq!(upstream.body, b"");
    let mut reply = Reply::json();
    reply.body = format!(
        "{{\"object\":\"list\",\"data\":[{{\"id\":\"synthetic-model\",\"owner\":\"{KEY}\"}}]}}"
    )
    .into_bytes();
    let expected = String::from_utf8(reply.body.clone())
        .unwrap()
        .replace(KEY, "[REDACTED]");
    upstream.reply.send(reply).ok().unwrap();
    assert_eq!(decoded(&read(caller).await).2, expected.as_bytes());
    let records = request_records(&harness).await;
    assert_eq!(records.len(), 1);
    assert_eq!(records[0]["usage"], Value::Null);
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
#[tokio::test(flavor = "current_thread")]
async fn passthrough_money_low_balance_polls_warn_once_and_recovery_rearms() {
    let (capture, _guard) = LogCapture::install("warn");
    let mut fixture = Fixture::start().await;
    let harness = Harness::start(&fixture, balance_config).await;
    fixture
        .next()
        .await
        .reply
        .send(Reply::status(503))
        .ok()
        .unwrap();
    let initial = harness
        .health_where(|h| h["routes"][0]["balance"]["last_read_error"] == "upstream_status")
        .await;
    assert_eq!(
        initial["routes"][0]["balance"],
        json!({
            "currency":"USD", "total_nano_units":null, "is_available":null,
            "read_at":null, "error_at":initial["routes"][0]["balance"]["error_at"],
            "last_read_error":"upstream_status", "low":false
        })
    );
    assert!(initial["routes"][0]["balance"]["error_at"].is_i64());
    advance_clock(Duration::from_secs(11)).await;
    let mut warning_count = 0;
    for (index, amount, available, low, expected_warnings) in [
        (0, "4.25", true, true, 1),
        (1, "4.00", true, true, 1),
        (2, "5.00", true, false, 1),
        (3, "6.00", false, true, 2),
        (4, "1.00", false, true, 2),
    ] {
        if index > 0 {
            advance_clock(Duration::from_secs(11)).await;
        }
        let request = fixture.next().await;
        assert!(request.head.starts_with("GET /user/balance "));
        assert!(
            request
                .head
                .contains(&format!("authorization: Bearer {KEY}"))
        );
        request
            .reply
            .send(balance_reply(amount, available))
            .ok()
            .unwrap();
        let health = harness
            .health_where(|h| {
                h["routes"][0]["balance"]["total_nano_units"]
                    == DecimalAmount::parse(amount).unwrap().nano_units()
                    && h["routes"][0]["balance"]["low"] == low
            })
            .await;
        assert_eq!(
            health["routes"][0]["balance"]["last_read_error"],
            Value::Null
        );
        assert_eq!(health["routes"][0]["balance"]["error_at"], Value::Null);
        assert!(health["routes"][0]["balance"]["read_at"].is_i64());
        warning_count = capture
            .lines()
            .iter()
            .filter(|v| v["message"] == "provider balance low")
            .count();
        assert_eq!(warning_count, expected_warnings);
    }
    assert_eq!(warning_count, 2);
    // Failure streaks retain the last observation and emit only one safe diagnostic.
    for index in 0..2 {
        let previous_health = harness.health_where(|_| true).await;
        let previous = previous_health["routes"][0]["balance"]["read_at"]
            .as_i64()
            .unwrap();
        let previous_attempt = previous_health["routes"][0]["balance"]["error_at"]
            .as_i64()
            .unwrap_or(previous);
        advance_clock(Duration::from_secs(11)).await;
        fixture
            .next()
            .await
            .reply
            .send(Reply::status(503))
            .ok()
            .unwrap();
        let health = harness
            .health_where(|h| {
                h["routes"][0]["balance"]["last_read_error"] == "upstream_status"
                    && h["routes"][0]["balance"]["error_at"]
                        .as_i64()
                        .is_some_and(|at| at > previous_attempt)
            })
            .await;
        assert_eq!(
            health["routes"][0]["balance"],
            json!({
                "currency":"USD", "total_nano_units":1_000_000_000u64,
                "is_available":false, "read_at":previous,
                "last_read_error":"upstream_status", "error_at":health["routes"][0]["balance"]["error_at"],
                "low":true
            })
        );
        if index == 0 {
            assert_eq!(
                capture
                    .lines()
                    .iter()
                    .filter(|v| v["message"] == "provider balance read failed")
                    .count(),
                2
            );
        }
    }
    assert_eq!(
        capture
            .lines()
            .iter()
            .filter(|v| v["message"] == "provider balance read failed")
            .count(),
        2
    );
    advance_clock(Duration::from_secs(11)).await;
    fixture
        .next()
        .await
        .reply
        .send(balance_reply("10", true))
        .ok()
        .unwrap();
    let health = harness
        .health_where(|h| h["routes"][0]["balance"]["total_nano_units"] == 10_000_000_000u64)
        .await;
    assert_eq!(
        health["routes"][0]["balance"]["last_read_error"],
        Value::Null
    );
    assert_eq!(health["routes"][0]["balance"]["error_at"], Value::Null);
    assert!(health["routes"][0]["balance"]["read_at"].is_i64());
}
#[tokio::test(flavor = "current_thread")]
async fn passthrough_money_insufficient_balance_is_final_one_attempt_and_single_flight_read() {
    let (capture, _guard) = LogCapture::install("symbiotic_gateway=info");
    let mut fixture = Fixture::start().await;
    let harness = Harness::start(&fixture, |c| {
        balance_config(c);
        c.passthrough.routes[0]
            .balance
            .as_mut()
            .unwrap()
            .interval_seconds = 3600;
    })
    .await;
    fixture
        .next()
        .await
        .reply
        .send(balance_reply("10", true))
        .ok()
        .unwrap();
    harness
        .health_where(|h| h["routes"][0]["balance"]["is_available"] == true)
        .await;
    advance_clock(Duration::from_secs(2)).await;
    let a = harness.connect("/v1/chat/completions", b"{}", "").await;
    let b = harness.connect("/v1/chat/completions", b"{}", "").await;
    let first = fixture.next().await;
    let second = fixture.next().await;
    for upstream in [first, second] {
        upstream
            .reply
            .send(Reply {
                status: 402,
                headers: vec![],
                body: br#"{"error":{"message":"402 - iNsUfFiCiEnT bAlAnCe: top up your account"}}"#
                    .to_vec(),
            })
            .ok()
            .unwrap();
    }
    let balance = fixture.next().await;
    assert!(balance.head.starts_with("GET /user/balance "));
    for caller in [a, b] {
        let response = decoded(&read(caller).await);
        assert_eq!(response.0, 402);
        assert!(
            String::from_utf8(response.2)
                .unwrap()
                .contains("provider_balance_exhausted")
        );
    }
    balance.reply.send(balance_reply("0", false)).ok().unwrap();
    harness
        .health_where(|h| h["routes"][0]["balance"]["low"] == true)
        .await;
    assert!(fixture.incoming.try_recv().is_err());
    let completed: Vec<_> = capture
        .lines()
        .into_iter()
        .filter(|v| v["message"] == "request completed")
        .collect();
    assert_eq!(completed.len(), 2);
    for event in completed {
        assert_eq!(
            (event["outcome"].as_str(), event["attempts"].as_u64()),
            (Some("provider_balance_exhausted"), Some(1))
        );
    }
    let failures: Vec<_> = capture
        .lines()
        .into_iter()
        .filter(|v| v["message"] == "upstream failure")
        .collect();
    assert_eq!(failures.len(), 2);
    for failure in failures {
        assert_eq!(failure["class"], "Final");
        assert_eq!(failure["code"], "provider_balance_exhausted");
    }
}

#[path = "request_record_tests.rs"]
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

#[tokio::test]
async fn gateway_429_quota_type_and_message_fail_after_one_send() {
    for (error, code) in [
        (
            json!({"type":"exceeded_current_quota_error","message":"Synthetic quota"}),
            "exceeded_current_quota_error",
        ),
        (
            json!({"message":"The quota of Token Plan has been exhausted"}),
            "provider_quota_exhausted",
        ),
        (
            json!({"message":"Synthetic USAGE LIMIT reached"}),
            "provider_quota_exhausted",
        ),
        (
            json!({"message":"Synthetic concurrent request limit"}),
            "provider_risk_control",
        ),
        // Both entries match; the first configured entry wins.
        (
            json!({"code":null,"message":"usage limit and concurrent request limit"}),
            "provider_quota_exhausted",
        ),
        // An explicit code takes precedence over type and message.
        (
            json!({"code":"provider_risk_control","type":"exceeded_current_quota_error","message":"usage limit"}),
            "provider_risk_control",
        ),
        // A matching message takes precedence over a type, as Kimi's generic type requires.
        (
            json!({"type":"rate_limit_error","message":"usage limit"}),
            "provider_quota_exhausted",
        ),
    ] {
        let (capture, _subscriber) = LogCapture::install("info");
        let mut fixture = Fixture::start().await;
        let harness = Harness::start(&fixture, quota_config).await;
        let call = harness.call().await;
        fixture
            .next()
            .await
            .reply
            .send(Reply {
                status: 429,
                headers: vec![],
                body: serde_json::to_vec(&json!({"error":error})).unwrap(),
            })
            .ok()
            .unwrap();
        let (status, _, body) = decoded(&call.await.unwrap());
        assert_eq!(
            (status, body),
            (429, br#"{"error":{"code":"upstream_status"}}"#.to_vec())
        );
        assert!(fixture.incoming.try_recv().is_err());
        let failures: Vec<_> = capture
            .lines()
            .into_iter()
            .filter(|line| line["message"] == "upstream failure")
            .map(|line| json!([line["code"], line["class"], line["action"], line["attempt"]]))
            .collect();
        assert_eq!(failures, vec![json!([code, "Final", "fail", 1])]);
        assert!(harness.account().cooldown_until().await.unwrap().is_none());
    }
}

#[tokio::test]
async fn gateway_429_stream_messages_use_route_codes_and_preserve_provider_events() {
    for terminal in ["error", "response.failed", "response.incomplete"] {
        let (capture, _subscriber) = LogCapture::install("info");
        let mut fixture = Fixture::start().await;
        let harness = Harness::start(&fixture, quota_config).await;
        let call = harness.call().await;
        let error = json!({"message":"Token Plan has been exhausted"});
        let value = if terminal == "error" {
            json!({"type":terminal,"error":error})
        } else {
            json!({"type":terminal,"response":{"error":error}})
        };
        let wire = format!("data: {value}\n\n").into_bytes();
        fixture
            .next()
            .await
            .reply
            .send(Reply {
                status: 200,
                headers: vec![("content-type".into(), "text/event-stream".into())],
                body: wire.clone(),
            })
            .ok()
            .unwrap();
        assert_eq!(decoded(&call.await.unwrap()).2, wire);
        let failures: Vec<_> = capture
            .lines()
            .into_iter()
            .filter(|line| line["message"] == "upstream failure")
            .map(|line| json!([line["code"], line["class"], line["action"], line["attempt"]]))
            .collect();
        assert_eq!(
            failures,
            vec![json!(["provider_quota_exhausted", "Final", "fail", 1])]
        );
    }
}

#[tokio::test]
async fn gateway_429_burst_retries_after_two_seconds_then_succeeds() {
    let mut fixture = Fixture::start().await;
    let harness = Harness::start(&fixture, |_| {}).await;
    let caller = harness
        .connect(
            "/v1/responses",
            b"{}",
            "x-symbiotic-request-id: synthetic-burst\r\n",
        )
        .await;
    let sent = Instant::now();
    fixture
        .next()
        .await
        .reply
        .send(Reply::rate(2))
        .ok()
        .unwrap();
    harness
        .health_where(|h| {
            h["routes"][0]["retried_events"]["429"] == 1
                && h["routes"][0]["waiting"]
                    .as_array()
                    .unwrap()
                    .iter()
                    .any(|w| w["reason"] == "cooldown")
        })
        .await;
    advance_clock(Duration::from_secs(1)).await;
    assert!(fixture.incoming.try_recv().is_err());
    advance_clock(Duration::from_secs(1)).await;
    fixture.next().await.reply.send(Reply::json()).ok().unwrap();
    assert!(sent.elapsed() >= Duration::from_secs(2));
    assert_eq!(decoded(&read(caller).await).2, Reply::json().body);
}

#[tokio::test]
async fn gateway_429_throttle_stops_after_ten_total_attempts() {
    let (capture, _subscriber) = LogCapture::install("info");
    let mut fixture = Fixture::start().await;
    let harness = Harness::start(&fixture, |_| {}).await;
    // Do not start the caller read timeout until all simulated waits have elapsed.
    let caller = harness
        .connect(
            "/v1/responses",
            b"{}",
            "x-symbiotic-request-id: synthetic-ten\r\n",
        )
        .await;
    for attempt in 1..=10 {
        fixture
            .next()
            .await
            .reply
            .send(Reply::rate(1))
            .ok()
            .unwrap();
        if attempt < 10 {
            harness
                .health_where(|h| {
                    h["routes"][0]["retried_events"]["429"] == attempt
                        && h["routes"][0]["waiting"]
                            .as_array()
                            .unwrap()
                            .iter()
                            .any(|w| w["reason"] == "cooldown")
                })
                .await;
            advance_clock(Duration::from_secs(1)).await;
        }
    }
    let (status, _, body) = decoded(&read(caller).await);
    assert_eq!(
        (status, body),
        (429, br#"{"error":{"code":"upstream_status"}}"#.to_vec())
    );
    let decisions: Vec<_> = capture
        .lines()
        .into_iter()
        .filter(|l| l["message"] == "upstream failure")
        .map(|l| json!([l["code"], l["action"], l["attempt"]]))
        .collect();
    let expected: Vec<_> = (1..=10)
        .map(|n| json!(["429", if n == 10 { "fail" } else { "retry_same" }, n]))
        .collect();
    assert_eq!(decisions, expected);
    assert!(fixture.incoming.try_recv().is_err());
}

#[tokio::test]
async fn gateway_429_explicit_unlimited_throttle_override_retries_past_ten() {
    let mut fixture = Fixture::start().await;
    let harness = Harness::start(&fixture, |c| {
        c.passthrough.routes[0].retry_policy.insert(
            ErrorClass::Throttle,
            RetryRule {
                action: RetryAction::RetrySame,
                max_attempts: None,
                backoff: Default::default(),
            },
        );
    })
    .await;
    let caller = harness.connect("/v1/responses", b"{}", "").await;
    for attempt in 1..=12 {
        fixture
            .next()
            .await
            .reply
            .send(Reply::rate(1))
            .ok()
            .unwrap();
        harness
            .health_where(|h| h["routes"][0]["retried_events"]["429"] == attempt)
            .await;
        advance_clock(Duration::from_secs(1)).await;
    }
    fixture.next().await.reply.send(Reply::json()).ok().unwrap();
    let (status, _, body) = decoded(&read(caller).await);
    assert_eq!((status, body), (200, Reply::json().body));
}

#[tokio::test]
async fn gateway_429_message_rules_validate_bounds() {
    let dir = tempfile::tempdir().unwrap();
    let mut settings = config(dir.path());
    quota_config(&mut settings);
    assert!(settings.validate_routes().is_ok());
    let route = serde_json::to_value(&settings.passthrough.routes[0]).unwrap();
    let mut boundary = route.clone();
    boundary["error_messages"] = json!(vec![
        json!({"contains":"é".repeat(128),"code":"x".repeat(128)});
        32
    ]);
    settings.passthrough.routes[0] = serde_json::from_value(boundary).unwrap();
    assert!(settings.validate_routes().is_ok());
    for entries in [
        json!([{"contains":"","code":"quota"}]),
        json!(vec![json!({"contains":"quota","code":"quota"}); 33]),
        json!([{"contains":"x".repeat(257),"code":"quota"}]),
        json!([{"contains":"quota","code":"x".repeat(129)}]),
        json!([{"contains":"quota","code":"bad\ncode"}]),
        json!([{"contains":"quota","code":""}]),
    ] {
        let mut invalid = route.clone();
        invalid["error_messages"] = entries;
        settings.passthrough.routes[0] = serde_json::from_value(invalid).unwrap();
        assert!(matches!(
            settings.validate_routes(),
            Err(GatewayError::InvalidRequest)
        ));
    }
}

#[tokio::test]
async fn gateway_429_adaptive_concurrency_halves_held_accounts_and_recovers_to_ceiling() {
    let (capture, _subscriber) = LogCapture::install("info");
    let mut fixture = Fixture::start().await;
    fixture.idle_timeout = Some(Duration::from_secs(30));
    let harness = Harness::start(&fixture, |config| {
        let route = &mut config.passthrough.routes[0];
        route.max_in_flight = 4;
        route.retry_policy.insert(
            ErrorClass::Throttle,
            RetryRule {
                action: RetryAction::Fail,
                max_attempts: None,
                backoff: Default::default(),
            },
        );
        let mut shared = route.clone();
        shared.name = "shared".into();
        shared.path = "/v1/shared".into();
        config.passthrough.routes.push(shared);
    })
    .await;
    let mut held = std::collections::VecDeque::new();
    for _ in 0..4 {
        let caller = harness.connect("/v1/responses", b"{}", "").await;
        held.push_back((caller, fixture.next().await));
    }
    // All four permits are held. Each failure applies to the account immediately.
    for _ in 0..3 {
        let (caller, upstream) = held.pop_front().unwrap();
        upstream.reply.send(Reply::rate(0)).ok().unwrap();
        assert_eq!(decoded(&read(caller).await).0, 429);
    }
    // A sibling route on this account must wait while one original holder remains.
    let blocked = harness
        .connect(
            "/v1/shared",
            b"{}",
            "x-symbiotic-request-id: synthetic-adaptive\r\n",
        )
        .await;
    harness
        .health_where(|h| {
            h["routes"][1]["waiting"]
                .as_array()
                .unwrap()
                .iter()
                .any(|w| w["request_id"] == "synthetic-adaptive" && w["reason"] == "slot")
        })
        .await;
    assert!(fixture.incoming.try_recv().is_err());
    let (caller, upstream) = held.pop_front().unwrap();
    upstream.reply.send(Reply::json()).ok().unwrap();
    assert_eq!(decoded(&read(caller).await).0, 200);
    fixture.next().await.reply.send(Reply::json()).ok().unwrap();
    assert_eq!(decoded(&read(blocked).await).0, 200);
    // The original holder and sibling completion count as the first two successes.
    for _ in 2..10 {
        let call = harness.call().await;
        fixture.next().await.reply.send(Reply::json()).ok().unwrap();
        assert_eq!(decoded(&call.await.unwrap()).0, 200);
    }
    for limit in 2..=4 {
        for _ in 0..limit {
            let caller = harness.connect("/v1/responses", b"{}", "").await;
            held.push_back((caller, fixture.next().await));
        }
        let blocked = harness
            .connect(
                "/v1/shared",
                b"{}",
                "x-symbiotic-request-id: synthetic-adaptive\r\n",
            )
            .await;
        harness
            .health_where(|h| {
                h["routes"][1]["waiting"]
                    .as_array()
                    .unwrap()
                    .iter()
                    .any(|w| w["request_id"] == "synthetic-adaptive" && w["reason"] == "slot")
            })
            .await;
        assert!(fixture.incoming.try_recv().is_err());
        // Returning a permit admits a waiter without waiting for all holders to finish.
        let (caller, upstream) = held.pop_front().unwrap();
        upstream.reply.send(Reply::json()).ok().unwrap();
        assert_eq!(decoded(&read(caller).await).0, 200);
        fixture.next().await.reply.send(Reply::json()).ok().unwrap();
        assert_eq!(decoded(&read(blocked).await).0, 200);
        while let Some((caller, upstream)) = held.pop_front() {
            upstream.reply.send(Reply::json()).ok().unwrap();
            assert_eq!(decoded(&read(caller).await).0, 200);
        }
        for _ in (limit + 1)..10 {
            let call = harness.call().await;
            fixture.next().await.reply.send(Reply::json()).ok().unwrap();
            assert_eq!(decoded(&call.await.unwrap()).0, 200);
        }
    }
    let changes: Vec<_> = capture
        .lines()
        .into_iter()
        .filter(|line| line["message"] == "account concurrency changed")
        .map(|line| json!([line["route"], line["account"], line["effective_limit"]]))
        .collect();
    assert_eq!(
        changes,
        [2, 1, 2, 3, 4].map(|n| json!(["responses", "account", n]))
    );
}

#[tokio::test]
async fn gateway_429_recovery_requires_ten_successes_after_latest_throttle() {
    let (capture, _subscriber) = LogCapture::install("info");
    let mut fixture = Fixture::start().await;
    let harness = Harness::start(&fixture, |config| {
        config.passthrough.routes[0].max_in_flight = 4;
        config.passthrough.routes[0].retry_policy.insert(
            ErrorClass::Throttle,
            RetryRule {
                action: RetryAction::Fail,
                max_attempts: None,
                backoff: Default::default(),
            },
        );
    })
    .await;
    for successes_before_next_throttle in [9, 10] {
        let call = harness.call().await;
        fixture
            .next()
            .await
            .reply
            .send(Reply::rate(0))
            .ok()
            .unwrap();
        assert_eq!(decoded(&call.await.unwrap()).0, 429);
        for successes in 1..=successes_before_next_throttle {
            let call = harness.call().await;
            fixture.next().await.reply.send(Reply::json()).ok().unwrap();
            assert_eq!(decoded(&call.await.unwrap()).0, 200);
            let changes: Vec<_> = capture
                .lines()
                .into_iter()
                .filter(|line| line["message"] == "account concurrency changed")
                .map(|line| line["effective_limit"].clone())
                .collect();
            let expected = if successes_before_next_throttle == 9 {
                vec![json!(2)]
            } else if successes < 10 {
                vec![json!(2), json!(1)]
            } else {
                vec![json!(2), json!(1), json!(2)]
            };
            assert_eq!(changes, expected);
        }
    }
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

#[tokio::test]
async fn gateway_429_adaptive_waiters_reach_the_provider_in_arrival_order() {
    let mut fixture = Fixture::start().await;
    let harness = Harness::start(&fixture, |_| {}).await;
    let call = |name: &'static str| {
        let harness = &harness;
        async move {
            harness
                .connect(
                    "/v1/responses",
                    format!("{{\"n\":\"{name}\"}}").as_bytes(),
                    &format!("x-symbiotic-request-id: synthetic-{name}\r\n"),
                )
                .await
        }
    };
    // Two requests hold the two permits of `max_in_flight` 2.
    let a = call("a").await;
    let a_sent = fixture.next().await;
    let b = call("b").await;
    let b_sent = fixture.next().await;
    // A throttle halves the limit to 1 while both permits are held.
    a_sent.reply.send(Reply::rate(1)).ok().unwrap();
    harness
        .health_where(|h| h["routes"][0]["retried_events"]["429"] == 1)
        .await;
    let mut queued = Vec::new();
    for name in ["c", "d", "e"] {
        queued.push((name, call(name).await));
        waiting_ids(&harness, &[&format!("synthetic-{name}")]).await;
    }
    // B's returned permit pays off the decrease, so nothing is freed yet.
    b_sent.reply.send(Reply::json()).ok().unwrap();
    assert_eq!(decoded(&read(b).await).0, 200);
    advance_clock(Duration::from_secs(1)).await;
    let retry = fixture.next().await;
    assert_eq!(retry.body, br#"{"n":"a"}"#);
    retry.reply.send(Reply::json()).ok().unwrap();
    assert_eq!(decoded(&read(a).await).0, 200);
    for (name, caller) in queued {
        let sent = fixture.next().await;
        assert_eq!(sent.body, format!("{{\"n\":\"{name}\"}}").as_bytes());
        // One permit remains, so the next waiter has not been sent yet.
        assert!(fixture.incoming.try_recv().is_err());
        sent.reply.send(Reply::json()).ok().unwrap();
        assert_eq!(decoded(&read(caller).await).0, 200);
    }
}

async fn queued_session_waits_while_new_session_retries(paced: bool) {
    let mut fixture = Fixture::start().await;
    let harness = Harness::start(&fixture, |config| {
        let route = &mut config.passthrough.routes[0];
        route.max_in_flight = 1;
        route.new_session = Some(NewSessionConfig {
            session_headers: vec!["session-id".into()],
        });
        if paced {
            route.requests_per_minute = Some(1);
        }
    })
    .await;
    let a = harness
        .connect(
            "/v1/responses",
            b"{}",
            "session-id: a\r\nx-symbiotic-request-id: synthetic-a\r\n",
        )
        .await;
    let a_sent = fixture.next().await;
    // B queues for the account while A, a session not yet admitted, is in flight.
    let b = harness
        .connect(
            "/v1/responses",
            b"{}",
            "session-id: b\r\nx-symbiotic-request-id: synthetic-b\r\n",
        )
        .await;
    waiting_ids(&harness, &["synthetic-b"]).await;
    // A server failure retries on the same route after its cooldown.
    a_sent.reply.send(Reply::status(503)).ok().unwrap();
    harness
        .health_where(|h| h["routes"][0]["retried_events"]["503"] == 1)
        .await;
    advance_clock(Duration::from_secs(2)).await;
    if paced {
        // The one-per-minute allowance is spent, so A's resend waits for pacing while
        // B stays queued; neither reaches the provider until the allowance refills.
        harness
            .health_where(|h| {
                h["routes"][0]["waiting"]
                    .as_array()
                    .unwrap()
                    .iter()
                    .any(|w| w["request_id"] == "synthetic-a" && w["reason"] == "slot")
            })
            .await;
        waiting_ids(&harness, &["synthetic-b"]).await;
        assert!(fixture.incoming.try_recv().is_err());
        advance_clock(Duration::from_secs(61)).await;
    }
    let retry = fixture.next().await;
    assert!(retry.head.contains("session-id: a\r\n"));
    retry.reply.send(Reply::json()).ok().unwrap();
    assert_eq!(decoded(&read(a).await).0, 200);
    if paced {
        advance_clock(Duration::from_secs(61)).await;
    }
    let next = fixture.next().await;
    assert!(next.head.contains("session-id: b\r\n"));
    next.reply.send(Reply::json()).ok().unwrap();
    assert_eq!(decoded(&read(b).await).0, 200);
}

#[tokio::test]
async fn gateway_429_new_session_retry_keeps_its_permits_while_others_queue() {
    queued_session_waits_while_new_session_retries(false).await;
}

#[tokio::test]
async fn gateway_429_new_session_paced_retry_keeps_its_permits_while_others_queue() {
    queued_session_waits_while_new_session_retries(true).await;
}

#[tokio::test]
async fn gateway_429_new_session_hold_keeps_established_sessions_moving() {
    let mut fixture = Fixture::start().await;
    let harness = Harness::start(&fixture, |config| {
        config.passthrough.routes[0].new_session = Some(NewSessionConfig {
            session_headers: vec!["session-id".into()],
        });
    })
    .await;
    // Admit one session, so later requests in it are established.
    let known = harness
        .connect("/v1/responses", b"{}", "session-id: known\r\n")
        .await;
    fixture.next().await.reply.send(Reply::json()).ok().unwrap();
    assert_eq!(decoded(&read(known).await).2, Reply::json().body);
    // A new session's throttle halves the limit of 2 to 1 and starts a new-session hold.
    let first = harness
        .connect(
            "/v1/responses",
            b"{}",
            "session-id: first\r\nx-symbiotic-request-id: synthetic-first\r\n",
        )
        .await;
    fixture
        .next()
        .await
        .reply
        .send(Reply::rate(1))
        .ok()
        .unwrap();
    harness
        .health_where(|h| {
            h["routes"][0]["waiting"]
                .as_array()
                .unwrap()
                .iter()
                .any(|w| w["request_id"] == "synthetic-first" && w["reason"] == "new_session")
        })
        .await;
    // The held request owns no adaptive permit, so the established session still sends.
    let established = harness
        .connect("/v1/responses", b"{}", "session-id: known\r\n")
        .await;
    let sent = fixture.next().await;
    assert!(sent.head.contains("session-id: known\r\n"));
    sent.reply.send(Reply::json()).ok().unwrap();
    assert_eq!(decoded(&read(established).await).2, Reply::json().body);
    advance_clock(Duration::from_secs(1)).await;
    let retry = fixture.next().await;
    assert!(retry.head.contains("session-id: first\r\n"));
    retry.reply.send(Reply::json()).ok().unwrap();
    assert_eq!(decoded(&read(first).await).2, Reply::json().body);
}

async fn forwarder_answer(provider: &mut Fixture, caller: UnixStream) {
    provider
        .next()
        .await
        .reply
        .send(Reply::json())
        .ok()
        .unwrap();
    let (status, _, body) = decoded(&read(caller).await);
    assert_eq!((status, body), (200, Reply::json().body));
}
fn forwarder_config(config: &mut GatewayConfig) {
    config.io_timeout_seconds = 10;
    let dir = config.state_dir.parent().unwrap().join("forwarder");
    fs::create_dir_all(&dir).unwrap();
    fs::set_permissions(&dir, fs::Permissions::from_mode(0o2750)).unwrap();
    let mut value = serde_json::to_value(&*config).unwrap();
    value["passthrough"]["forwarder"] =
        json!({"socket_path":dir.join("pass.sock"),"peer_uid":current_uid(),"tenant":"forwarded"});
    let mut route = value["passthrough"]["routes"][0].clone();
    route["name"] = json!("forwarded");
    route["tenant"] = json!("forwarded");
    route["path"] = json!("/forwarded");
    value["passthrough"]["routes"]
        .as_array_mut()
        .unwrap()
        .push(route);
    *config = serde_json::from_value(value).unwrap();
}
async fn forwarder_connect(
    harness: &Harness,
    line: &[u8],
    path: Option<&str>,
    extra: &str,
) -> UnixStream {
    let path_socket = harness._dir.path().join("forwarder/pass.sock");
    let mut caller = UnixStream::connect(path_socket).await.unwrap();
    let mut bytes = line.to_vec();
    if let Some(path) = path {
        bytes.extend_from_slice(
            format!("POST {path} HTTP/1.1\r\nHost: local\r\nContent-Length: 2\r\n{extra}\r\n{{}}")
                .as_bytes(),
        );
    }
    caller.write_all(&bytes).await.unwrap();
    caller
}
async fn closed_without_answer(mut caller: UnixStream) {
    let mut bytes = Vec::new();
    let result = tokio::time::timeout(Duration::from_secs(3), caller.read_to_end(&mut bytes))
        .await
        .unwrap();
    assert!(result.is_ok() || result.unwrap_err().kind() == std::io::ErrorKind::ConnectionReset);
    assert_eq!(bytes, b"");
}

#[tokio::test]
async fn forwarder_socket_serves_the_configured_peer_and_drops_any_other_before_a_read() {
    use std::os::unix::fs::MetadataExt;
    for allowed in [true, false] {
        let mut provider = Fixture::start().await;
        let harness = Harness::start(&provider, |c| {
            forwarder_config(c);
            let mut value = serde_json::to_value(&*c).unwrap();
            let uid = current_uid().wrapping_add(u32::from(!allowed));
            value["passthrough"]["forwarder"]["peer_uid"] = json!(uid);
            *c = serde_json::from_value(value).unwrap();
        })
        .await;
        let dir = harness._dir.path().join("forwarder");
        let socket = fs::metadata(dir.join("pass.sock")).unwrap();
        assert_eq!(
            (socket.permissions().mode() & 0o777, socket.gid()),
            (0o660, fs::metadata(dir).unwrap().gid())
        );
        if allowed {
            // Maximum identity length, sent together with HTTP, proves no read-ahead.
            let caller = forwarder_connect(
                &harness,
                format!("run {}\n", "r".repeat(64)).as_bytes(),
                Some("/forwarded"),
                "",
            )
            .await;
            forwarder_answer(&mut provider, caller).await;
        } else {
            closed_without_answer(forwarder_connect(&harness, b"", None, "").await).await;
            assert!(request_records(&harness).await.is_empty());
        }
    }
}

#[tokio::test]
async fn owner_socket_still_refuses_a_foreign_peer_when_a_forwarder_is_configured() {
    let dir = tempfile::tempdir().unwrap();
    let mut settings = config(dir.path());
    forwarder_config(&mut settings);
    let process = open(settings).unwrap();
    let listener = bind(&process).unwrap();
    let path = process.config().passthrough.socket_path.clone();
    assert_eq!(
        fs::metadata(&path).unwrap().permissions().mode() & 0o777,
        0o600
    );
    let task = tokio::spawn(serve_until(
        process,
        listener,
        std::future::pending(),
        current_uid().wrapping_add(1),
    ));
    closed_without_answer(UnixStream::connect(path).await.unwrap()).await;
    task.abort();
    let _ = task.await;
}

async fn rejected_forwarder_line(line: &[u8]) {
    let mut provider = Fixture::start().await;
    let harness = Harness::start(&provider, |c| {
        forwarder_config(c);
        c.passthrough.max_connections = 1;
        c.io_timeout_seconds = if line.is_empty() { 1 } else { 10 };
    })
    .await;
    closed_without_answer(forwarder_connect(&harness, line, None, "").await).await;
    assert!(request_records(&harness).await.is_empty());
    // The owner listener must share the released slot, too.
    let caller = harness.connect("/v1/responses", b"{}", "").await;
    forwarder_answer(&mut provider, caller).await;
    let caller = forwarder_connect(&harness, b"run r\n", Some("/forwarded"), "").await;
    forwarder_answer(&mut provider, caller).await;
}
#[tokio::test]
async fn forwarder_connection_that_sends_nothing_is_closed_without_answer_slot_or_record() {
    rejected_forwarder_line(b"").await;
}
#[tokio::test]
async fn forwarder_connection_with_an_overlong_first_line_is_closed_without_answer_slot_or_record()
{
    rejected_forwarder_line(format!("run {}", "a".repeat(66)).as_bytes()).await;
    // One character over the limit, with its newline inside the 70 bytes.
    rejected_forwarder_line(format!("run {}\n", "a".repeat(65)).as_bytes()).await;
}
#[tokio::test]
async fn forwarder_connection_with_a_malformed_first_line_is_closed_without_answer_slot_or_record()
{
    for line in [
        b"other r\n".as_slice(),
        b"run \n",
        b"run a/b\n",
        b"run r\r\n",
    ] {
        rejected_forwarder_line(line).await;
    }
}

#[tokio::test]
async fn forwarder_record_job_id_is_the_run_identity_despite_a_caller_request_id() {
    let (capture, _guard) = LogCapture::install("info");
    let mut provider = Fixture::start().await;
    let harness = Harness::start(&provider, forwarder_config).await;
    for header in [
        "caller-1".to_owned(),
        "".into(),
        KEY.into(),
        "x".repeat(100),
    ] {
        let caller = forwarder_connect(
            &harness,
            b"run a-b.c-1\n",
            Some("/forwarded"),
            &format!("x-symbiotic-request-id: {header}\r\n"),
        )
        .await;
        let upstream = provider.next().await;
        assert!(!upstream.head.contains("x-symbiotic-request-id"));
        upstream.reply.send(Reply::json()).ok().unwrap();
        assert_eq!(decoded(&read(caller).await).2, Reply::json().body);
    }
    let records = request_records(&harness).await;
    assert_eq!(records.len(), 4);
    for record in &records {
        assert_eq!(record["job_id"], "a-b.c-1");
        let suffix = record["request_id"]
            .as_str()
            .unwrap()
            .strip_prefix("a-b.c-1-")
            .unwrap();
        assert_eq!(suffix.len(), 32);
        assert!(suffix.bytes().all(|b| b.is_ascii_hexdigit()));
        assert!(
            capture
                .lines()
                .iter()
                .any(|line| line["spans"][0]["request_id"] == record["request_id"])
        );
    }
}
#[tokio::test]
async fn forwarder_record_of_a_retried_attempt_keeps_the_run_identity_as_job_id() {
    let mut provider = Fixture::start().await;
    let harness = Harness::start(&provider, forwarder_config).await;
    let caller = forwarder_connect(
        &harness,
        b"run a-b.c-1\n",
        Some("/forwarded"),
        "x-symbiotic-request-id: caller-1\r\n",
    )
    .await;
    let first = provider.next().await;
    first.reply.send(Reply::rate(0)).ok().unwrap();
    forwarder_answer(&mut provider, caller).await;
    let records = request_records(&harness).await;
    assert_eq!(records.len(), 2);
    assert_eq!(
        records[1]["request_id"],
        format!("{}.2", records[0]["request_id"].as_str().unwrap())
    );
    assert_eq!(
        records
            .iter()
            .map(|r| r["job_id"].clone())
            .collect::<Vec<_>>(),
        vec![json!("a-b.c-1"); 2]
    );
}
#[tokio::test]
async fn forwarder_record_names_a_route_of_the_forwarder_tenant() {
    let mut provider = Fixture::start().await;
    let mut harness = Harness::start(&provider, |c| {
        forwarder_config(c);
        c.passthrough.routes[1].path = "/v1/responses".into();
    })
    .await;
    for forwarded in [true, false] {
        let caller = if forwarded {
            forwarder_connect(&harness, b"run r\n", Some("/v1/responses"), "").await
        } else {
            harness.connect("/v1/responses", b"{}", "").await
        };
        forwarder_answer(&mut provider, caller).await;
    }
    let records = request_records(&harness).await;
    assert_eq!(
        records
            .iter()
            .map(|r| json!([r["route"], r["account"]]))
            .collect::<Vec<_>>(),
        vec![
            json!(["forwarded", "forwarded/account"]),
            json!(["responses", "tenant/account"])
        ]
    );
    assert!(records.iter().all(|r| r.get("tenant").is_none()));
    harness.stop.take().unwrap().send(()).unwrap();
    (&mut harness.task).await.unwrap().unwrap();
    for path in [
        harness.path().to_owned(),
        harness._dir.path().join("forwarder/pass.sock"),
    ] {
        assert!(UnixStream::connect(path).await.is_err());
    }
}
#[tokio::test]
async fn each_socket_answers_404_for_a_route_of_the_other_set() {
    let mut provider = Fixture::start().await;
    let harness = Harness::start(&provider, forwarder_config).await;
    for caller in [
        harness.connect("/forwarded", b"{}", "").await,
        forwarder_connect(&harness, b"run r\n", Some("/v1/responses"), "").await,
    ] {
        let (status, _, body) = decoded(&read(caller).await);
        assert_eq!(
            (status, body),
            (404, br#"{"error":{"code":"route_not_found"}}"#.to_vec())
        );
    }
    assert!(provider.incoming.try_recv().is_err());
    assert!(request_records(&harness).await.is_empty());
}
#[tokio::test]
async fn forwarder_directory_open_to_others_or_group_writable_stops_the_start() {
    for mode in [0o755, 0o770, 0o700, 0o1750] {
        let dir = tempfile::tempdir().unwrap();
        let mut settings = config(dir.path());
        forwarder_config(&mut settings);
        fs::set_permissions(
            dir.path().join("forwarder"),
            fs::Permissions::from_mode(mode),
        )
        .unwrap();
        let process = open(settings).unwrap();
        let listener = bind(&process).unwrap();
        assert_eq!(
            serve_until(process, listener, std::future::pending(), current_uid()).await,
            Err(GatewayError::StateUnavailable)
        );
    }
}
#[test]
fn forwarder_block_with_a_missing_field_a_shared_directory_or_no_route_is_a_configuration_error() {
    let dir = tempfile::tempdir().unwrap();
    let mut settings = config(dir.path());
    forwarder_config(&mut settings);
    assert_eq!(settings.validate_routes(), Ok(()));
    let mut crossing = settings.clone();
    crossing.passthrough.routes[0].fallback_routes = vec!["forwarded".into()];
    assert_eq!(
        crossing.validate_routes(),
        Err(GatewayError::InvalidRequest)
    );
    let valid = serde_json::to_value(&settings).unwrap();
    for field in ["socket_path", "peer_uid", "tenant"] {
        let mut value = valid.clone();
        value["passthrough"]["forwarder"]
            .as_object_mut()
            .unwrap()
            .remove(field);
        assert!(serde_json::from_value::<GatewayConfig>(value).is_err());
    }
    for replacement in [
        json!({"tenant":" "}),
        json!({"tenant":"missing"}),
        json!({"socket_path":"relative.sock"}),
        json!({"socket_path":dir.path().join("other.sock")}),
    ] {
        let mut value = valid.clone();
        value["passthrough"]["forwarder"]
            .as_object_mut()
            .unwrap()
            .extend(replacement.as_object().unwrap().clone());
        assert_eq!(
            serde_json::from_value::<GatewayConfig>(value)
                .unwrap()
                .validate_routes(),
            Err(GatewayError::InvalidRequest)
        );
    }
    for pointer in [
        "/core_socket_path",
        "/state_dir",
        "/passthrough/health_path",
        "/passthrough/routes/0/secret/path",
    ] {
        let mut value = valid.clone();
        *value.pointer_mut(pointer).unwrap() =
            valid["passthrough"]["forwarder"]["socket_path"].clone();
        assert_eq!(
            serde_json::from_value::<GatewayConfig>(value)
                .unwrap()
                .validate_routes(),
            Err(GatewayError::InvalidRequest)
        );
    }
    let mut value = valid;
    value["passthrough"]["forwarder"]["unknown"] = json!(true);
    assert!(serde_json::from_value::<GatewayConfig>(value).is_err());
}
#[tokio::test]
async fn configuration_without_a_forwarder_block_serializes_and_behaves_as_before() {
    let mut provider = Fixture::start().await;
    let harness = Harness::start(&provider, |_| {}).await;
    let value = serde_json::to_value(harness.process.config()).unwrap();
    assert!(value["passthrough"].get("forwarder").is_none());
    assert_eq!(
        serde_json::to_value(serde_json::from_value::<GatewayConfig>(value.clone()).unwrap())
            .unwrap(),
        value
    );
    let caller = harness
        .connect("/v1/responses", b"{}", "x-symbiotic-request-id: job-1\r\n")
        .await;
    forwarder_answer(&mut provider, caller).await;
    let records = request_records(&harness).await;
    assert_eq!(
        (&records[0]["request_id"], &records[0]["job_id"]),
        (&json!("job-1"), &json!("job"))
    );
}
