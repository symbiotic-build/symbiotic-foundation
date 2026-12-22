use super::*;
use crate::{
    GatewayConfig,
    login::{identity_digest, inspect_store_identity, redact_email},
    passthrough,
};
use serde_json::{Value, json};
use std::{
    fs,
    os::unix::fs::PermissionsExt,
    path::{Path, PathBuf},
    sync::{
        Arc, Mutex as StdMutex,
        atomic::{AtomicUsize, Ordering},
    },
};

pub(super) type OAuthFn = Arc<dyn Fn(&str, &str, &Value) -> (u16, Value) + Send + Sync>;

pub(super) struct MockServer {
    pub base: String,
    pub calls: Arc<StdMutex<Vec<(String, String, Value)>>>,
    task: tokio::task::JoinHandle<()>,
}
impl Drop for MockServer {
    fn drop(&mut self) {
        self.task.abort();
    }
}
impl MockServer {
    pub(super) async fn start(handler: OAuthFn) -> Self {
        let l = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let base = format!("http://{}", l.local_addr().unwrap());
        let calls = Arc::new(StdMutex::new(Vec::new()));
        let rec = calls.clone();
        let task = tokio::spawn(async move {
            while let Ok((s, _)) = l.accept().await {
                let (h, r) = (handler.clone(), rec.clone());
                tokio::spawn(async move {
                    let svc = service_fn(move |req: Request<Incoming>| {
                        let (h, r) = (h.clone(), r.clone());
                        async move {
                            let (m, p) = (req.method().to_string(), req.uri().path().to_owned());
                            let body = req.into_body().collect().await.unwrap().to_bytes();
                            let val = serde_json::from_slice(&body)
                                .unwrap_or_else(|_| json!(String::from_utf8_lossy(&body)));
                            r.lock().unwrap().push((m.clone(), p.clone(), val.clone()));
                            let (st, pay) = h(&m, &p, &val);
                            Ok::<_, hyper::Error>(json_response(
                                StatusCode::from_u16(st).unwrap(),
                                &pay,
                            ))
                        }
                    });
                    let _ = hyper::server::conn::http1::Builder::new()
                        .keep_alive(false)
                        .serve_connection(TokioIo::new(s), svc)
                        .await;
                });
            }
        });
        Self { base, calls, task }
    }
}

pub(super) struct AdminHarness {
    pub dir: tempfile::TempDir,
    pass_sock: PathBuf,
    admin_sock: PathBuf,
    health_path: PathBuf,
    stop: watch::Sender<bool>,
    task: tokio::task::JoinHandle<Result<(), GatewayError>>,
}
impl Drop for AdminHarness {
    fn drop(&mut self) {
        let _ = self.stop.send(true);
        self.task.abort();
    }
}
impl AdminHarness {
    pub(super) async fn start(
        family: Option<LoginFamily>,
        base: Option<String>,
        custom: impl FnOnce(&Path, &mut GatewayConfig),
    ) -> Self {
        crate::protect_process().unwrap();
        let dir = tempfile::tempdir().unwrap();
        fs::set_permissions(dir.path(), fs::Permissions::from_mode(0o700)).unwrap();
        fs::create_dir_all(dir.path().join("admin")).unwrap();
        fs::set_permissions(dir.path().join("admin"), fs::Permissions::from_mode(0o750)).unwrap();
        let (acct, secret) = match family {
            Some(f) => {
                let name = match f {
                    LoginFamily::AnthropicClaude => "claude",
                    LoginFamily::ChatgptCodex => "codex",
                    LoginFamily::KimiCode => "kimi",
                    LoginFamily::XaiGrok => "grok",
                };
                (
                    name,
                    json!({"backend":"login_file","family":f,"path":dir.path().join("login.json")}),
                )
            }
            None => {
                let k = dir.path().join("static.key");
                fs::write(&k, "synthetic-static-key").unwrap();
                fs::set_permissions(&k, fs::Permissions::from_mode(0o600)).unwrap();
                ("static-acct", json!({"backend":"owner_only_file","path":k}))
            }
        };
        let mut cfg: GatewayConfig = serde_json::from_value(json!({
            "state_dir": dir.path().join("state"), "core_socket_path": dir.path().join("core.sock"),
            "max_secret_bytes": 65536, "max_header_bytes": 65536, "io_timeout_seconds": 5,
            "passthrough": {
                "socket_path": dir.path().join("pass.sock"), "health_path": dir.path().join("health.json"), "max_connections": 16,
                "routes": [{"name":"model-route","tenant":"tenant","account":acct,"account_sharing_key":null,"method":"post","path":"/v1/messages","destination":"https://provider.invalid/v1/messages","secret":secret,"stream":"openai_responses","forward_headers":["content-type"],"return_headers":[],"max_request_bytes":65536,"max_response_bytes":65536,"max_in_flight":2,"requests_per_minute":null,"idle_timeout_seconds":2}]
            },
            "admin": {"socket_path": dir.path().join("admin/admin.sock"), "allowed_gids": []}
        })).unwrap();
        custom(dir.path(), &mut cfg);
        let (pass_sock, admin_sock, health_path) = (
            cfg.passthrough.socket_path.clone(),
            cfg.admin.as_ref().unwrap().socket_path.clone(),
            cfg.passthrough.health_path.clone().unwrap(),
        );
        let mut proc = Gateway::open(cfg).unwrap();
        if let Some(b) = base {
            proc.set_test_wire_base(b);
        }
        let (pl, al) = (
            passthrough::bind(&proc).unwrap(),
            bind(&proc).unwrap().unwrap(),
        );
        let (stop, rx) = watch::channel(false);
        let wait = |mut r: watch::Receiver<bool>| async move {
            while !*r.borrow() {
                if r.changed().await.is_err() {
                    return Err(GatewayError::StateUnavailable);
                }
            }
            Ok(())
        };
        let (p1, r1, p2, r2) = (proc.clone(), rx.clone(), proc, rx);
        let task = tokio::spawn(async move {
            let (a, b) = tokio::join!(
                passthrough::serve_until(p1, pl, wait(r1), passthrough::current_uid()),
                serve_until(p2, al, wait(r2))
            );
            a?;
            b?;
            Ok(())
        });
        Self {
            dir,
            pass_sock,
            admin_sock,
            health_path,
            stop,
            task,
        }
    }
    async fn unix_http(
        sock: &Path,
        method: Method,
        path: &str,
        body: Option<Value>,
    ) -> (u16, Value) {
        let s = UnixStream::connect(sock).await.unwrap();
        let (mut tx, conn) =
            hyper::client::conn::http1::handshake::<_, Full<Bytes>>(TokioIo::new(s))
                .await
                .unwrap();
        let drv = tokio::spawn(async move {
            let _ = conn.await;
        });
        let pay = body.map_or_else(
            || Full::new(Bytes::new()),
            |v| Full::new(Bytes::from(serde_json::to_vec(&v).unwrap())),
        );
        let req = Request::builder()
            .method(method)
            .uri(path)
            .header(header::HOST, "localhost")
            .header(header::CONTENT_TYPE, "application/json")
            .body(pay)
            .unwrap();
        let resp = tx.send_request(req).await.unwrap();
        let st = resp.status().as_u16();
        let bytes = resp.into_body().collect().await.unwrap().to_bytes();
        drv.abort();
        (
            st,
            serde_json::from_slice(&bytes).unwrap_or_else(|_| json!({})),
        )
    }
    pub(super) async fn req(
        &self,
        method: Method,
        path: &str,
        body: Option<Value>,
    ) -> (u16, Value) {
        Self::unix_http(&self.admin_sock, method, path, body).await
    }
    pub(super) async fn health_where(&self, mut pred: impl FnMut(&Value) -> bool) -> Value {
        tokio::time::timeout(Duration::from_secs(3), async {
            loop {
                if let Ok(b) = fs::read(&self.health_path)
                    && let Ok(v) = serde_json::from_slice(&b)
                    && pred(&v)
                {
                    return v;
                }
                tokio::task::yield_now().await;
            }
        })
        .await
        .expect("health timed out")
    }
    pub(super) async fn poll_done(&self, acct: &str, lid: &str) -> Value {
        tokio::time::timeout(Duration::from_secs(3), async {
            loop {
                let (_, v) = self
                    .req(
                        Method::GET,
                        &format!("/v1/accounts/{acct}/logins/{lid}"),
                        None,
                    )
                    .await;
                if v["state"] != "waiting_for_user" {
                    return v;
                }
                tokio::task::yield_now().await;
            }
        })
        .await
        .expect("login poll timed out")
    }
    pub(super) async fn post_pass(&self) -> u16 {
        Self::unix_http(
            &self.pass_sock,
            Method::POST,
            "/v1/messages",
            Some(json!({"model": "claude"})),
        )
        .await
        .0
    }
    pub(super) fn param(url: &str, key: &str) -> String {
        Url::parse(url)
            .unwrap()
            .query_pairs()
            .find(|(k, _)| k == key)
            .unwrap()
            .1
            .into_owned()
    }
    pub(super) async fn start_login(&self, acct: &str, bootstrap: bool) -> (u16, Value) {
        self.req(
            Method::POST,
            &format!("/v1/accounts/{acct}/logins"),
            Some(json!({"bootstrap": bootstrap})),
        )
        .await
    }
    pub(super) async fn complete(&self, acct: &str, lid: &str, code: &str) -> (u16, Value) {
        self.req(
            Method::POST,
            &format!("/v1/accounts/{acct}/logins/{lid}/complete"),
            Some(json!({"code": code})),
        )
        .await
    }
    pub(super) fn assert_no_secrets(&self, dumped: &str, verifier: &str) {
        for s in [
            "synthetic-claude-access",
            "synthetic-claude-refresh",
            "claude-acct-1234567890",
            "operator@example.test",
            verifier,
        ] {
            assert!(!dumped.contains(s), "leaked secret fragment");
        }
    }
}

async fn start_claude_oauth_mock() -> MockServer {
    MockServer::start(Arc::new(|m, p, b| match (m, p) {
        ("POST", "/v1/oauth/token") => {
            assert_eq!((&b["grant_type"], &b["code"], &b["redirect_uri"]), (&json!("authorization_code"), &json!("auth-code-claude"), &json!(CLAUDE_REDIRECT_URI)));
            (200, json!({"access_token": "synthetic-claude-access", "refresh_token": "synthetic-claude-refresh", "expires_in": 3600, "subscriptionType": "max", "account": {"uuid": "claude-acct-1234567890", "email_address": "operator@example.test"}}))
        }
        ("POST", "/v1/messages") => (200, json!({"id": "msg_1"})),
        _ => (404, json!({})),
    }))
    .await
}

#[tokio::test]
async fn claude_missing_login_bootstrap_pkce_and_live_health_recovery() {
    let oauth = start_claude_oauth_mock().await;
    let h = AdminHarness::start(
        Some(LoginFamily::AnthropicClaude),
        Some(oauth.base.clone()),
        |_, _| {},
    )
    .await;
    let init_h = h
        .health_where(|v| v["routes"][0]["login"] == "login_required")
        .await;
    assert_eq!(
        (
            &init_h["routes"][0]["account"],
            &init_h["routes"][0]["expires_unix"],
            h.post_pass().await
        ),
        (&json!("claude"), &json!(null), 503)
    );
    assert_eq!(
        h.req(Method::POST, "/v1/accounts/claude/logins", Some(json!({})))
            .await
            .0,
        409
    );

    let (st, s1) = h.start_login("claude", true).await;
    let u1 = s1["authorize_url"].as_str().unwrap();
    assert_eq!(
        (
            st,
            &s1["flow"],
            AdminHarness::param(u1, "code_challenge_method").as_str()
        ),
        (201, &json!("pkce_code"), "S256")
    );
    assert_eq!(
        h.complete(
            "claude",
            s1["login_id"].as_str().unwrap(),
            "auth-code-claude#wrong"
        )
        .await
        .0,
        400
    );

    let (_, s2) = h.start_login("claude", true).await;
    let u2 = s2["authorize_url"].as_str().unwrap();
    let (state2, chal2) = (
        AdminHarness::param(u2, "state"),
        AdminHarness::param(u2, "code_challenge"),
    );
    let (st, done) = h
        .complete(
            "claude",
            s2["login_id"].as_str().unwrap(),
            &format!("auth-code-claude#{state2}"),
        )
        .await;
    assert_eq!(st, 200);
    assert_eq!(
        (
            &done["state"],
            &done["identity"]["identity_digest"],
            &done["identity"]["email_redacted"],
            &done["identity"]["plan_tier"]
        ),
        (
            &json!("imported"),
            &json!(identity_digest("claude-acct-1234567890")),
            &json!(redact_email("operator@example.test")),
            &json!("max")
        )
    );
    assert!(done["imported_unix"].is_i64());

    let verifier = oauth.calls.lock().unwrap()[0].2["code_verifier"]
        .as_str()
        .unwrap()
        .to_owned();
    assert_eq!(
        base64::engine::general_purpose::URL_SAFE_NO_PAD
            .encode(Sha256::digest(verifier.as_bytes())),
        chal2
    );
    let live_h = h.health_where(|v| v["routes"][0]["login"] == "ok").await;
    let (_, acct) = h.req(Method::GET, "/v1/accounts/claude", None).await;
    h.assert_no_secrets(&format!("{done}{acct}{live_h}"), &verifier);
    assert_eq!(
        (&acct["logged_in"], h.post_pass().await),
        (&json!(true), 200)
    );
    assert_eq!(
        inspect_store_identity(
            &h.dir.path().join("login.json"),
            LoginFamily::AnthropicClaude,
            65536
        )
        .unwrap()["identity_digest"],
        done["identity"]["identity_digest"]
    );
}

#[tokio::test]
async fn codex_device_code_flow_polls_and_installs_via_mock() {
    let polls = Arc::new(AtomicUsize::new(0));
    let p_clone = polls.clone();
    let oauth = MockServer::start(Arc::new(move |m, p, b| match (m, p) {
        ("POST", "/api/accounts/deviceauth/usercode") => (200, json!({"device_auth_id": "dev-auth-secret", "user_code": "WXYZ-9876", "interval": "0", "expires_in": 300})),
        ("POST", "/api/accounts/deviceauth/token") => if p_clone.fetch_add(1, Ordering::SeqCst) == 0 { (403, json!({"error": "authorization_pending"})) } else {
            assert_eq!(b["device_auth_id"], "dev-auth-secret");
            (200, json!({"authorization_code": "codex-auth-code", "code_verifier": "codex-verifier"}))
        },
        ("POST", "/oauth/token") => {
            let pay = base64::engine::general_purpose::URL_SAFE_NO_PAD.encode(serde_json::to_vec(&json!({"iss": "https://auth.openai.com", "client_id": "app_EMoamEEZ73f0CkXaXp7hrann", "exp": now_unix().unwrap() as u64 + 300_000, "email": "codex@example.test", "https://api.openai.com/auth": {"chatgpt_account_id": "org-acct-abcdef1234", "chatgpt_plan_type": "pro"}})).unwrap());
            let token = format!("{}.{pay}.sig", base64::engine::general_purpose::URL_SAFE_NO_PAD.encode(b"{\"alg\":\"none\"}"));
            (200, json!({"access_token": token, "refresh_token": "codex-refresh-secret", "id_token": token, "expires_in": 300_000}))
        }
        _ => (404, json!({})),
    })).await;

    let h = AdminHarness::start(
        Some(LoginFamily::ChatgptCodex),
        Some(oauth.base.clone()),
        |_, _| {},
    )
    .await;
    let (st, started) = h.start_login("codex", true).await;
    assert_eq!(
        (st, &started["flow"], &started["user_code"]),
        (201, &json!("device_code"), &json!("WXYZ-9876"))
    );
    assert!(!started.to_string().contains("dev-auth-secret"));
    let view = h
        .poll_done("codex", started["login_id"].as_str().unwrap())
        .await;
    assert_eq!(
        (
            &view["state"],
            &view["identity"]["identity_digest"],
            &view["identity"]["plan_tier"]
        ),
        (
            &json!("imported"),
            &json!(identity_digest("org-acct-abcdef1234")),
            &json!("pro")
        )
    );
    h.health_where(|v| v["routes"][0]["login"] == "ok").await;
}
