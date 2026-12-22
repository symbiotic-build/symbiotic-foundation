use super::tests::{AdminHarness, MockServer};
use super::*;
use serde_json::json;
use std::{fs, os::unix::fs::PermissionsExt, sync::Arc};
use tokio::io::{AsyncReadExt, AsyncWriteExt};

#[tokio::test]
async fn account_mismatch_delete_cancel_policy_and_unix_proxy() {
    let oauth = MockServer::start(Arc::new(|m, p, _| match (m, p) {
        ("POST", "/v1/oauth/token") => (200, json!({"access_token": "attacker-access", "refresh_token": "attacker-refresh", "expires_in": 3600, "account": {"uuid": "attacker-account-id"}})),
        ("POST", "/v1/messages") => (200, json!({"ok": true})),
        ("POST", "/api/oauth/device_authorization") => (200, json!({"device_code": "kimi-dev", "user_code": "KIMI-111", "verification_uri": "https://auth.kimi.com/verify", "interval": 1, "expires_in": 300})),
        ("POST", "/api/oauth/token") => (400, json!({"error": "authorization_pending"})),
        ("GET", "/.well-known/openid-configuration") => (200, json!({"token_endpoint": "https://auth.x.ai/token"})),
        _ => (404, json!({})),
    })).await;

    let mismatch_h = AdminHarness::start(Some(LoginFamily::AnthropicClaude), Some(oauth.base.clone()), |dir, cfg| {
        let native = dir.join("seed.json");
        fs::write(&native, serde_json::to_vec(&json!({"claudeAiOauth": {"accessToken": "pinned-access", "refreshToken": "pinned-refresh", "expiresAt": now_unix().unwrap() as u64 + 7200}})).unwrap()).unwrap();
        fs::set_permissions(&native, fs::Permissions::from_mode(0o600)).unwrap();
        crate::login::import_native(LoginFamily::AnthropicClaude, &native, &dir.join("login.json"), false, 65536).unwrap();
        cfg.admin.as_mut().unwrap().expected_accounts.insert("claude".into(), "expected-account-id".into());
    }).await;
    let (_, s) = mismatch_h.start_login("claude", false).await;
    let st_val = AdminHarness::param(s["authorize_url"].as_str().unwrap(), "state");
    let (st, refu) = mismatch_h
        .complete(
            "claude",
            s["login_id"].as_str().unwrap(),
            &format!("code#{st_val}"),
        )
        .await;
    assert_eq!(
        (
            st,
            &refu["error"]["code"],
            &refu["session"]["state"],
            &refu["session"]["reason"]
        ),
        (
            409,
            &json!("account_mismatch"),
            &json!("refused"),
            &json!("account_mismatch")
        )
    );
    assert!(
        fs::read_to_string(mismatch_h.dir.path().join("login.json"))
            .unwrap()
            .contains("pinned-access")
            && mismatch_h.post_pass().await == 200
    );

    let kimi_h = AdminHarness::start(
        Some(LoginFamily::KimiCode),
        Some(oauth.base.clone()),
        |_, _| {},
    )
    .await;
    let (_, ks) = kimi_h.start_login("kimi", true).await;
    let path = format!(
        "/v1/accounts/kimi/logins/{}",
        ks["login_id"].as_str().unwrap()
    );
    assert_eq!(
        (
            kimi_h.req(Method::DELETE, &path, None).await.0,
            kimi_h.req(Method::DELETE, &path, None).await.0
        ),
        (200, 409)
    );
    let (_, es) = mismatch_h.start_login("claude", false).await;
    let lid_e = es["login_id"].as_str().unwrap();
    let st_e = AdminHarness::param(es["authorize_url"].as_str().unwrap(), "state");
    mismatch_h
        .admin_state
        .sessions
        .lock()
        .await
        .get_mut(&("claude".into(), lid_e.into()))
        .unwrap()
        .expires_unix = 1;
    let (st_ex, exp) = mismatch_h
        .complete("claude", lid_e, &format!("c#{st_e}"))
        .await;
    assert!(
        st_ex == 409
            && exp["session"]["state"] == "expired"
            && exp["error"]["code"] == "login_finished"
    );
}

#[tokio::test]
async fn peer_policy_static_grok_and_unix_proxy() {
    let oauth = MockServer::start(Arc::new(|_, p, _| match p {
        "/.well-known/openid-configuration" => {
            (200, json!({"token_endpoint": "https://auth.x.ai/token"}))
        }
        _ => (404, json!({})),
    }))
    .await;

    // SAFETY: libc::geteuid() has no preconditions and always succeeds.
    let uid = unsafe { libc::geteuid() };
    let (a, b) = tokio::net::UnixStream::pair().unwrap();
    let cred = a.peer_cred().unwrap();
    drop(b);
    assert!(
        peer_authorized(cred, uid, &[])
            && !peer_authorized(cred, uid + 1, &[cred.gid() + 1])
            && peer_authorized(cred, uid + 1, &[cred.gid()])
    );
    let static_h = AdminHarness::start(None, None, |_, _| {}).await;
    assert_eq!(
        (
            static_h
                .req(Method::GET, "/v1/accounts/unknown", None)
                .await
                .0,
            static_h.start_login("static-acct", true).await.0
        ),
        (404, 400)
    );
    let grok_h = AdminHarness::start(
        Some(LoginFamily::XaiGrok),
        Some(oauth.base.clone()),
        |_, _| {},
    )
    .await;
    assert_eq!(grok_h.start_login("grok", true).await.0, 400);

    let seen = Arc::new(tokio::sync::Notify::new());
    let tx = seen.clone();
    let px_h = AdminHarness::start(Some(LoginFamily::AnthropicClaude), None, move |dir, cfg| {
        let l = tokio::net::UnixListener::bind(dir.join("egress.sock")).unwrap();
        tokio::spawn(async move {
            if let Ok((mut u, _)) = l.accept().await {
                let mut h = Vec::new();
                while !h.ends_with(b"\r\n\r\n") {
                    let Ok(b) = u.read_u8().await else { return };
                    h.push(b);
                }
                assert!(
                    String::from_utf8_lossy(&h)
                        .starts_with("CONNECT console.anthropic.com:443 HTTP/1.1\r\n")
                );
                tx.notify_one();
                let _ = u
                    .write_all(b"HTTP/1.1 503 Unavailable\r\nContent-Length: 0\r\n\r\n")
                    .await;
            }
        });
        cfg.passthrough.egress_proxy =
            Some(format!("unix://{}", dir.join("egress.sock").display()));
    })
    .await;
    let (_, ps) = px_h.start_login("claude", true).await;
    let pst = AdminHarness::param(ps["authorize_url"].as_str().unwrap(), "state");
    assert_eq!(
        px_h.complete(
            "claude",
            ps["login_id"].as_str().unwrap(),
            &format!("code#{pst}")
        )
        .await
        .0,
        502
    );
    tokio::time::timeout(Duration::from_secs(2), seen.notified())
        .await
        .unwrap();
}
