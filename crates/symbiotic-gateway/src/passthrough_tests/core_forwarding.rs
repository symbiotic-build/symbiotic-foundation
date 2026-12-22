use super::*;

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
        json!({"version":1,"state":"running","updated_at":initial["updated_at"],"routes":[{"name":"responses","account":"account","login":"static","expires_at":null,"expires_unix":null,"cooldown_until":null,"retried_events":{},"waiting":[],"rate_limits":{},"rate_limits_seen_at":null,"new_session_hold_until":null,"balance":null}]})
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
