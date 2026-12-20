use super::*;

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
