use super::*;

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
