use super::*;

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
