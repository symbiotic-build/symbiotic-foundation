use super::*;

fn anthropic_config(config: &mut GatewayConfig) {
    let route = &mut config.passthrough.routes[0];
    route.name = "anthropic".into();
    route.path = "/v1/messages".into();
    route.stream = StreamDialect::AnthropicMessages;
    route.forward_headers = vec!["*".into()];
}

fn write_claude_login(dir: &std::path::Path) -> PathBuf {
    let login_path = dir.join("claude-login.json");
    let now_secs = Utc::now().timestamp() as u64;
    write_private(
        &login_path,
        serde_json::to_string(&json!({
            "version": 1,
            "family": "anthropic_claude",
            "issuer": "https://console.anthropic.com",
            "client_id": "9d1c250a-e61b-44d9-88ed-5944d1962f5e",
            "access_token": "synthetic-claude-token",
            "refresh_token": "synthetic-claude-refresh",
            "expires_at": now_secs + 3600
        }))
        .unwrap()
        .as_bytes(),
    );
    login_path
}

async fn spawn_sse_stream_fixture() -> (Fixture, mpsc::Sender<Vec<u8>>) {
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let base = format!("http://{}", listener.local_addr().unwrap());
    let (progress_tx, mut progress_rx) = mpsc::channel::<Vec<u8>>(8);
    let task = tokio::spawn(async move {
        let (mut socket, _) = listener.accept().await.unwrap();
        let mut head = Vec::new();
        while !head.ends_with(b"\r\n\r\n") {
            head.push(socket.read_u8().await.unwrap());
        }
        let head_str = String::from_utf8_lossy(&head).to_ascii_lowercase();
        assert!(head_str.contains("authorization: bearer synthetic-claude-token\r\n"));
        let length = head_str
            .lines()
            .find_map(|l| l.strip_prefix("content-length: "))
            .unwrap()
            .parse()
            .unwrap();
        let mut req_body = vec![0; length];
        socket.read_exact(&mut req_body).await.unwrap();
        socket
            .write_all(
                b"HTTP/1.1 200 OK\r\nContent-Type: text/event-stream\r\nTransfer-Encoding: chunked\r\nConnection: close\r\n\r\n",
            )
            .await
            .unwrap();
        while let Some(chunk) = progress_rx.recv().await {
            if chunk.is_empty() {
                break;
            }
            socket
                .write_all(format!("{:x}\r\n", chunk.len()).as_bytes())
                .await
                .unwrap();
            socket.write_all(&chunk).await.unwrap();
            socket.write_all(b"\r\n").await.unwrap();
            socket.flush().await.unwrap();
        }
    });
    (
        Fixture {
            idle_timeout: None,
            base,
            incoming: mpsc::channel(1).1,
            body_hold: Arc::new(Mutex::new(None)),
            task,
        },
        progress_tx,
    )
}

#[tokio::test(flavor = "current_thread")]
async fn anthropic_passthrough_forwards_unmodified_request_and_sse_with_normalized_usage_and_rate_headers()
 {
    let (capture, _subscriber) = LogCapture::install("off,symbiotic_gateway::passthrough=info");
    let mut fixture = Fixture::start().await;
    let harness = Harness::start(&fixture, anthropic_config).await;

    let raw_request_body =
        br#"{"model":"claude-opus-5-6","max_tokens":16,"stream":true,"metadata":{"z":1,"a":2.00}}"#;
    let caller = harness
        .connect(
            "/v1/messages",
            raw_request_body,
            concat!(
                "Content-Type: application/json\r\n",
                "Anthropic-Version: 2023-06-01\r\n",
                "Anthropic-Beta: oauth-2025-04-20\r\n",
                "User-Agent: claude-cli/2.0\r\n",
                "Authorization: Bearer attacker\r\n",
                "X-Api-Key: caller-secret\r\n",
                "X-Symbiotic-Request-Id: claude-job-1\r\n",
            ),
        )
        .await;

    let upstream = fixture.next().await;
    assert_eq!(upstream.body, raw_request_body);
    let head = upstream.head.to_ascii_lowercase();
    assert!(head.contains(&format!("authorization: bearer {KEY}\r\n")));
    assert!(!head.contains("attacker"));
    assert!(!head.contains("caller-secret"));
    assert!(!head.contains("x-api-key:"));
    assert!(!head.contains("x-symbiotic-request-id:"));
    assert!(head.contains("anthropic-version: 2023-06-01\r\n"));
    assert!(head.contains("anthropic-beta: oauth-2025-04-20\r\n"));
    assert!(head.contains("user-agent: claude-cli/2.0\r\n"));

    let raw_sse = concat!(
        ": ping\r\n\r\n",
        "event: message_start\r\n",
        "data: {\"type\":\"message_start\",\"message\":{\"id\":\"msg_1\",\"model\":\"claude-opus-5-6\",\"usage\":{\"input_tokens\":25,\"cache_creation_input_tokens\":10,\"cache_read_input_tokens\":80,\"output_tokens\":1,\"service_tier\":\"standard\"}}}\r\n\r\n",
        "event: content_block_delta\r\n",
        "data: {\"type\":\"content_block_delta\",\"index\":0,\"delta\":{\"type\":\"text_delta\",\"text\":\"hello\"},\"unknown\":1.2300}\r\n\r\n",
        "event: message_delta\r\n",
        "data: {\"type\":\"message_delta\",\"delta\":{\"stop_reason\":\"end_turn\"},\"usage\":{\"output_tokens\":42}}\r\n\r\n",
        "event: message_stop\r\n",
        "data: {\"type\":\"message_stop\"}\r\n\r\n",
    );
    upstream
        .reply
        .send(Reply {
            status: 200,
            headers: vec![
                ("content-type".into(), "text/event-stream".into()),
                (
                    "anthropic-ratelimit-unified-5h-utilization".into(),
                    "0.12".into(),
                ),
                (
                    "anthropic-ratelimit-unified-7d-utilization".into(),
                    "0.34".into(),
                ),
                ("anthropic-organization-id".into(), "org-synthetic".into()),
                ("x-ignored-provider".into(), "drop".into()),
            ],
            body: raw_sse.as_bytes().to_vec(),
        })
        .ok()
        .unwrap();

    let (status, resp_head, resp_body) = decoded(&read(caller).await);
    assert_eq!((status, resp_body.as_slice()), (200, raw_sse.as_bytes()));
    assert!(resp_head.contains("anthropic-ratelimit-unified-5h-utilization: 0.12\r\n"));
    assert!(resp_head.contains("anthropic-ratelimit-unified-7d-utilization: 0.34\r\n"));
    assert!(resp_head.contains("anthropic-organization-id: org-synthetic\r\n"));
    assert!(!resp_head.contains("x-ignored-provider"));

    let expected_rate_headers = json!({
        "anthropic-ratelimit-unified-5h-utilization": "0.12",
        "anthropic-ratelimit-unified-7d-utilization": "0.34",
        "anthropic-organization-id": "org-synthetic"
    });
    let health = harness
        .health_where(|h| !h["routes"][0]["rate_limits_seen_at"].is_null())
        .await;
    assert_eq!(health["routes"][0]["rate_limits"], expected_rate_headers);

    let records = request_records(&harness).await;
    assert_eq!(records.len(), 1);
    let record = &records[0];
    assert_eq!(record["model"], json!("claude-opus-5-6"));
    assert_eq!(
        record["usage"]["normalized"],
        json!({"input_tokens": 115, "cached_input_tokens": 80, "cache_write_tokens": 10, "output_tokens": 42})
    );
    assert_eq!(
        record["usage"]["provider"],
        json!({"input_tokens": 25, "cache_creation_input_tokens": 10, "cache_read_input_tokens": 80, "output_tokens": 42, "service_tier": "standard"})
    );
    assert_eq!(record["meter"]["provider"], expected_rate_headers);
    let _ = capture.lines();
}

#[tokio::test(flavor = "current_thread")]
async fn anthropic_passthrough_non_streaming_json_normalizes_usage_and_injects_x_api_key() {
    let mut fixture = Fixture::start().await;
    let harness = Harness::start(&fixture, |c| {
        anthropic_config(c);
        c.passthrough.routes[0].auth_header = Some(AuthHeader::XApiKey);
    })
    .await;

    let req_body =
        br#"{"model":"claude-opus-5-6","max_tokens":8,"messages":[{"role":"user","content":"hi"}]}"#;
    let caller = harness
        .connect(
            "/v1/messages",
            req_body,
            "anthropic-version: 2023-06-01\r\n",
        )
        .await;
    let upstream = fixture.next().await;
    assert_eq!(upstream.body, req_body);
    let head = upstream.head.to_ascii_lowercase();
    assert!(head.contains(&format!("x-api-key: {KEY}\r\n")));
    assert!(!head.contains("authorization:"));

    let raw_json = br#"{"id":"msg_json","model":"claude-opus-5-6","type":"message","usage":{"input_tokens":10,"cache_read_input_tokens":4,"output_tokens":6},"unknown":1.2300}"#;
    upstream
        .reply
        .send(Reply {
            status: 200,
            headers: vec![("content-type".into(), "application/json".into())],
            body: raw_json.to_vec(),
        })
        .ok()
        .unwrap();

    let (status, _, resp_body) = decoded(&read(caller).await);
    assert_eq!((status, resp_body.as_slice()), (200, raw_json.as_slice()));
    let records = request_records(&harness).await;
    assert_eq!(records.len(), 1);
    let record = &records[0];
    assert_eq!(record["model"], json!("claude-opus-5-6"));
    assert_eq!(
        record["usage"]["normalized"],
        json!({"input_tokens": 14, "cached_input_tokens": 4, "output_tokens": 6})
    );
    assert!(
        record["usage"]["normalized"]
            .get("cache_write_tokens")
            .is_none()
    );
}

#[tokio::test(flavor = "current_thread")]
async fn anthropic_route_validation_model_allowlist_and_stream_no_retry_after_first_byte() {
    let dir = tempfile::tempdir().unwrap();
    let mut cfg = config(dir.path());
    anthropic_config(&mut cfg);
    cfg.passthrough.routes[0].auth_header = Some(AuthHeader::XApiKey);
    assert_eq!(cfg.validate_routes(), Ok(()));

    let login_path = write_claude_login(dir.path());
    cfg.passthrough.routes[0].secret = SecretSource::LoginFile {
        path: login_path.clone(),
        family: LoginFamily::AnthropicClaude,
    };
    assert_eq!(cfg.validate_routes(), Err(GatewayError::InvalidRequest));
    cfg.passthrough.routes[0].auth_header = None;
    assert_eq!(cfg.validate_routes(), Ok(()));

    let (login_fixture, progress_tx) = spawn_sse_stream_fixture().await;
    let hook: RetryHook = Arc::new(|_| {
        Some(RetryRule {
            action: RetryAction::RetrySame,
            max_attempts: Some(3),
            backoff: RetryBackoff {
                base_delay_ms: Some(1),
            },
        })
    });
    let harness = Harness::with_hook(
        &login_fixture,
        |c| {
            anthropic_config(c);
            c.passthrough.routes[0].secret = SecretSource::LoginFile {
                path: login_path,
                family: LoginFamily::AnthropicClaude,
            };
            c.passthrough.routes[0].allowed_models = Some(vec!["claude-opus-5-6".into()]);
        },
        Some(hook),
    )
    .await;

    let denied = harness
        .connect("/v1/messages", br#"{"model":"other"}"#, "")
        .await;
    assert_eq!(decoded(&read(denied).await).0, 403);

    let mut caller = harness
        .connect("/v1/messages", br#"{"model":"claude-opus-5-6"}"#, "")
        .await;
    let first = b"event: message_start\n\n";
    progress_tx.send(first.to_vec()).await.unwrap();
    let mut received = Vec::new();
    tokio::time::timeout(Duration::from_secs(2), async {
        while !received.ends_with(b"\n\n\r\n") {
            received.push(caller.read_u8().await.unwrap());
        }
    })
    .await
    .unwrap();
    drop(progress_tx);
    received.extend(read(caller).await);
    let (status, _, body) = decoded(&received);
    let mut expected = first.to_vec();
    expected.extend_from_slice(
        b"event: error\ndata: {\"type\":\"error\",\"code\":\"upstream_disconnect\"}\n\n",
    );
    assert_eq!((status, body), (200, expected));
    // Prove the retry_decision guard prevented retries after the first byte reached the caller:
    // both the allowed call and the local 403 model_not_allowed refusal record one entry each (2 total,
    // never 4 from 3 upstream attempts on the disconnected stream).
    let records = request_records(&harness).await;
    assert_eq!(records.len(), 2);
    assert_eq!(records[0]["status"], json!(403));
    assert_eq!(records[1]["status"], json!(200));
    assert!(!records[1]["request_id"].as_str().unwrap().ends_with(".2"));
}

#[tokio::test(flavor = "current_thread")]
async fn anthropic_passthrough_forwards_valid_query_string_and_rejects_malformed_queries() {
    let mut fixture = Fixture::start().await;
    let harness = Harness::start(&fixture, |c| {
        anthropic_config(c);
        c.passthrough.routes[0].destination = "https://provider.example/v1/messages".into();
    })
    .await;

    let req_body =
        br#"{"model":"claude-opus-5-6","max_tokens":8,"messages":[{"role":"user","content":"hi"}]}"#;
    let caller = harness
        .connect(
            "/v1/messages?beta=true",
            req_body,
            "anthropic-version: 2023-06-01\r\n",
        )
        .await;
    let upstream = fixture.next().await;
    assert_eq!(upstream.body, req_body);
    let head = upstream.head.to_ascii_lowercase();
    assert!(
        head.starts_with("post /v1/messages?beta=true http/1.1\r\n"),
        "expected ?beta=true forwarded upstream, got: {head}"
    );
    let raw_json =
        br#"{"id":"msg_q","model":"claude-opus-5-6","type":"message","usage":{"input_tokens":3,"output_tokens":2}}"#;
    upstream
        .reply
        .send(Reply {
            status: 200,
            headers: vec![("content-type".into(), "application/json".into())],
            body: raw_json.to_vec(),
        })
        .ok()
        .unwrap();
    let (status, _, resp_body) = decoded(&read(caller).await);
    assert_eq!((status, resp_body.as_slice()), (200, raw_json.as_slice()));

    let max_query = "a".repeat(256);
    let max_target = format!("/v1/messages?{max_query}");
    let caller_max = harness
        .connect(&max_target, req_body, "anthropic-version: 2023-06-01\r\n")
        .await;
    let upstream_max = fixture.next().await;
    assert!(
        upstream_max
            .head
            .to_ascii_lowercase()
            .starts_with(&format!("post {max_target} http/1.1\r\n")),
        "expected exact 256-byte query forwarded upstream, got: {}",
        upstream_max.head
    );
    upstream_max
        .reply
        .send(Reply {
            status: 200,
            headers: vec![("content-type".into(), "application/json".into())],
            body: raw_json.to_vec(),
        })
        .ok()
        .unwrap();
    let (status_max, _, _) = decoded(&read(caller_max).await);
    assert_eq!(status_max, 200);

    let long_query = format!("/v1/messages?{}", "a".repeat(257));
    for bad_target in [
        "/v1/messages?",
        "/v1/messages?beta=true#frag",
        "/v1/messages?beta=true\\x",
        "/v1/messages?beta=\x01",
        long_query.as_str(),
    ] {
        let caller = harness
            .connect(bad_target, req_body, "anthropic-version: 2023-06-01\r\n")
            .await;
        let (status, _, _) = decoded(&read(caller).await);
        assert_eq!(
            status, 404,
            "expected 404 for invalid target {bad_target:?}"
        );
    }
}

#[tokio::test(flavor = "current_thread")]
async fn idle_anthropic_claude_proactively_renews_and_publishes_ok_health() {
    let mut fixture = Fixture::start().await;
    let now_secs = Utc::now().timestamp() as u64;
    let expired_at = now_secs - 60;
    let harness = Harness::start(&fixture, |c| {
        anthropic_config(c);
        let path = c.state_dir.parent().unwrap().join("claude-login.json");
        write_private(
            &path,
            serde_json::to_string(&json!({
                "version": 1,
                "family": "anthropic_claude",
                "issuer": "https://console.anthropic.com",
                "client_id": "9d1c250a-e61b-44d9-88ed-5944d1962f5e",
                "access_token": "synthetic-expired-access",
                "refresh_token": "synthetic-claude-refresh",
                "expires_at": expired_at
            }))
            .unwrap()
            .as_bytes(),
        );
        c.passthrough.routes[0].secret = SecretSource::LoginFile {
            path,
            family: LoginFamily::AnthropicClaude,
        };
    })
    .await;
    // No caller request is sent; background renewal must refresh the expired Claude token
    // and publish `"login": "ok"` with a future `expires_at` in health.json.
    let exchange = fixture.next().await;
    assert!(
        exchange
            .head
            .starts_with("POST /v1/oauth/token HTTP/1.1\r\n"),
        "expected Claude OAuth refresh request, got: {}",
        exchange.head
    );
    exchange.reply.send(renewal()).ok().unwrap();
    let health = harness
        .health_where(|h| {
            h["routes"][0]["login"] == "ok"
                && h["routes"][0]["expires_at"]
                    .as_u64()
                    .is_some_and(|exp| exp > now_secs + 300)
        })
        .await;
    assert_eq!(health["routes"][0]["login"], "ok");
    assert!(fixture.incoming.try_recv().is_err());
}
