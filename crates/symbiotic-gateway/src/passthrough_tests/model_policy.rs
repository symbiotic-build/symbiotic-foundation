use super::*;

async fn pair_call(process: &Gateway, body: &[u8], extra: &str) -> (u16, String, Vec<u8>) {
    let (mut caller, server) = UnixStream::pair().unwrap();
    let head = format!(
        "POST /v1/responses HTTP/1.1\r\nHost: local\r\nContent-Length: {}\r\n{extra}\r\n",
        body.len()
    );
    caller.write_all(head.as_bytes()).await.unwrap();
    caller.write_all(body).await.unwrap();
    let owner = process.clone();
    let handler = tokio::spawn(async move { connection(&owner, server, false).await });
    let result = decoded(&read(caller).await);
    handler.await.unwrap().unwrap();
    result
}

#[test]
fn model_body_policy_and_wildcard_header_validation_fails_closed() {
    let dir = tempfile::tempdir().unwrap();
    let base = config(dir.path());
    let mut get_cfg = base.clone();
    get_cfg.passthrough.routes[0].method = PassthroughMethod::Get;
    get_cfg.passthrough.routes[0].allowed_models = Some(vec!["allowed".into()]);
    assert_eq!(get_cfg.validate_routes(), Err(GatewayError::InvalidRequest));

    for models in [
        vec![],
        vec![""],
        vec![" allowed"],
        vec!["allowed "],
        vec!["a b"],
        vec!["a\tb"],
        vec!["allowed", "allowed"],
    ] {
        let mut cfg = base.clone();
        cfg.passthrough.routes[0].allowed_models =
            Some(models.into_iter().map(str::to_owned).collect());
        assert_eq!(cfg.validate_routes(), Err(GatewayError::InvalidRequest));
    }

    for bad_headers in [
        vec!["X-Codex-*"],
        vec!["*suffix"],
        vec!["x-*-mid"],
        vec!["x-forwarded-*"],
        vec!["x-symbiotic-*"],
        vec!["authorization"],
        vec!["*", "*"],
        vec!["x-codex-*", "x-codex-*"],
    ] {
        let mut cfg = base.clone();
        cfg.passthrough.routes[0].forward_headers =
            bad_headers.into_iter().map(str::to_owned).collect();
        assert_eq!(cfg.validate_routes(), Err(GatewayError::InvalidRequest));
    }

    for good_headers in [vec!["*"], vec!["content-type", "x-codex-*"]] {
        let mut cfg = base.clone();
        cfg.passthrough.routes[0].forward_headers =
            good_headers.into_iter().map(str::to_owned).collect();
        assert_eq!(cfg.validate_routes(), Ok(()));
    }

    let mut cfg = base.clone();
    cfg.passthrough.routes[0].allowed_models = Some(vec!["allowed".into()]);
    let mut fallback = cfg.passthrough.routes[0].clone();
    fallback.name = "fallback".into();
    fallback.path = "/fallback".into();
    cfg.passthrough.routes.push(fallback);
    cfg.passthrough.routes[0].fallback_routes = vec!["fallback".into()];
    assert_eq!(cfg.validate_routes(), Ok(()));
    cfg.passthrough.routes[1].allowed_models = None;
    assert_eq!(cfg.validate_routes(), Err(GatewayError::InvalidRequest));
}

#[test]
fn read_only_model_check_and_header_patterns_without_sockets() {
    let dir = tempfile::tempdir().unwrap();
    let mut settings = config(dir.path());
    let route = settings.passthrough.routes.remove(0);
    let mut route = route;
    route.allowed_models = Some(vec!["allowed".into()]);

    for (body, status, code) in [
        (
            br#"{"model":"denied"}"#.as_slice(),
            403,
            "model_not_allowed",
        ),
        (br#"{}"#, 403, "model_not_allowed"),
        (br#"{"model":null}"#, 403, "model_not_allowed"),
        (
            br#"{"model":"denied","model":"allowed"}"#,
            400,
            "invalid_json",
        ),
        (
            br#"{"model":"allowed","model":"allowed"}"#,
            400,
            "invalid_json",
        ),
        (b"[]", 400, "invalid_json"),
        (b"invalid", 400, "invalid_json"),
    ] {
        assert_eq!(
            check_allowed_model(&route, body).unwrap_err(),
            (status, code)
        );
    }
    assert_eq!(
        check_allowed_model(&route, br#"{"model":"allowed"}"#).unwrap(),
        "allowed"
    );
    assert_eq!(
        policy_media_type(&[("content-encoding".into(), b"gzip".to_vec())]).unwrap_err(),
        (415, "unsupported_content_encoding")
    );
    assert_eq!(
        policy_media_type(&[("content-type".into(), b"text/plain".to_vec())]).unwrap_err(),
        (415, "unsupported_media_type")
    );
    assert!(
        policy_media_type(&[(
            "content-type".into(),
            b"application/problem+json; charset=utf-8".to_vec()
        )])
        .is_ok()
    );
    assert!(forward_header_allowed(
        &["x-codex-*".into()],
        "x-codex-cyber-access-program"
    ));
    assert!(!forward_header_allowed(&["x-codex-*".into()], "user-agent"));
    assert!(forward_header_allowed(&["*".into()], "user-agent"));
}

#[tokio::test]
async fn model_allowlist_refuses_before_upstream_connection() {
    let dir = tempfile::tempdir().unwrap();
    let mut cfg = config(dir.path());
    cfg.passthrough.routes[0].allowed_models = Some(vec!["allowed".into()]);
    cfg.passthrough.routes[0].max_request_bytes = 100;
    let process = open(cfg).unwrap();
    for (input, extra, status, code) in [
        (
            br#"{"model":"denied"}"#.as_slice(),
            "",
            403,
            "model_not_allowed",
        ),
        (br#"{}"#, "", 403, "model_not_allowed"),
        (br#"{"model":5}"#, "", 403, "model_not_allowed"),
        (
            br#"{"model":"denied","model":"allowed"}"#,
            "",
            400,
            "invalid_json",
        ),
        (b"invalid", "", 400, "invalid_json"),
        (b"[]", "", 400, "invalid_json"),
        (
            br#"{"model":"allowed"}"#,
            "Content-Encoding: gzip\r\n",
            415,
            "unsupported_content_encoding",
        ),
        (
            br#"{"model":"allowed"}"#,
            "Content-Type: text/plain\r\n",
            415,
            "unsupported_media_type",
        ),
        (&[b' '; 101], "", 413, "request_too_large"),
    ] {
        let (actual, _, body) = pair_call(&process, input, extra).await;
        assert_eq!(actual, status);
        assert_eq!(
            body,
            format!("{{\"error\":{{\"code\":\"{code}\"}}}}").as_bytes()
        );
    }
}

#[tokio::test(flavor = "current_thread")]
async fn policy_refusals_keep_valid_ids_and_reject_retry_receipts_first() {
    let (capture, _subscriber) = LogCapture::install("off,symbiotic_gateway::passthrough=info");
    let fixture = Fixture::start().await;
    let harness = Harness::start(&fixture, |cfg| {
        cfg.passthrough.routes[0].allowed_models = Some(vec!["allowed".into()]);
    })
    .await;
    for (id, body, status) in [
        ("job-1", br#"{"model":"denied"}"#.as_slice(), 403),
        ("job-1.2", b"invalid".as_slice(), 400),
        ("", b"invalid".as_slice(), 400),
    ] {
        let caller = harness
            .connect(
                "/v1/responses",
                body,
                &format!("x-symbiotic-request-id: {id}\r\n"),
            )
            .await;
        let (actual, _, response) = decoded(&read(caller).await);
        assert_eq!(actual, status);
        if status == 400 {
            assert_eq!(response, br#"{"error":{"code":"request_id_invalid"}}"#);
        }
    }
    let ids: Vec<_> = capture
        .lines()
        .into_iter()
        .filter(|line| line["message"] == "request completed")
        .map(|line| line["spans"][0]["request_id"].as_str().unwrap().to_owned())
        .collect();
    assert_eq!(ids[0], "job-1");
    assert!(ids[1].starts_with("local-"));
    assert!(ids[2].starts_with("local-"));
    let records = request_records(&harness).await;
    assert_eq!(records.len(), 2);
    assert_eq!(records[0]["request_id"], "job-1");
    assert_eq!(records[0]["status"], 403);
    assert_eq!(records[1]["request_id"], ids[2]);
    assert_eq!(records[1]["status"], 400);
}

#[tokio::test]
async fn policy_fallback_obeys_smaller_route_limit_before_dial() {
    let mut fixture = Fixture::start().await;
    let harness = Harness::start(&fixture, |cfg| {
        let route = &mut cfg.passthrough.routes[0];
        route.allowed_models = Some(vec!["allowed".into()]);
        route.retry_policy.insert(
            ErrorClass::Server,
            RetryRule {
                action: RetryAction::Switch,
                max_attempts: Some(2),
                backoff: Default::default(),
            },
        );
        let mut fallback = route.clone();
        fallback.name = "fallback".into();
        fallback.path = "/fallback".into();
        fallback.max_request_bytes = 10;
        route.fallback_routes = vec!["fallback".into()];
        cfg.passthrough.routes.push(fallback);
    })
    .await;
    let caller = harness
        .connect("/v1/responses", br#"{"model":"allowed"}"#, "")
        .await;
    fixture
        .next()
        .await
        .reply
        .send(Reply::status(500))
        .ok()
        .unwrap();
    let (status, _, body) = decoded(&read(caller).await);
    assert_eq!(
        (status, body),
        (413, br#"{"error":{"code":"request_too_large"}}"#.to_vec())
    );
    assert!(fixture.incoming.try_recv().is_err());
}

#[tokio::test]
async fn policy_continuation_obeys_route_limit() {
    let mut fixture = Fixture::start().await;
    let harness = Harness::start(&fixture, |cfg| {
        let route = &mut cfg.passthrough.routes[0];
        route.allowed_models = Some(vec!["allowed".into()]);
        route.max_request_bytes = 40;
    })
    .await;
    let body = br#"{"model":"allowed","input":[]}"#;
    let caller = harness.connect("/v1/responses", body, "").await;
    let first = fixture.next().await;
    assert_eq!(first.body, body);
    let events = [
        json!({"type":"response.output_item.done","output_index":0,"item":{"id":"large","type":"reasoning","summary":[{"text":"content long enough to exceed the limit"}]}}),
        json!({"type":"response.failed","response":{"error":{"code":"slow_down"}}}),
    ];
    first
        .reply
        .send(Reply {
            status: 200,
            headers: vec![("content-type".into(), "text/event-stream".into())],
            body: events
                .into_iter()
                .flat_map(|event| format!("data: {event}\n\n").into_bytes())
                .collect(),
        })
        .ok()
        .unwrap();
    let (status, _, body) = decoded(&read(caller).await);
    assert_eq!(status, 200);
    assert!(
        String::from_utf8_lossy(&body)
            .contains("event: error\ndata: {\"type\":\"error\",\"code\":\"request_too_large\"}")
    );
    assert!(fixture.incoming.try_recv().is_err());
}

#[tokio::test]
async fn allowed_models_forwards_exact_caller_bytes_unmodified_and_preserves_sse() {
    let mut fixture = Fixture::start().await;
    let harness = Harness::start(&fixture, |cfg| {
        cfg.passthrough.routes[0].allowed_models = Some(vec!["allowed".into()]);
    })
    .await;
    let body =
        b" {  \"extra\" : 1 , \"access_programs\" : { \"cyber\" : \"daybreak_blue\" } , \"model\" : \"allowed\" }\n";
    let caller = harness
        .connect(
            "/v1/responses",
            body,
            "Content-Type: application/problem+json; charset=utf-8\r\nContent-Encoding: IDENTITY\r\n",
        )
        .await;
    let upstream = fixture.next().await;
    assert_eq!(upstream.body, body);
    assert!(
        upstream
            .head
            .contains(&format!("content-length: {}\r\n", body.len()))
    );
    let sse = b"data: {\"type\":\"response.completed\",\"response\":{}}\n\n";
    upstream
        .reply
        .send(Reply {
            status: 200,
            headers: vec![("content-type".into(), "text/event-stream".into())],
            body: sse.to_vec(),
        })
        .ok()
        .unwrap();
    let (status, head, response) = decoded(&read(caller).await);
    assert_eq!(status, 200);
    assert!(head.contains("content-type: text/event-stream"));
    assert_eq!(response, sse);
}

#[tokio::test]
async fn wildcard_forward_headers_pass_native_headers_unmodified_and_strip_forbidden() {
    let mut fixture = Fixture::start().await;
    for pattern in ["x-codex-*", "*"] {
        let harness = Harness::start(&fixture, |cfg| {
            cfg.passthrough.routes[0].forward_headers = vec!["content-type".into(), pattern.into()];
        })
        .await;
        let caller = harness
            .connect(
                "/v1/responses",
                b"{}",
                "Content-Type: application/json\r\nX-Codex-Cyber-Access-Program: daybreak_blue\r\nOpenAI-Beta: assistants=v2\r\nUser-Agent: codex_cli_rs/0.172.0\r\nAuthorization: Bearer attacker\r\nCookie: attacker\r\nX-Forwarded-For: 198.51.100.1\r\nX-Symbiotic-Request-Id: req-1\r\nX-Xai-Token-Auth: attacker\r\nConnection: x-hop\r\nX-Hop: attacker\r\nOriginator: spoofed\r\nChatGPT-Account-ID: spoofed\r\n",
            )
            .await;
        let upstream = fixture.next().await;
        assert!(
            upstream
                .head
                .contains("x-codex-cyber-access-program: daybreak_blue\r\n")
        );
        if pattern == "*" {
            assert!(upstream.head.contains("openai-beta: assistants=v2\r\n"));
            assert!(
                upstream
                    .head
                    .contains("user-agent: codex_cli_rs/0.172.0\r\n")
            );
        } else {
            assert!(!upstream.head.contains("openai-beta:"));
        }
        for forbidden in ["attacker", "x-forwarded-for", "x-symbiotic-", "spoofed"] {
            assert!(!upstream.head.contains(forbidden), "{forbidden}");
        }
        assert!(
            upstream
                .head
                .contains(&format!("authorization: Bearer {KEY}\r\n"))
        );
        upstream.reply.send(Reply::json()).ok().unwrap();
        assert_eq!(decoded(&read(caller).await).0, 200);
    }
}
