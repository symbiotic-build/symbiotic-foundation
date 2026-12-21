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
fn model_body_policy_configuration_fails_closed() {
    let dir = tempfile::tempdir().unwrap();
    let base = config(dir.path());
    let valid = |change: fn(&mut PassthroughRoute)| {
        let mut cfg = base.clone();
        change(&mut cfg.passthrough.routes[0]);
        assert_eq!(cfg.validate_routes(), Err(GatewayError::InvalidRequest));
    };
    valid(|r| {
        r.method = PassthroughMethod::Get;
        r.allowed_models = Some(vec!["allowed".into()]);
    });
    valid(|r| {
        r.method = PassthroughMethod::Get;
        r.force_json_fields = Some(serde_json::Map::from_iter([("input".into(), json!("x"))]));
    });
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
    valid(|r| r.force_json_fields = Some(serde_json::Map::new()));
    for value in [
        json!(null),
        json!(5),
        json!(""),
        json!(" wrong"),
        json!("wrong"),
    ] {
        let mut cfg = base.clone();
        cfg.passthrough.routes[0].allowed_models = Some(vec!["allowed".into()]);
        cfg.passthrough.routes[0].force_json_fields =
            Some(serde_json::Map::from_iter([("model".into(), value)]));
        assert_eq!(cfg.validate_routes(), Err(GatewayError::InvalidRequest));
    }
    let mut cfg = base.clone();
    cfg.passthrough.routes[0].allowed_models = Some(vec!["allowed".into()]);
    cfg.passthrough.routes[0].force_json_fields = Some(serde_json::Map::from_iter([(
        "model".into(),
        json!("allowed"),
    )]));
    assert_eq!(cfg.validate_routes(), Ok(()));
    let mut fallback = cfg.passthrough.routes[0].clone();
    fallback.name = "fallback".into();
    fallback.path = "/fallback".into();
    cfg.passthrough.routes.push(fallback);
    cfg.passthrough.routes[0].fallback_routes = vec!["fallback".into()];
    assert_eq!(cfg.validate_routes(), Ok(()));
    cfg.passthrough.routes[1].allowed_models = None;
    assert_eq!(cfg.validate_routes(), Err(GatewayError::InvalidRequest));
    cfg.passthrough.routes[1].allowed_models = Some(vec!["allowed".into()]);
    cfg.passthrough.routes[1].force_json_fields = None;
    assert_eq!(cfg.validate_routes(), Err(GatewayError::InvalidRequest));
}

#[test]
fn body_policy_checks_json_and_merges_without_sockets() {
    let dir = tempfile::tempdir().unwrap();
    let mut settings = config(dir.path());
    let mut route = settings.passthrough.routes.remove(0);
    route.allowed_models = Some(vec!["requested".into(), "effective".into()]);
    route.force_json_fields = Some(
        json!({"model":"effective","access_programs":{"cyber":"daybreak_blue"}})
            .as_object()
            .unwrap()
            .clone(),
    );
    for (body, status, code) in [
        (
            br#"{"model":"denied"}"#.as_slice(),
            403,
            "model_not_allowed",
        ),
        (br#"{}"#, 403, "model_not_allowed"),
        (br#"{"model":null}"#, 403, "model_not_allowed"),
        (b"[]", 400, "invalid_json"),
        (b"invalid", 400, "invalid_json"),
    ] {
        assert_eq!(
            apply_body_policy(&route, body.to_vec()).unwrap_err(),
            (status, code)
        );
    }
    let (body, model) = apply_body_policy(
        &route,
        br#"{"model":"requested","reasoning":3,"access_programs":{"cyber":"standard","other":"keep"}}"#.to_vec(),
    ).unwrap();
    let value: Value = serde_json::from_slice(&body).unwrap();
    assert_eq!(model, "effective");
    assert_eq!(value["reasoning"], 3);
    assert_eq!(
        value["access_programs"],
        json!({"cyber":"daybreak_blue","other":"keep"})
    );
    route.force_json_fields = None;
    let (body, model) = apply_body_policy(
        &route,
        br#"{"model":"denied","model":"requested"}"#.to_vec(),
    )
    .unwrap();
    assert_eq!(model, "requested");
    assert_eq!(body, br#"{"model":"requested"}"#);
    for (headers, status, code) in [
        (
            vec![("content-encoding".into(), b"gzip".to_vec())],
            415,
            "unsupported_content_encoding",
        ),
        (
            vec![("content-type".into(), b"text/plain".to_vec())],
            415,
            "unsupported_media_type",
        ),
    ] {
        assert_eq!(policy_media_type(&headers).unwrap_err(), (status, code));
    }
    assert!(
        policy_media_type(&[(
            "content-type".into(),
            b"application/problem+json; charset=utf-8".to_vec()
        )])
        .is_ok()
    );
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
        route.force_json_fields = Some(json!({"input":[]}).as_object().unwrap().clone());
        route.max_request_bytes = 40;
    })
    .await;
    let caller = harness.connect("/v1/responses", b"{}", "").await;
    let first = fixture.next().await;
    assert_eq!(first.body, br#"{"input":[]}"#);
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
async fn model_allowlist_forwards_checked_object() {
    let mut fixture = Fixture::start().await;
    let harness = Harness::start(&fixture, |cfg| {
        cfg.passthrough.routes[0].allowed_models = Some(vec!["allowed".into()]);
    })
    .await;
    let caller = harness.connect("/v1/responses", b"{ \"model\" : \"allowed\" }", "Content-Type: application/problem+json; charset=utf-8\r\nContent-Encoding: IDENTITY\r\n").await;
    let upstream = fixture.next().await;
    assert_eq!(upstream.body, br#"{"model":"allowed"}"#);
    upstream.reply.send(Reply::json()).ok().unwrap();
    assert_eq!(decoded(&read(caller).await).0, 200);
    let caller = harness
        .connect(
            "/v1/responses",
            br#"{"model":"denied","model":"allowed"}"#,
            "",
        )
        .await;
    let upstream = fixture.next().await;
    assert_eq!(upstream.body, br#"{"model":"allowed"}"#);
    upstream.reply.send(Reply::json()).ok().unwrap();
    assert_eq!(decoded(&read(caller).await).0, 200);
}

#[tokio::test]
async fn forced_json_deep_merges_and_preserves_sse() {
    let mut fixture = Fixture::start().await;
    let forced = json!({"access_programs":{"cyber":"daybreak_blue"},"model":"effective"})
        .as_object()
        .unwrap()
        .clone();
    let harness = Harness::start(&fixture, |cfg| {
        cfg.passthrough.routes[0].allowed_models =
            Some(vec!["requested".into(), "effective".into()]);
        cfg.passthrough.routes[0].force_json_fields = Some(forced);
    })
    .await;
    let (status, _, body) = decoded(
        &read(
            harness
                .connect("/v1/responses", br#"{"model":"denied"}"#, "")
                .await,
        )
        .await,
    );
    assert_eq!(status, 403);
    assert_eq!(body, br#"{"error":{"code":"model_not_allowed"}}"#);
    assert!(fixture.incoming.try_recv().is_err());
    for body in [
        br#"{"model":"requested","reasoning":3,"input":"hello","access_programs":{"cyber":"standard","other":"keep"}}"#.as_slice(),
        br#"{"model":"requested","access_programs":"bad"}"#,
        br#"{"model":"requested","access_programs":null}"#,
        br#"{"model":"requested","access_programs":[]}"#,
    ] {
        let caller = harness.connect("/v1/responses", body, "Content-Type: application/json\r\n").await;
        let upstream = fixture.next().await;
        let parsed: Value = serde_json::from_slice(&upstream.body).unwrap();
        assert_eq!(parsed["model"], "effective");
        assert_eq!(parsed["access_programs"]["cyber"], "daybreak_blue");
        if parsed.get("reasoning").is_some() {
            assert_eq!(parsed["reasoning"], 3);
            assert_eq!(parsed["input"], "hello");
            assert_eq!(parsed["access_programs"]["other"], "keep");
        }
        assert!(upstream.head.contains(&format!("content-length: {}\r\n", upstream.body.len())));
        let sse = b"data: {\"type\":\"response.completed\",\"response\":{}}\n\n";
        upstream.reply.send(Reply { status: 200, headers: vec![("content-type".into(), "text/event-stream".into())], body: sse.to_vec() }).ok().unwrap();
        let (status, head, response) = decoded(&read(caller).await);
        assert_eq!(status, 200);
        assert!(head.contains("content-type: text/event-stream"));
        assert_eq!(response, sse);
    }
    assert!(fixture.incoming.try_recv().is_err());
    let records = request_records(&harness).await;
    let sent: Vec<_> = records
        .iter()
        .filter(|record| record["status"] == 200)
        .collect();
    assert_eq!(sent.len(), 4);
    assert!(sent.iter().all(|record| record["model"] == "effective"));
}

#[tokio::test]
async fn default_route_keeps_body_bytes_and_sse_bytes() {
    let mut fixture = Fixture::start().await;
    let harness = Harness::start(&fixture, |_| {}).await;
    let body = b" { \"model\" : \"any\" }\n";
    let caller = harness.connect("/v1/responses", body, "").await;
    let upstream = fixture.next().await;
    assert_eq!(upstream.body, body);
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
async fn forced_json_growth_obeys_body_limit() {
    let dir = tempfile::tempdir().unwrap();
    let mut cfg = config(dir.path());
    cfg.passthrough.routes[0].max_request_bytes = 30;
    cfg.passthrough.routes[0].force_json_fields = Some(
        json!({"input":"longer forced content"})
            .as_object()
            .unwrap()
            .clone(),
    );
    let process = open(cfg).unwrap();
    let (status, _, body) = pair_call(&process, b"{}", "").await;
    assert_eq!(status, 413);
    assert_eq!(body, br#"{"error":{"code":"request_too_large"}}"#);
}

#[tokio::test]
async fn proxied_force_json_fields_updates_content_length() {
    use tokio::io::{AsyncReadExt as _, AsyncWriteExt as _};
    let dir = tempfile::tempdir().unwrap();
    let socket = dir.path().join("egress.sock");
    let listener = UnixListener::bind(&socket).unwrap();
    let mut cfg = config(dir.path());
    cfg.core_socket_path = None;
    cfg.passthrough.egress_proxy = Some(format!("unix://{}", socket.display()));
    cfg.passthrough.routes[0].force_json_fields =
        Some(json!({"model": "effective"}).as_object().unwrap().clone());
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
        let mut req = Vec::new();
        while !req.ends_with(b"\r\n\r\n") {
            req.push(tls.read_u8().await.unwrap());
        }
        let head = String::from_utf8(req).unwrap();
        let length: usize = head
            .lines()
            .find_map(|line| {
                line.to_ascii_lowercase()
                    .strip_prefix("content-length: ")
                    .map(str::to_owned)
            })
            .unwrap()
            .parse()
            .unwrap();
        let mut body = vec![0u8; length];
        tls.read_exact(&mut body).await.unwrap();
        assert_eq!(body, br#"{"model":"effective"}"#);
        tls.write_all(
            b"HTTP/1.1 200 OK\r\nContent-Type: application/json\r\nContent-Length: 15\r\n\r\n{\"result\":\"ok\"}",
        )
        .await
        .unwrap();
    });
    let (status, _, _) = pair_call(&process, b"{}", "").await;
    assert_eq!(status, 200);
    tokio::time::timeout(Duration::from_secs(3), server)
        .await
        .unwrap()
        .unwrap();
}
