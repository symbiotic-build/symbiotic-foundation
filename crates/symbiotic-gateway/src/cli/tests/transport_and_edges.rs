use super::*;

/// Invalid/non-ASCII `x-symbiotic-machine` and `x-symbiotic-run` rejection and `local-worker` default `job_id` when absent.
#[tokio::test]
async fn gateway_cli_rejects_non_ascii_machine_header_and_defaults_when_absent() {
    use bytes::Bytes;
    use http_body_util::{BodyExt, StreamBody};
    use hyper::{HeaderMap, Request, StatusCode, body::Frame, header::HeaderValue};
    use hyper_util::rt::{TokioExecutor, TokioIo};
    use symbiotic_harness::{
        ndjson::NdjsonReader,
        protocol::{self, ClientFrame, InvokeRequest, MAX_NDJSON_FRAME_BYTES, Mode, ServerFrame},
    };
    use tokio::sync::mpsc;

    let dir = tempfile::tempdir().unwrap();
    let ws = dir.path().join("ws");
    fs::create_dir_all(&ws).unwrap();
    let invocations_log = dir.path().join("invocations.log");
    let fake_agy = dir.path().join("fake-agy.sh");
    fs::write(
        &fake_agy,
        format!(
            "#!/bin/sh\ncat >/dev/null\necho ran >> \"{}\"\nprintf '%s\\n' '{{\"event\":\"result\",\"result\":{{\"status\":\"SUCCESS\",\"response\":\"machine-ok\",\"duration_seconds\":0.1,\"num_turns\":1}}}}'\n",
            invocations_log.display()
        ),
    )
    .unwrap();
    make_program(&fake_agy);

    let cli_sock = dir.path().join("harness.sock");
    let mut acc = test_account("agy-1", DriverKind::AgyPrint);
    use_binary(&mut acc, fake_agy);
    let cfg = base_gateway_config(
        dir.path(),
        CliConfig {
            max_queue_wait_seconds: 0,
            socket_path: cli_sock.clone(),
            group_readable: false,
            max_connections: 8,
            runtime_root: dir.path().join("runtime"),
            egress_proxy: None,
            accounts: vec![acc],
        },
    );
    let outbox_path = cfg.state_dir.join("outbox.sqlite");
    let gateway = Gateway::open(cfg).unwrap();
    let listener = bind(&gateway).unwrap().unwrap();
    let (stop_tx, mut stop_rx) = tokio::sync::watch::channel(false);
    let srv_task = tokio::spawn(async move {
        serve_until(
            gateway,
            listener,
            async move {
                while !*stop_rx.borrow() {
                    if stop_rx.changed().await.is_err() {
                        break;
                    }
                }
                Ok(())
            },
            false,
        )
        .await
    });

    let open_h2 = |machine: Option<HeaderValue>, run: Option<HeaderValue>| {
        let sock = cli_sock.clone();
        async move {
            let stream = tokio::net::UnixStream::connect(&sock).await.unwrap();
            let (mut sender, conn) =
                hyper::client::conn::http2::handshake(TokioExecutor::new(), TokioIo::new(stream))
                    .await
                    .unwrap();
            let conn_task = tokio::spawn(async move {
                let _ = conn.await;
            });
            let (tx, mut rx) = mpsc::channel::<Bytes>(8);
            let body_stream = poll_fn(move |cx| match rx.poll_recv(cx) {
                std::task::Poll::Ready(Some(b)) => {
                    std::task::Poll::Ready(Some(Ok::<_, std::io::Error>(Frame::data(b))))
                }
                std::task::Poll::Ready(None) => std::task::Poll::Ready(None),
                std::task::Poll::Pending => std::task::Poll::Pending,
            });
            let mut headers = HeaderMap::new();
            headers.insert(hyper::header::HOST, HeaderValue::from_static("localhost"));
            headers.insert(
                hyper::header::CONTENT_TYPE,
                HeaderValue::from_static("application/x-ndjson"),
            );
            if let Some(val) = machine {
                headers.insert(protocol::MACHINE, val);
            }
            if let Some(val) = run {
                headers.insert(protocol::RUN, val);
            }
            let mut builder = Request::builder().method(Method::POST).uri(protocol::ROUTE);
            *builder.headers_mut().unwrap() = headers;
            let req = builder.body(StreamBody::new(body_stream)).unwrap();
            let resp = sender.send_request(req).await.unwrap();
            (tx, resp, conn_task)
        }
    };

    // 1. Non-ASCII x-symbiotic-machine must fail with 400 machine_identity_invalid and spawn zero CLIs.
    let (tx_bad, resp_bad, conn_bad) =
        open_h2(Some(HeaderValue::from_bytes(b"\xff").unwrap()), None).await;
    assert_eq!(
        resp_bad.status(),
        StatusCode::BAD_REQUEST,
        "non-ASCII x-symbiotic-machine must return 400 Bad Request"
    );
    let bad_bytes = resp_bad.into_body().collect().await.unwrap().to_bytes();
    let bad_json: serde_json::Value = serde_json::from_slice(&bad_bytes).unwrap();
    assert_eq!(bad_json["error"]["code"], "machine_identity_invalid");
    assert!(
        !invocations_log.exists(),
        "rejected non-ASCII machine header must never spawn CLI"
    );
    drop(tx_bad);
    conn_bad.abort();

    // 1b. Non-ASCII and invalid x-symbiotic-run must fail with 400 run_identity_invalid and spawn zero CLIs.
    for bad_run in [
        HeaderValue::from_bytes(b"\xff").unwrap(),
        HeaderValue::from_static("bad/run id"),
    ] {
        let (tx_bad_run, resp_bad_run, conn_bad_run) = open_h2(None, Some(bad_run)).await;
        assert_eq!(
            resp_bad_run.status(),
            StatusCode::BAD_REQUEST,
            "invalid or non-ASCII x-symbiotic-run must return 400 Bad Request"
        );
        let bad_run_bytes = resp_bad_run.into_body().collect().await.unwrap().to_bytes();
        let bad_run_json: serde_json::Value = serde_json::from_slice(&bad_run_bytes).unwrap();
        assert_eq!(bad_run_json["error"]["code"], "run_identity_invalid");
        assert!(
            !invocations_log.exists(),
            "rejected x-symbiotic-run header must never spawn CLI"
        );
        drop(tx_bad_run);
        conn_bad_run.abort();
    }

    // 2. Absent x-symbiotic-machine defaults to "local-worker" and executes normally.
    let (tx_ok, resp_ok, conn_ok) = open_h2(None, None).await;
    assert_eq!(resp_ok.status(), StatusCode::OK);
    let mut invoke_line = serde_json::to_vec(&ClientFrame::Invoke(InvokeRequest {
        family: "agy".into(),
        model: None,
        mode: Mode::Stateless,
        prompt: "hello".into(),
        system_prompt_append: None,
        json_schema: None,
        timeout_secs: Some(10),
        mcp_tools: vec![],
    }))
    .unwrap();
    invoke_line.push(b'\n');
    tx_ok.send(Bytes::from(invoke_line)).await.unwrap();

    let mut reader = NdjsonReader::new(resp_ok.into_body(), MAX_NDJSON_FRAME_BYTES);
    let completed = tokio::time::timeout(Duration::from_secs(5), async {
        loop {
            let line = reader
                .next_line()
                .await
                .unwrap()
                .expect("expected Completed frame");
            if let ServerFrame::Completed {
                status, response, ..
            } = serde_json::from_str::<ServerFrame>(&line).unwrap()
            {
                break (status, response);
            }
        }
    })
    .await
    .unwrap();
    assert_eq!(completed, ("success".to_string(), "machine-ok".to_string()));
    drop(tx_ok);
    conn_ok.abort();

    let _ = stop_tx.send(true);
    srv_task.await.unwrap().unwrap();

    let outbox_conn = rusqlite::Connection::open(&outbox_path).unwrap();
    let job_id: String = outbox_conn
        .query_row(
            "SELECT json_extract(record, '$.job_id') FROM outbox",
            [],
            |r| r.get(0),
        )
        .unwrap();
    assert_eq!(job_id, "local-worker");
}

/// Stalled initial native upload times out at `io_timeout_seconds` and releases listener capacity.
#[tokio::test]
async fn gateway_cli_stalled_initial_upload_times_out_and_releases_connection_permit() {
    use bytes::Bytes;
    use http_body_util::StreamBody;
    use hyper::{Request, StatusCode, body::Frame};
    use hyper_util::rt::{TokioExecutor, TokioIo};
    use symbiotic_harness::{
        ndjson::NdjsonReader,
        protocol::{self, MAX_NDJSON_FRAME_BYTES, ServerFrame},
    };
    use tokio::sync::mpsc;

    let dir = tempfile::tempdir().unwrap();
    let ws = dir.path().join("ws");
    fs::create_dir_all(&ws).unwrap();
    let invocations_log = dir.path().join("invocations.log");
    let sibling_ready = dir.path().join("sibling.ready");
    let sibling_release = dir.path().join("sibling.release");
    let fake_agy = dir.path().join("fake-agy.sh");
    fs::write(
        &fake_agy,
        format!(
            "#!/bin/sh\necho ran >> \"{}\"\ncase \"$(cat)\" in\n  *slow-sibling*)\n    : > \"{}\"\n    n=0\n    while [ ! -f \"{}\" ] && [ \"$n\" -lt 200 ]; do\n      sleep 0.05\n      n=$((n + 1))\n    done\n    pad=$(head -c 163840 /dev/zero | tr '\\0' 'S')\n    printf '%s\\n' \"{{\\\"event\\\":\\\"result\\\",\\\"result\\\":{{\\\"status\\\":\\\"SUCCESS\\\",\\\"response\\\":\\\"${{pad}}sibling-ok\\\",\\\"duration_seconds\\\":0.2,\\\"num_turns\\\":1}}}}\"\n    ;;\n  *)\n    printf '%s\\n' '{{\"event\":\"result\",\"result\":{{\"status\":\"SUCCESS\",\"response\":\"permit-ok\",\"duration_seconds\":0.1,\"num_turns\":1}}}}'\n    ;;\nesac\n",
            invocations_log.display(),
            sibling_ready.display(),
            sibling_release.display(),
        ),
    )
    .unwrap();
    make_program(&fake_agy);

    let cli_sock = dir.path().join("harness.sock");
    let mut acc = test_account("agy-1", DriverKind::AgyPrint);
    use_binary(&mut acc, fake_agy);
    let mut cfg = base_gateway_config(
        dir.path(),
        CliConfig {
            max_queue_wait_seconds: 0,
            socket_path: cli_sock.clone(),
            group_readable: false,
            max_connections: 1,
            runtime_root: dir.path().join("runtime"),
            egress_proxy: None,
            accounts: vec![acc],
        },
    );
    cfg.io_timeout_seconds = 1;
    let gateway = Gateway::open(cfg).unwrap();
    let listener = bind(&gateway).unwrap().unwrap();
    let (stop_tx, mut stop_rx) = tokio::sync::watch::channel(false);
    let srv_task = tokio::spawn(async move {
        serve_until(
            gateway,
            listener,
            async move {
                while !*stop_rx.borrow() {
                    if stop_rx.changed().await.is_err() {
                        break;
                    }
                }
                Ok(())
            },
            false,
        )
        .await
    });

    // 1. Open HTTP/2 stream, hold request body open without sending initial Invoke frame,
    // and keep the client handle alive. Server must emit io_timeout within io_timeout_seconds,
    // spawn zero CLIs, and release the max_connections=1 permit.
    let stream1 = tokio::net::UnixStream::connect(&cli_sock).await.unwrap();
    let (mut sender1, conn1) =
        hyper::client::conn::http2::handshake(TokioExecutor::new(), TokioIo::new(stream1))
            .await
            .unwrap();
    let _conn1_task = tokio::spawn(async move {
        let _ = conn1.await;
    });
    let (_tx1, mut rx1) = mpsc::channel::<Bytes>(4);
    let body_stream1 = poll_fn(move |cx| match rx1.poll_recv(cx) {
        std::task::Poll::Ready(Some(b)) => {
            std::task::Poll::Ready(Some(Ok::<_, std::io::Error>(Frame::data(b))))
        }
        std::task::Poll::Ready(None) => std::task::Poll::Ready(None),
        std::task::Poll::Pending => std::task::Poll::Pending,
    });
    let req1 = Request::builder()
        .method(Method::POST)
        .uri(protocol::ROUTE)
        .header(hyper::header::HOST, "localhost")
        .header("content-type", "application/x-ndjson")
        .body(StreamBody::new(body_stream1))
        .unwrap();
    let resp1 = sender1.send_request(req1).await.unwrap();
    assert_eq!(resp1.status(), StatusCode::OK);

    let mut reader1 = NdjsonReader::new(resp1.into_body(), MAX_NDJSON_FRAME_BYTES);
    let err_frame = tokio::time::timeout(Duration::from_secs(4), async {
        loop {
            let line = reader1
                .next_line()
                .await
                .expect("expected NDJSON frame before stream close")
                .expect("expected io_timeout frame before EOF");
            let frame: ServerFrame = serde_json::from_str(&line).unwrap();
            if matches!(frame, ServerFrame::Error { .. }) {
                break frame;
            }
        }
    })
    .await
    .expect("stalled initial native upload must time out within io_timeout_seconds");
    match err_frame {
        ServerFrame::Error { code, .. } => assert_eq!(code, "io_timeout"),
        other => panic!("expected Error frame, got {other:?}"),
    }
    assert!(
        !invocations_log.exists(),
        "stalled initial upload must never spawn CLI"
    );

    // Even while _tx1 and sender1 remain alive, the max_connections=1 permit is free.
    let res_after_stalled_h2 = tokio::time::timeout(
        Duration::from_secs(4),
        HarnessClient::invoke(
            &cli_sock,
            &ws,
            Some("job-after-stalled-h2"),
            InvokeRequest {
                family: "agy".into(),
                model: None,
                mode: Mode::Stateless,
                prompt: "ok-1".into(),
                system_prompt_append: None,
                json_schema: None,
                timeout_secs: Some(10),
                mcp_tools: vec![],
            },
        ),
    )
    .await
    .expect("subsequent invoke must not starve behind stalled HTTP/2 upload")
    .expect("subsequent invoke must succeed");
    assert_eq!(res_after_stalled_h2.response, "permit-ok");

    // 2. Open a raw UnixSocket without sending HTTP/2 preface bytes and hold it open.
    // Server must close idle connection after io_timeout and release max_connections=1 permit.
    let _idle_raw_sock = tokio::net::UnixStream::connect(&cli_sock).await.unwrap();
    let res_after_raw_idle = tokio::time::timeout(
        Duration::from_secs(4),
        HarnessClient::invoke(
            &cli_sock,
            &ws,
            Some("job-after-raw-idle"),
            InvokeRequest {
                family: "agy".into(),
                model: None,
                mode: Mode::Stateless,
                prompt: "ok-2".into(),
                system_prompt_append: None,
                json_schema: None,
                timeout_secs: Some(10),
                mcp_tools: vec![],
            },
        ),
    )
    .await
    .expect("subsequent invoke must not starve behind silent idle Unix socket")
    .expect("subsequent invoke after idle socket timeout must succeed");
    assert_eq!(res_after_raw_idle.response, "permit-ok");

    // 3. Open one shared HTTP/2 connection with an active sibling invocation (Stream A) and a
    // stalled initial upload (Stream B). Stream B must fail with io_timeout, Stream A must
    // still complete cleanly, and once Stream A finishes the max_connections=1 permit must be free.
    let shared_sock = tokio::net::UnixStream::connect(&cli_sock).await.unwrap();
    let (mut sender_shared, conn_shared) =
        hyper::client::conn::http2::Builder::new(TokioExecutor::new())
            .handshake(TokioIo::new(shared_sock))
            .await
            .unwrap();
    let _conn_shared_task = tokio::spawn(async move {
        let _ = conn_shared.await;
    });

    type BoxH2Body = StreamBody<
        std::pin::Pin<
            Box<
                dyn futures_util::Stream<Item = std::result::Result<Frame<Bytes>, std::io::Error>>
                    + Send,
            >,
        >,
    >;
    let make_body = |mut rx: mpsc::Receiver<Bytes>| -> BoxH2Body {
        StreamBody::new(Box::pin(poll_fn(move |cx| match rx.poll_recv(cx) {
            std::task::Poll::Ready(Some(b)) => {
                std::task::Poll::Ready(Some(Ok::<_, std::io::Error>(Frame::data(b))))
            }
            std::task::Poll::Ready(None) => std::task::Poll::Ready(None),
            std::task::Poll::Pending => std::task::Poll::Pending,
        })))
    };

    let (tx_a, rx_a) = mpsc::channel::<Bytes>(4);
    tx_a.send(
        symbiotic_harness::encode_ndjson_line(&protocol::ClientFrame::Invoke(InvokeRequest {
            family: "agy".into(),
            model: None,
            mode: Mode::Stateless,
            prompt: "slow-sibling".into(),
            system_prompt_append: None,
            json_schema: None,
            timeout_secs: Some(10),
            mcp_tools: vec![],
        }))
        .unwrap(),
    )
    .await
    .unwrap();
    let req_a = Request::builder()
        .method(Method::POST)
        .uri(protocol::ROUTE)
        .header(hyper::header::HOST, "localhost")
        .header("content-type", "application/x-ndjson")
        .body(make_body(rx_a))
        .unwrap();
    let resp_a = sender_shared.send_request(req_a).await.unwrap();
    assert_eq!(resp_a.status(), StatusCode::OK);
    let mut reader_a = NdjsonReader::new(resp_a.into_body(), MAX_NDJSON_FRAME_BYTES);
    let started_a = tokio::time::timeout(Duration::from_secs(4), async {
        loop {
            let line = reader_a
                .next_line()
                .await
                .expect("expected Started frame on sibling Stream A")
                .expect("Stream A closed before Started");
            let frame: ServerFrame = serde_json::from_str(&line).unwrap();
            if matches!(frame, ServerFrame::Started { .. }) {
                break;
            }
        }
    })
    .await;
    assert!(started_a.is_ok(), "Stream A failed to start");

    // Wait deterministically for the sibling driver child to start before issuing Stream B.
    tokio::time::timeout(Duration::from_secs(4), async {
        while !sibling_ready.exists() {
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
    })
    .await
    .expect("sibling driver must signal readiness");

    let (_tx_b, rx_b) = mpsc::channel::<Bytes>(4);
    let req_b = Request::builder()
        .method(Method::POST)
        .uri(protocol::ROUTE)
        .header(hyper::header::HOST, "localhost")
        .header("content-type", "application/x-ndjson")
        .body(make_body(rx_b))
        .unwrap();
    let resp_b = sender_shared.send_request(req_b).await.unwrap();
    assert_eq!(resp_b.status(), StatusCode::OK);
    let mut reader_b = NdjsonReader::new(resp_b.into_body(), MAX_NDJSON_FRAME_BYTES);

    let b_err = tokio::time::timeout(Duration::from_secs(4), async {
        loop {
            let line = reader_b
                .next_line()
                .await
                .expect("expected NDJSON frame on Stream B")
                .expect("expected io_timeout frame before EOF on Stream B");
            let frame: ServerFrame = serde_json::from_str(&line).unwrap();
            if matches!(frame, ServerFrame::Error { .. }) {
                break frame;
            }
        }
    })
    .await
    .expect("stalled Stream B must time out within io_timeout_seconds");
    match b_err {
        ServerFrame::Error { code, .. } => assert_eq!(code, "io_timeout"),
        other => panic!("expected io_timeout on Stream B, got {other:?}"),
    }

    // Release Stream A's completion gate only AFTER observing Stream B's io_timeout.
    fs::write(&sibling_release, b"go").unwrap();

    let a_completed = tokio::time::timeout(Duration::from_secs(5), async {
        loop {
            let line = reader_a
                .next_line()
                .await
                .expect("sibling Stream A read error after Stream B io_timeout")
                .expect("sibling Stream A must NOT be killed by Stream B io_timeout");
            let frame: ServerFrame = serde_json::from_str(&line).unwrap();
            match frame {
                ServerFrame::Completed {
                    status, response, ..
                } => break (status, response),
                ServerFrame::Error { code, message } => {
                    panic!("sibling Stream A errored unexpectedly: {code}: {message}")
                }
                _ => {}
            }
        }
    })
    .await
    .expect("sibling Stream A must complete cleanly after Stream B io_timeout");
    assert_eq!(a_completed.0, "success");
    assert!(
        a_completed.1.len() >= 163840 && a_completed.1.ends_with("sibling-ok"),
        "expected 160 KiB sibling-ok payload, got len={}",
        a_completed.1.len()
    );
    drop(reader_a);
    drop(tx_a);

    // Even while _tx_b and sender_shared remain alive, closing after GOAWAY+active==0 frees the permit.
    let res_after_shared_drain = tokio::time::timeout(
        Duration::from_secs(4),
        HarnessClient::invoke(
            &cli_sock,
            &ws,
            Some("job-after-shared-drain"),
            InvokeRequest {
                family: "agy".into(),
                model: None,
                mode: Mode::Stateless,
                prompt: "ok-3".into(),
                system_prompt_append: None,
                json_schema: None,
                timeout_secs: Some(10),
                mcp_tools: vec![],
            },
        ),
    )
    .await
    .expect("subsequent invoke must not starve after shared connection drains")
    .expect("subsequent invoke after shared connection drain must succeed");
    assert_eq!(res_after_shared_drain.response, "permit-ok");

    let _ = stop_tx.send(true);
    srv_task.await.unwrap().unwrap();
}

#[tokio::test]
async fn full_duplex_harness_rejects_17th_concurrent_mcp_request_without_blocking_stream() {
    let dir = tempfile::tempdir().unwrap();
    let ws = dir.path().join("workspace");
    fs::create_dir_all(&ws).unwrap();
    let fifo = ws.join("release.fifo");
    let c_fifo = std::ffi::CString::new(fifo.to_str().unwrap()).unwrap();
    assert_eq!(unsafe { libc::mkfifo(c_fifo.as_ptr(), 0o600) }, 0);
    let ready_marker = ws.join("first_started");

    let cli_sock = dir.path().join("worker-admission.sock");
    let listener = UnixListener::bind(&cli_sock).unwrap();
    let ws_server = ws.clone();
    let ready_server = ready_marker.clone();

    let server_task = tokio::spawn(async move {
        let (stream, _) = listener.accept().await.unwrap();
        let io = TokioIo::new(stream);
        let svc = service_fn(move |req: Request<Incoming>| {
            let ws_req = ws_server.clone();
            let ready_req = ready_server.clone();
            async move {
                let (tx, rx) = frame_channel(STREAM_CHANNEL_CAPACITY);
                let mut reader = NdjsonReader::new(req.into_body(), MAX_NDJSON_FRAME_BYTES);
                tokio::spawn(async move {
                    let invoke_line = reader.next_line().await.unwrap().unwrap();
                    let invoke_frame: ClientFrame = serde_json::from_str(&invoke_line).unwrap();
                    assert!(matches!(invoke_frame, ClientFrame::Invoke(_)));

                    tx.send(ServerFrame::Started {
                        run_id: "run-worker-cap".into(),
                        family: "agy".into(),
                        account_id: "default/agy-1".into(),
                        driver: "agy-acp".into(),
                    })
                    .await
                    .unwrap();

                    for idx in 1..=16usize {
                        if idx == 2 {
                            // Wait deterministically until the first worker command holds the FIFO gate.
                            let ready_deadline =
                                tokio::time::Instant::now() + Duration::from_secs(3);
                            while !ready_req.exists() {
                                assert!(
                                    tokio::time::Instant::now() < ready_deadline,
                                    "timed out waiting for first worker command to signal {} in {}",
                                    ready_req.display(),
                                    ws_req.display()
                                );
                                tokio::time::sleep(Duration::from_millis(10)).await;
                            }
                        }
                        let (name, arguments) = if idx == 1 {
                            (
                                "run_command",
                                serde_json::json!({
                                    "command":"touch first_started && read line < release.fifo",
                                    "wait_secs":30
                                }),
                            )
                        } else {
                            (
                                "read_command",
                                serde_json::json!({"command_id":"c1","wait_secs":30}),
                            )
                        };
                        tx.send(ServerFrame::McpRequest {
                            id: format!("mcp-{idx}"),
                            body: serde_json::json!({
                                "jsonrpc": "2.0",
                                "id": idx,
                                "method": "tools/call",
                                "params": {"name":name,"arguments":arguments}
                            }),
                        })
                        .await
                        .unwrap();
                    }

                    tx.send(ServerFrame::McpRequest {
                        id: "mcp-17".into(),
                        body: serde_json::json!({
                            "jsonrpc": "2.0",
                            "id": 17,
                            "method": "tools/list"
                        }),
                    })
                    .await
                    .unwrap();

                    let deadline = tokio::time::Instant::now() + Duration::from_secs(3);
                    loop {
                        let line = tokio::time::timeout_at(deadline, reader.next_line())
                            .await
                            .expect("17th concurrent worker MCP request must be rejected with 429 while permits are held")
                            .unwrap()
                            .expect("worker stream must stay open");
                        let frame: ClientFrame = serde_json::from_str(&line).unwrap();
                        if let ClientFrame::McpResponse { id, status, body } = frame
                            && id == "mcp-17"
                        {
                            assert_eq!(status, 429, "expected HTTP 429 overload response: {body}");
                            assert_eq!(body["id"], 17);
                            assert_eq!(body["error"]["code"], -32000);
                            assert_eq!(
                                body["error"]["message"],
                                "worker_too_many_pending_mcp_calls"
                            );
                            break;
                        }
                    }

                    tx.send(ServerFrame::Completed {
                        status: "end_turn".into(),
                        response: "done".into(),
                        structured_output: None,
                        usage: protocol::UsageReport::default(),
                    })
                    .await
                    .unwrap();
                });

                let body_stream: NdjsonBoxStream = Box::pin(encode_server_frames(rx));
                let mut response = Response::new(StreamBody::new(body_stream));
                *response.status_mut() = StatusCode::OK;
                response.headers_mut().insert(
                    hyper::header::CONTENT_TYPE,
                    hyper::header::HeaderValue::from_static("application/x-ndjson"),
                );
                Ok::<_, hyper::Error>(response)
            }
        });
        let _ = hyper::server::conn::http2::Builder::new(TokioExecutor::new())
            .serve_connection(io, svc)
            .await;
    });

    let result = tokio::time::timeout(
        Duration::from_secs(5),
        HarnessClient::invoke_with_shell(
            &cli_sock,
            &ws,
            Some("run-worker-cap"),
            true,
            InvokeRequest {
                family: "agy".into(),
                model: None,
                mode: Mode::McpBridge,
                prompt: "test overload".into(),
                system_prompt_append: None,
                json_schema: None,
                timeout_secs: Some(10),
                mcp_tools: vec![],
            },
        ),
    )
    .await
    .expect("stream reader must stay unblocked while 16 worker tasks are busy")
    .expect("invocation must complete cleanly on ServerFrame::Completed");
    assert_eq!(result.status, "end_turn");
    assert_eq!(result.response, "done");

    let _ = server_task.await;
}

#[tokio::test]
async fn gateway_cli_rejects_malformed_post_dispatch_frame_cancels_driver_and_persists_receipt() {
    use bytes::Bytes;
    use http_body_util::StreamBody;
    use hyper::{Request, StatusCode, body::Frame};
    use hyper_util::rt::{TokioExecutor, TokioIo};
    use symbiotic_harness::{
        ndjson::NdjsonReader,
        protocol::{self, MAX_NDJSON_FRAME_BYTES, ServerFrame},
    };
    use tokio::sync::mpsc;

    let dir = tempfile::tempdir().unwrap();
    let ready_file = dir.path().join("driver.ready");
    let fake_agy = dir.path().join("fake-agy.sh");
    fs::write(
        &fake_agy,
        format!(
            "#!/bin/sh\n: > \"{}\"\nsleep 2\nprintf '%s\\n' '{{\"event\":\"result\",\"result\":{{\"status\":\"SUCCESS\",\"response\":\"should-not-succeed\",\"duration_seconds\":2.0,\"num_turns\":1}}}}'\n",
            ready_file.display()
        ),
    )
    .unwrap();
    make_program(&fake_agy);

    let cli_sock = dir.path().join("harness.sock");
    let mut acc = test_account("agy-1", DriverKind::AgyPrint);
    use_binary(&mut acc, fake_agy);
    let cfg = base_gateway_config(
        dir.path(),
        CliConfig {
            max_queue_wait_seconds: 0,
            socket_path: cli_sock.clone(),
            group_readable: false,
            max_connections: 4,
            runtime_root: dir.path().join("runtime"),
            egress_proxy: None,
            accounts: vec![acc],
        },
    );
    let outbox_db = cfg.state_dir.join("outbox.sqlite");
    let gateway = Gateway::open(cfg).unwrap();
    let listener = bind(&gateway).unwrap().unwrap();
    let (stop_tx, mut stop_rx) = tokio::sync::watch::channel(false);
    let srv_task = tokio::spawn(async move {
        serve_until(
            gateway,
            listener,
            async move {
                while !*stop_rx.borrow() {
                    if stop_rx.changed().await.is_err() {
                        break;
                    }
                }
                Ok(())
            },
            false,
        )
        .await
    });

    let sock = tokio::net::UnixStream::connect(&cli_sock).await.unwrap();
    let (mut sender, conn) =
        hyper::client::conn::http2::handshake(TokioExecutor::new(), TokioIo::new(sock))
            .await
            .unwrap();
    let _conn_task = tokio::spawn(async move {
        let _ = conn.await;
    });

    let (tx, mut rx) = mpsc::channel::<Bytes>(8);
    tx.send(
        symbiotic_harness::encode_ndjson_line(&protocol::ClientFrame::Invoke(InvokeRequest {
            family: "agy".into(),
            model: None,
            mode: Mode::Stateless,
            prompt: "malformed post-dispatch cancel".into(),
            system_prompt_append: None,
            json_schema: None,
            timeout_secs: Some(10),
            mcp_tools: vec![],
        }))
        .unwrap(),
    )
    .await
    .unwrap();

    let body_stream = poll_fn(move |cx| match rx.poll_recv(cx) {
        std::task::Poll::Ready(Some(b)) => {
            std::task::Poll::Ready(Some(Ok::<_, std::io::Error>(Frame::data(b))))
        }
        std::task::Poll::Ready(None) => std::task::Poll::Ready(None),
        std::task::Poll::Pending => std::task::Poll::Pending,
    });
    let req = Request::builder()
        .method(Method::POST)
        .uri(protocol::ROUTE)
        .header(hyper::header::HOST, "localhost")
        .header("content-type", "application/x-ndjson")
        .header(protocol::RUN, "run-malformed-cancel")
        .body(StreamBody::new(body_stream))
        .unwrap();
    let resp = sender.send_request(req).await.unwrap();
    assert_eq!(resp.status(), StatusCode::OK);
    let mut reader = NdjsonReader::new(resp.into_body(), MAX_NDJSON_FRAME_BYTES);

    tokio::time::timeout(Duration::from_secs(4), async {
        loop {
            let line = reader.next_line().await.unwrap().unwrap();
            let frame: ServerFrame = serde_json::from_str(&line).unwrap();
            if matches!(frame, ServerFrame::Started { .. }) {
                break;
            }
        }
    })
    .await
    .unwrap();
    tokio::time::timeout(Duration::from_secs(4), async {
        while !ready_file.exists() {
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
    })
    .await
    .unwrap();

    // Send malformed cancel frame (unknown field "extra"); must fail invocation cleanly.
    tx.send(Bytes::from_static(b"{\"type\":\"cancel\",\"extra\":1}\n"))
        .await
        .unwrap();

    let terminal = tokio::time::timeout(Duration::from_secs(4), async {
        loop {
            let line = reader
                .next_line()
                .await
                .expect("expected terminal frame")
                .expect("stream closed before terminal frame");
            let frame: ServerFrame = serde_json::from_str(&line).unwrap();
            match frame {
                ServerFrame::Completed { .. } | ServerFrame::Error { .. } => break frame,
                _ => {}
            }
        }
    })
    .await
    .expect("malformed post-dispatch frame must abort invocation cleanly");

    match terminal {
        ServerFrame::Error { code, .. } => assert_eq!(code, "protocol_error"),
        other => panic!("expected protocol_error on malformed cancel frame, got {other:?}"),
    }
    drop(tx);

    let _ = stop_tx.send(true);
    srv_task.await.unwrap().unwrap();

    let conn_db = rusqlite::Connection::open(&outbox_db).unwrap();
    let (job_id, status): (String, i64) = conn_db
        .query_row(
            "SELECT json_extract(record, '$.job_id'), json_extract(record, '$.status') FROM outbox LIMIT 1",
            [],
            |row| Ok((row.get(0)?, row.get(1)?)),
        )
        .unwrap();
    assert_eq!(job_id, "run-malformed-cancel");
    assert_eq!(status, 400);
}

#[tokio::test]
async fn gateway_cli_skips_codex_launch_when_caller_disconnects_during_core_lookup() {
    use bytes::Bytes;
    use http_body_util::StreamBody;
    use hyper::{Request, StatusCode, body::Frame};
    use hyper_util::rt::{TokioExecutor, TokioIo};
    use symbiotic_harness::protocol;
    use tokio::io::{AsyncBufReadExt, AsyncWriteExt, BufReader};
    use tokio::sync::mpsc;

    let dir = tempfile::tempdir().unwrap();
    let launched_log = dir.path().join("codex.launched");
    let fake_codex = dir.path().join("fake-codex.sh");
    fs::write(
        &fake_codex,
        format!(
            "#!/bin/sh\nprintf 'launched\\n' >> \"{}\"\nprintf '%s\\n' '{{\"type\":\"item.completed\",\"item\":{{\"type\":\"agent_message\",\"text\":\"unexpected-launch\"}}}}'\nprintf '%s\\n' '{{\"type\":\"turn.completed\",\"usage\":{{\"input_tokens\":5,\"output_tokens\":2}}}}'\n",
            launched_log.display()
        ),
    )
    .unwrap();
    make_program(&fake_codex);

    let sock_dir = dir.path().join("sock");
    fs::create_dir_all(&sock_dir).unwrap();
    fs::set_permissions(&sock_dir, fs::Permissions::from_mode(0o700)).unwrap();

    let mut codex = test_account("codex-1", DriverKind::Codex);
    codex.family = "codex".into();
    use_binary(&mut codex, fake_codex);

    let cfg = base_gateway_config(
        dir.path(),
        CliConfig {
            max_queue_wait_seconds: 0,
            socket_path: sock_dir.join("harness.sock"),
            group_readable: false,
            max_connections: 4,
            runtime_root: dir.path().join("runtime"),
            egress_proxy: None,
            accounts: vec![codex],
        },
    );
    let core_sock = cfg.core_socket_path.clone().unwrap();
    let outbox_db = cfg.state_dir.join("outbox.sqlite");
    let cli_sock = cfg.cli.as_ref().unwrap().socket_path.clone();

    // Bind Core AFTER Gateway::open so startup check skips quickly and only the runtime
    // budget.get hits our mock gate.
    let gateway = Gateway::open(cfg).unwrap();
    let core_listener = tokio::net::UnixListener::bind(&core_sock).unwrap();
    let (core_hit_tx, core_hit_rx) = tokio::sync::oneshot::channel::<()>();
    let (release_core_tx, release_core_rx) = tokio::sync::oneshot::channel::<()>();
    let core_hit_tx = Arc::new(std::sync::Mutex::new(Some(core_hit_tx)));
    let release_core_rx = Arc::new(tokio::sync::Mutex::new(Some(release_core_rx)));
    let core_task = tokio::spawn(async move {
        loop {
            let Ok((stream, _)) = core_listener.accept().await else {
                break;
            };
            let hit_tx = Arc::clone(&core_hit_tx);
            let rel_rx = Arc::clone(&release_core_rx);
            tokio::spawn(async move {
                let mut reader = BufReader::new(stream);
                loop {
                    let mut line = String::new();
                    let Ok(n) = reader.read_line(&mut line).await else {
                        break;
                    };
                    if n == 0 {
                        break;
                    }
                    if let Some(tx) = hit_tx.lock().unwrap().take() {
                        let _ = tx.send(());
                    }
                    let maybe_rx = rel_rx.lock().await.take();
                    if let Some(rx) = maybe_rx {
                        let _ = rx.await;
                    }
                    let reply = serde_json::json!({ "ok": { "budgets": [] } });
                    let _ = reader
                        .get_mut()
                        .write_all(format!("{reply}\n").as_bytes())
                        .await;
                }
            });
        }
    });

    let listener = bind(&gateway).unwrap().unwrap();
    let (stop_tx, mut stop_rx) = tokio::sync::watch::channel(false);
    let srv_task = tokio::spawn(async move {
        serve_until(
            gateway,
            listener,
            async move {
                while !*stop_rx.borrow() {
                    if stop_rx.changed().await.is_err() {
                        break;
                    }
                }
                Ok(())
            },
            false,
        )
        .await
    });

    let sock = tokio::net::UnixStream::connect(&cli_sock).await.unwrap();
    let (mut sender, conn) =
        hyper::client::conn::http2::handshake(TokioExecutor::new(), TokioIo::new(sock))
            .await
            .unwrap();
    let conn_task = tokio::spawn(conn);

    let (tx, mut rx) = mpsc::channel::<Bytes>(4);
    tx.send(
        symbiotic_harness::encode_ndjson_line(&protocol::ClientFrame::Invoke(InvokeRequest {
            family: "codex".into(),
            model: None,
            mode: Mode::Stateless,
            prompt: "disconnect during core lookup".into(),
            system_prompt_append: None,
            json_schema: None,
            timeout_secs: Some(10),
            mcp_tools: vec![],
        }))
        .unwrap(),
    )
    .await
    .unwrap();
    let body_stream = poll_fn(move |cx| match rx.poll_recv(cx) {
        std::task::Poll::Ready(Some(b)) => {
            std::task::Poll::Ready(Some(Ok::<_, std::io::Error>(Frame::data(b))))
        }
        std::task::Poll::Ready(None) => std::task::Poll::Ready(None),
        std::task::Poll::Pending => std::task::Poll::Pending,
    });
    let req = Request::builder()
        .method(Method::POST)
        .uri(protocol::ROUTE)
        .header(hyper::header::HOST, "localhost")
        .header("content-type", "application/x-ndjson")
        .body(StreamBody::new(body_stream))
        .unwrap();
    let resp = sender.send_request(req).await.unwrap();
    assert_eq!(resp.status(), StatusCode::OK);

    tokio::time::timeout(Duration::from_secs(4), core_hit_rx)
        .await
        .expect("Gateway must query Core budget.get during codex admission")
        .unwrap();

    // Simulate caller aborting and closing the connection while Core lookup is still pending.
    drop(resp);
    drop(tx);
    drop(sender);
    conn_task.abort();
    let _ = conn_task.await;
    tokio::time::sleep(Duration::from_millis(100)).await;

    let _ = release_core_tx.send(());
    tokio::time::sleep(Duration::from_millis(300)).await;

    let _ = stop_tx.send(true);
    srv_task.await.unwrap().unwrap();
    core_task.abort();

    assert!(
        !launched_log.exists(),
        "Codex must not be launched after caller disconnects during Core lookup"
    );
    let conn_db = rusqlite::Connection::open(&outbox_db).unwrap();
    let outbox_count: i64 = conn_db
        .query_row("SELECT COUNT(*) FROM outbox", [], |row| row.get(0))
        .unwrap();
    assert_eq!(outbox_count, 0);
}

#[tokio::test]
async fn dispatch_unix_egress_bridge_maps_64_char_family_to_bounded_route_header() {
    let dir = tempfile::tempdir().unwrap();
    let ws = dir.path().join("workspace");
    fs::create_dir_all(&ws).unwrap();

    let egress_sock = dir.path().join("egress.sock");
    let listener = tokio::net::UnixListener::bind(&egress_sock).unwrap();
    let family = format!("{}z", "f".repeat(63));
    let expected_route = egress_bridge::format_cli_route_label(&family).unwrap();
    assert_eq!(expected_route.len(), 64);

    let egress_task = tokio::spawn(async move {
        use tokio::io::{AsyncReadExt, AsyncWriteExt};

        let (mut unix, _) = listener.accept().await.unwrap();
        let mut head = Vec::new();
        let mut byte = [0u8; 1];
        while !head.ends_with(b"\r\n\r\n") {
            assert_eq!(unix.read(&mut byte).await.unwrap(), 1);
            head.push(byte[0]);
        }
        let head_str = String::from_utf8(head).unwrap();
        let mut lines = head_str.trim_end_matches("\r\n\r\n").split("\r\n");
        let request_line = lines.next();
        assert!(
            matches!(
                request_line,
                Some(
                    "CONNECT api.example.com:443 HTTP/1.1" | "CONNECT api.example.com:443 HTTP/1.0"
                )
            ),
            "unexpected CONNECT request line: {request_line:?}"
        );

        let mut saw_route = None;
        let mut saw_proxy_auth = false;
        for line in lines {
            let (name, val) = line.split_once(':').unwrap();
            let lower = name.trim().to_ascii_lowercase();
            if lower == "proxy-authorization" {
                saw_proxy_auth = true;
            }
            if lower == "spaceport-egress-route" {
                saw_route = Some(val.trim().to_owned());
            }
        }
        assert!(!saw_proxy_auth, "bridge must strip Proxy-Authorization");
        assert_eq!(saw_route.as_deref(), Some(expected_route.as_str()));

        unix.write_all(b"HTTP/1.1 200 Connection Established\r\n\r\n")
            .await
            .unwrap();

        let mut inner = Vec::new();
        while !inner.ends_with(b"\r\n\r\n") {
            assert_eq!(unix.read(&mut byte).await.unwrap(), 1);
            inner.push(byte[0]);
        }
        let inner_str = String::from_utf8(inner).unwrap();
        assert!(
            inner_str.starts_with("GET /ping HTTP/1.1\r\n"),
            "{inner_str}"
        );

        unix.write_all(b"HTTP/1.1 200 OK\r\nContent-Length: 2\r\nConnection: close\r\n\r\nok")
            .await
            .unwrap();
        let _ = unix.shutdown().await;
    });

    let fake_agy = dir.path().join("fake-agy-egress.sh");
    fs::write(
        &fake_agy,
        r#"#!/bin/sh
OUT=$(python3 -c 'import base64,http.client,os,sys,urllib.parse
p=urllib.parse.urlparse(os.environ["HTTPS_PROXY"])
hdrs={}
if p.username is not None:
 cred=(urllib.parse.unquote(p.username)+":"+urllib.parse.unquote(p.password or "")).encode()
 hdrs["Proxy-Authorization"]="Basic "+base64.b64encode(cred).decode()
conn=http.client.HTTPConnection(p.hostname, p.port)
conn.set_tunnel("api.example.com", 443, headers=hdrs)
conn.request("GET", "/ping")
resp=conn.getresponse()
if resp.status!=200: sys.exit(2)
print(resp.read().decode(), end="")')
[ "$OUT" = "ok" ] || exit 2
printf '%s\n' '{"event":"result","result":{"status":"SUCCESS","response":"egress-64-ok","duration_seconds":0.1,"num_turns":1}}'
"#,
    )
    .unwrap();
    make_program(&fake_agy);

    let sock_dir = dir.path().join("sock");
    fs::create_dir_all(&sock_dir).unwrap();
    fs::set_permissions(&sock_dir, fs::Permissions::from_mode(0o700)).unwrap();

    let mut acc = test_account("agy-64", DriverKind::AgyPrint);
    acc.family = family.clone();
    use_binary(&mut acc, fake_agy);
    acc.egress_proxy = Some(format!("unix://{}", egress_sock.display()));

    let cfg = base_gateway_config(
        dir.path(),
        CliConfig {
            max_queue_wait_seconds: 0,
            socket_path: sock_dir.join("harness.sock"),
            group_readable: false,
            max_connections: 16,
            runtime_root: dir.path().join("runtime"),
            egress_proxy: None,
            accounts: vec![acc],
        },
    );

    let gateway = Gateway::open(cfg.clone()).unwrap();
    let listener = bind(&gateway).unwrap().unwrap();
    let (stop_tx, mut stop_rx) = tokio::sync::oneshot::channel::<()>();
    let gw_clone = gateway.clone();
    let srv_task = tokio::spawn(async move {
        serve_until(
            gw_clone,
            listener,
            async move {
                let _ = (&mut stop_rx).await;
                Ok(())
            },
            false,
        )
        .await
    });

    let res = HarnessClient::invoke(
        &cfg.cli.as_ref().unwrap().socket_path,
        &ws,
        Some("run-egress-64"),
        test_invoke(&family, Mode::Stateless),
    )
    .await
    .unwrap();
    assert_eq!(res.response, "egress-64-ok");

    egress_task.await.unwrap();
    let _ = stop_tx.send(());
    srv_task.await.unwrap().unwrap();
}
