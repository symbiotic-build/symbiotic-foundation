use std::{fs::File, io::Write, process::Command};
use symbiotic_harness::protocol::{MAX_NDJSON_FRAME_BYTES, MAX_PROMPT_BYTES};

/// Harness CLI rejects oversized prompt/schema files and explicit JSON `null` schema before dialing the socket.
#[test]
fn harness_binary_rejects_oversized_files_and_null_schema_before_socket_connect() {
    let dir = tempfile::tempdir().unwrap();
    let missing_sock = dir.path().join("does-not-exist.sock");
    let ws = dir.path().join("ws");
    std::fs::create_dir_all(&ws).unwrap();
    let bin = env!("CARGO_BIN_EXE_symbiotic-harness");

    // 1. Oversized --prompt-file (> 4 MiB) is rejected at file admission before socket connect.
    let huge_prompt = dir.path().join("huge_prompt.txt");
    {
        let mut f = File::create(&huge_prompt).unwrap();
        let chunk = vec![b'b'; 65536];
        for _ in 0..=((MAX_PROMPT_BYTES / chunk.len()) + 1) {
            f.write_all(&chunk).unwrap();
        }
    }
    let out_prompt = Command::new(bin)
        .args([
            "run",
            "--socket",
            missing_sock.to_str().unwrap(),
            "--workspace",
            ws.to_str().unwrap(),
            "--family",
            "claude",
            "--prompt-file",
            huge_prompt.to_str().unwrap(),
        ])
        .output()
        .unwrap();
    assert!(!out_prompt.status.success());
    let stderr_prompt = String::from_utf8_lossy(&out_prompt.stderr);
    assert!(
        stderr_prompt.contains("prompt exceeds 4 MiB limit"),
        "expected prompt size diagnostic before socket connect, got: {stderr_prompt}"
    );

    // 2. Oversized --json-schema (> 16 MiB) is rejected at file admission before socket connect.
    let huge_schema = dir.path().join("huge_schema.json");
    {
        let mut f = File::create(&huge_schema).unwrap();
        let chunk = vec![b' '; 65536];
        for _ in 0..=((MAX_NDJSON_FRAME_BYTES / chunk.len()) + 1) {
            f.write_all(&chunk).unwrap();
        }
    }
    let out_schema = Command::new(bin)
        .args([
            "run",
            "--socket",
            missing_sock.to_str().unwrap(),
            "--workspace",
            ws.to_str().unwrap(),
            "--family",
            "claude",
            "--prompt",
            "ok",
            "--json-schema",
            huge_schema.to_str().unwrap(),
        ])
        .output()
        .unwrap();
    assert!(!out_schema.status.success());
    let stderr_schema = String::from_utf8_lossy(&out_schema.stderr);
    assert!(
        stderr_schema.contains("json_schema file exceeds 16 MiB limit"),
        "expected schema size diagnostic before socket connect, got: {stderr_schema}"
    );

    // 3. Explicit JSON null in --json-schema is rejected rather than silently omitted.
    let null_schema = dir.path().join("null_schema.json");
    std::fs::write(&null_schema, "null\n").unwrap();
    let out_null = Command::new(bin)
        .args([
            "run",
            "--socket",
            missing_sock.to_str().unwrap(),
            "--workspace",
            ws.to_str().unwrap(),
            "--family",
            "claude",
            "--prompt",
            "ok",
            "--json-schema",
            null_schema.to_str().unwrap(),
        ])
        .output()
        .unwrap();
    assert!(!out_null.status.success());
    let stderr_null = String::from_utf8_lossy(&out_null.stderr);
    assert!(
        stderr_null.contains("json_schema must not be null"),
        "expected null-schema rejection before socket connect, got: {stderr_null}"
    );
}

#[cfg(unix)]
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn harness_binary_sigint_kills_running_shell_process_group_before_exit() {
    use bytes::Bytes;
    use futures_util::stream::poll_fn;
    use http_body_util::StreamBody;
    use hyper::{
        Request, Response, StatusCode,
        body::{Frame, Incoming},
        service::service_fn,
    };
    use hyper_util::rt::{TokioExecutor, TokioIo};
    use std::time::{Duration, Instant};
    use symbiotic_harness::{
        encode_ndjson_line,
        ndjson::NdjsonReader,
        protocol::{ClientFrame, MAX_NDJSON_FRAME_BYTES, ServerFrame},
    };
    use tokio::{net::UnixListener, sync::mpsc};

    struct CleanupGuard {
        harness_pid: Option<i32>,
        child_pid: Option<i32>,
    }

    impl Drop for CleanupGuard {
        fn drop(&mut self) {
            if let Some(pid) = self.child_pid {
                unsafe {
                    libc::kill(-pid, libc::SIGKILL);
                    libc::kill(pid, libc::SIGKILL);
                }
            }
            if let Some(pid) = self.harness_pid {
                unsafe {
                    libc::kill(pid, libc::SIGKILL);
                }
            }
        }
    }

    let dir = tempfile::tempdir().unwrap();
    let sock = dir.path().join("sigint.sock");
    let ws = dir.path().join("ws");
    std::fs::create_dir_all(&ws).unwrap();
    let pid_file = ws.join("child.pid");
    let listener = UnixListener::bind(&sock).unwrap();

    let server_task = tokio::spawn(async move {
        let Ok((stream, _)) = listener.accept().await else {
            return;
        };
        let io = TokioIo::new(stream);
        let svc = service_fn(move |req: Request<Incoming>| async move {
            let (tx, mut rx) = mpsc::channel::<Bytes>(16);
            let mut reader = NdjsonReader::new(req.into_body(), MAX_NDJSON_FRAME_BYTES);
            tokio::spawn(async move {
                let Some(line) = reader.next_line().await.ok().flatten() else {
                    return;
                };
                let frame: ClientFrame = serde_json::from_str(&line).unwrap();
                assert!(matches!(frame, ClientFrame::Invoke(_)));

                let started = encode_ndjson_line(&ServerFrame::Started {
                    run_id: "run-sigint".into(),
                    family: "agy".into(),
                    account_id: "default/agy-1".into(),
                    driver: "agy-acp".into(),
                })
                .unwrap();
                let _ = tx.send(started).await;

                let mcp = encode_ndjson_line(&ServerFrame::McpRequest {
                    id: "mcp-1".into(),
                    body: serde_json::json!({
                        "jsonrpc": "2.0",
                        "id": 1,
                        "method": "tools/call",
                        "params": {
                            "name": "run_command",
                            "arguments": {
                                "command": "sh -c 'sleep 30 & echo $! > child.pid; wait'",
                                "timeout_secs": 30
                            }
                        }
                    }),
                })
                .unwrap();
                let _ = tx.send(mcp).await;

                // Keep stream open until client disconnects or server task aborts.
                while let Ok(Some(_)) = reader.next_line().await {}
            });

            let body = poll_fn(move |cx| match rx.poll_recv(cx) {
                std::task::Poll::Ready(Some(b)) => {
                    std::task::Poll::Ready(Some(Ok::<_, std::io::Error>(Frame::data(b))))
                }
                std::task::Poll::Ready(None) => std::task::Poll::Ready(None),
                std::task::Poll::Pending => std::task::Poll::Pending,
            });
            let mut resp = Response::new(StreamBody::new(body));
            *resp.status_mut() = StatusCode::OK;
            Ok::<_, hyper::Error>(resp)
        });
        let _ = hyper::server::conn::http2::Builder::new(TokioExecutor::new())
            .serve_connection(io, svc)
            .await;
    });

    let bin = env!("CARGO_BIN_EXE_symbiotic-harness");
    let mut harness = std::process::Command::new(bin)
        .args([
            "run",
            "--allow-shell",
            "--socket",
            sock.to_str().unwrap(),
            "--workspace",
            ws.to_str().unwrap(),
            "--family",
            "agy",
            "--mode",
            "mcp-bridge",
            "--prompt",
            "sigint test",
        ])
        .spawn()
        .unwrap();
    let harness_pid = i32::try_from(harness.id()).unwrap();
    let mut guard = CleanupGuard {
        harness_pid: Some(harness_pid),
        child_pid: None,
    };

    let deadline = Instant::now() + Duration::from_secs(5);
    let child_pid = loop {
        if let Ok(raw) = std::fs::read_to_string(&pid_file)
            && let Some(tok) = raw.lines().next()
            && !tok.trim().is_empty()
            && let Ok(pid) = tok.trim().parse::<i32>()
        {
            break pid;
        }
        if let Ok(Some(status)) = harness.try_wait() {
            panic!("symbiotic-harness exited prematurely before writing child.pid: {status}");
        }
        assert!(
            Instant::now() < deadline,
            "timed out waiting for child.pid from worker run_command"
        );
        tokio::time::sleep(Duration::from_millis(25)).await;
    };
    guard.child_pid = Some(child_pid);

    assert_eq!(
        unsafe { libc::kill(harness_pid, libc::SIGINT) },
        0,
        "failed to send SIGINT to symbiotic-harness"
    );

    let exit_deadline = Instant::now() + Duration::from_secs(5);
    let status = loop {
        if let Some(status) = harness.try_wait().unwrap() {
            break status;
        }
        assert!(
            Instant::now() < exit_deadline,
            "symbiotic-harness did not exit within 5s after SIGINT"
        );
        tokio::time::sleep(Duration::from_millis(25)).await;
    };
    guard.harness_pid = None;
    assert!(!status.success(), "SIGINT exit status must be non-zero");

    let kill_deadline = Instant::now() + Duration::from_millis(500);
    loop {
        let rc = unsafe { libc::kill(child_pid, 0) };
        if rc == -1 && std::io::Error::last_os_error().raw_os_error() == Some(libc::ESRCH) {
            break;
        }
        assert!(
            Instant::now() < kill_deadline,
            "background shell child pid {child_pid} stayed alive after symbiotic-harness exited on SIGINT"
        );
        tokio::time::sleep(Duration::from_millis(25)).await;
    }

    server_task.abort();
}

#[cfg(unix)]
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn harness_binary_accepts_non_utf8_paths_without_panicking_and_rejects_non_utf8_text_flags() {
    use std::{ffi::OsStr, os::unix::ffi::OsStrExt};

    let dir = tempfile::tempdir().unwrap();
    let ws = dir.path().join("ws");
    std::fs::create_dir_all(&ws).unwrap();
    let missing_sock = dir.path().join("does-not-exist.sock");
    let null_schema = dir.path().join("null_schema.json");
    std::fs::write(&null_schema, "null\n").unwrap();
    let bin = env!("CARGO_BIN_EXE_symbiotic-harness");

    let non_utf8_sock = OsStr::from_bytes(b"/nonexistent-\xfe.sock");
    let non_utf8_ws = OsStr::from_bytes(b"/nonexistent-\xff-ws");
    let out_paths = Command::new(bin)
        .args([
            OsStr::new("run"),
            OsStr::new("--socket"),
            non_utf8_sock,
            OsStr::new("--workspace"),
            non_utf8_ws,
            OsStr::new("--family"),
            OsStr::new("claude"),
            OsStr::new("--prompt"),
            OsStr::new("ok"),
            OsStr::new("--json-schema"),
            null_schema.as_os_str(),
        ])
        .output()
        .unwrap();
    assert!(!out_paths.status.success());
    let stderr_paths = String::from_utf8_lossy(&out_paths.stderr);
    assert!(
        !stderr_paths.contains("panicked"),
        "non-UTF-8 path flags must not panic in CLI arg parser, got: {stderr_paths}"
    );
    assert!(
        stderr_paths.contains("json_schema must not be null"),
        "expected arg parser to preserve non-UTF-8 path flags and reach schema validation, got: {stderr_paths}"
    );

    let out_bad_family = Command::new(bin)
        .args([
            OsStr::new("run"),
            OsStr::new("--socket"),
            missing_sock.as_os_str(),
            OsStr::new("--workspace"),
            ws.as_os_str(),
            OsStr::new("--family"),
            OsStr::from_bytes(b"claude\xff"),
            OsStr::new("--prompt"),
            OsStr::new("ok"),
        ])
        .output()
        .unwrap();
    assert!(!out_bad_family.status.success());
    let stderr_family = String::from_utf8_lossy(&out_bad_family.stderr);
    assert!(
        !stderr_family.contains("panicked"),
        "non-UTF-8 text flag must not panic in CLI arg parser, got: {stderr_family}"
    );
    assert!(
        stderr_family.contains("invalid_input")
            && stderr_family.contains("--family must be valid UTF-8"),
        "expected invalid_input for non-UTF-8 --family value, got: {stderr_family}"
    );

    #[cfg(target_os = "linux")]
    {
        use bytes::Bytes;
        use futures_util::stream::poll_fn;
        use http_body_util::StreamBody;
        use hyper::{
            Request, Response, StatusCode,
            body::{Frame, Incoming},
            service::service_fn,
        };
        use hyper_util::rt::{TokioExecutor, TokioIo};
        use std::sync::{
            Arc,
            atomic::{AtomicBool, Ordering},
        };
        use std::time::Duration;
        use symbiotic_harness::{
            encode_ndjson_line,
            ndjson::NdjsonReader,
            protocol::{ClientFrame, MAX_NDJSON_FRAME_BYTES, ServerFrame},
        };
        use tokio::{net::UnixListener, sync::mpsc};

        let real_non_utf8_ws = dir.path().join(OsStr::from_bytes(b"ws-\xff"));
        std::fs::create_dir_all(&real_non_utf8_ws).unwrap();
        let real_non_utf8_schema = real_non_utf8_ws.join(OsStr::from_bytes(b"schema-\xfe.json"));
        std::fs::write(&real_non_utf8_schema, "null\n").unwrap();
        let out_linux_schema = Command::new(bin)
            .args([
                OsStr::new("run"),
                OsStr::new("--socket"),
                missing_sock.as_os_str(),
                OsStr::new("--workspace"),
                real_non_utf8_ws.as_os_str(),
                OsStr::new("--family"),
                OsStr::new("claude"),
                OsStr::new("--prompt"),
                OsStr::new("ok"),
                OsStr::new("--json-schema"),
                real_non_utf8_schema.as_os_str(),
            ])
            .output()
            .unwrap();
        assert!(!out_linux_schema.status.success());
        let stderr_linux = String::from_utf8_lossy(&out_linux_schema.stderr);
        assert!(!stderr_linux.contains("panicked"), "got: {stderr_linux}");
        assert!(
            stderr_linux.contains("json_schema must not be null"),
            "expected Linux non-UTF-8 workspace/schema paths to reach schema validation, got: {stderr_linux}"
        );

        std::fs::write(real_non_utf8_ws.join("hello.txt"), "non-utf8-ws-ok\n").unwrap();
        let real_non_utf8_sock = dir.path().join(OsStr::from_bytes(b"sock-\xfe.sock"));
        let listener = UnixListener::bind(&real_non_utf8_sock).unwrap();
        let verified_read = Arc::new(AtomicBool::new(false));
        let verified_read_srv = Arc::clone(&verified_read);

        let server_task = tokio::spawn(async move {
            let Ok((stream, _)) = listener.accept().await else {
                return;
            };
            let io = TokioIo::new(stream);
            let svc = service_fn(move |req: Request<Incoming>| {
                let verified_read_req = Arc::clone(&verified_read_srv);
                async move {
                    let (tx, mut rx) = mpsc::channel::<Bytes>(16);
                    let mut reader = NdjsonReader::new(req.into_body(), MAX_NDJSON_FRAME_BYTES);
                    tokio::spawn(async move {
                        let Some(line) = reader.next_line().await.ok().flatten() else {
                            return;
                        };
                        let frame: ClientFrame = serde_json::from_str(&line).unwrap();
                        assert!(matches!(frame, ClientFrame::Invoke(_)));

                        let started = encode_ndjson_line(&ServerFrame::Started {
                            run_id: "run-linux-non-utf8".into(),
                            family: "agy".into(),
                            account_id: "default/agy-1".into(),
                            driver: "agy-acp".into(),
                        })
                        .unwrap();
                        let _ = tx.send(started).await;

                        let mcp = encode_ndjson_line(&ServerFrame::McpRequest {
                            id: "mcp-1".into(),
                            body: serde_json::json!({
                                "jsonrpc": "2.0",
                                "id": 1,
                                "method": "tools/call",
                                "params": {
                                    "name": "read_file",
                                    "arguments": { "path": "hello.txt" }
                                }
                            }),
                        })
                        .unwrap();
                        let _ = tx.send(mcp).await;

                        let resp_line = reader
                            .next_line()
                            .await
                            .unwrap()
                            .expect("expected McpResponse from worker");
                        let resp_frame: ClientFrame = serde_json::from_str(&resp_line).unwrap();
                        match resp_frame {
                            ClientFrame::McpResponse { id, status, body } => {
                                assert_eq!(id, "mcp-1");
                                assert_eq!(status, 200);
                                assert!(
                                    body.to_string().contains("non-utf8-ws-ok"),
                                    "expected read_file content from non-UTF-8 workspace, got: {body}"
                                );
                                verified_read_req.store(true, Ordering::SeqCst);
                            }
                            other => panic!("expected ClientFrame::McpResponse, got: {other:?}"),
                        }

                        let done = encode_ndjson_line(&ServerFrame::Completed {
                            status: "success".into(),
                            response: "linux-non-utf8-ok".into(),
                            structured_output: None,
                            usage: Default::default(),
                        })
                        .unwrap();
                        let _ = tx.send(done).await;
                    });

                    let body = poll_fn(move |cx| match rx.poll_recv(cx) {
                        std::task::Poll::Ready(Some(b)) => {
                            std::task::Poll::Ready(Some(Ok::<_, std::io::Error>(Frame::data(b))))
                        }
                        std::task::Poll::Ready(None) => std::task::Poll::Ready(None),
                        std::task::Poll::Pending => std::task::Poll::Pending,
                    });
                    let mut resp = Response::new(StreamBody::new(body));
                    *resp.status_mut() = StatusCode::OK;
                    Ok::<_, hyper::Error>(resp)
                }
            });
            let _ = hyper::server::conn::http2::Builder::new(TokioExecutor::new())
                .serve_connection(io, svc)
                .await;
        });

        let out_e2e = tokio::time::timeout(
            Duration::from_secs(10),
            tokio::process::Command::new(bin)
                .args([
                    OsStr::new("run"),
                    OsStr::new("--socket"),
                    real_non_utf8_sock.as_os_str(),
                    OsStr::new("--workspace"),
                    real_non_utf8_ws.as_os_str(),
                    OsStr::new("--family"),
                    OsStr::new("agy"),
                    OsStr::new("--mode"),
                    OsStr::new("mcp-bridge"),
                    OsStr::new("--prompt"),
                    OsStr::new("read hello"),
                ])
                .output(),
        )
        .await
        .expect("symbiotic-harness must complete within 10s over non-UTF-8 socket")
        .unwrap();
        assert!(
            out_e2e.status.success(),
            "symbiotic-harness failed over non-UTF-8 socket/workspace: {}",
            String::from_utf8_lossy(&out_e2e.stderr)
        );
        assert_eq!(
            String::from_utf8_lossy(&out_e2e.stdout).trim(),
            "linux-non-utf8-ok"
        );
        assert!(
            verified_read.load(Ordering::SeqCst),
            "server must observe successful read_file from non-UTF-8 workspace"
        );
        server_task.abort();
    }
}

#[cfg(unix)]
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn harness_binary_native_mode_streams_raw_bytes_exit_codes_and_gateway_errors() {
    use bytes::Bytes;
    use futures_util::stream::poll_fn;
    use http_body_util::StreamBody;
    use hyper::{
        Request, Response, StatusCode,
        body::{Frame, Incoming},
        service::service_fn,
    };
    use hyper_util::rt::{TokioExecutor, TokioIo};
    use std::time::Duration;
    use symbiotic_harness::{
        NATIVE_GATEWAY_ERROR_EXIT_CODE, encode_ndjson_line,
        ndjson::NdjsonReader,
        protocol::{ClientFrame, MAX_NDJSON_FRAME_BYTES, Mode, ServerFrame},
    };
    use tokio::{net::UnixListener, sync::mpsc};

    let dir = tempfile::tempdir().unwrap();
    let sock = dir.path().join("native.sock");
    let listener = UnixListener::bind(&sock).unwrap();

    let expected_stdout: Vec<u8> = vec![0x00, 0xff, 0xfe, 0x80, b'o', b'u', b't', 0x00, 0xc3];
    let expected_stderr: Vec<u8> = vec![0x80, 0x00, b'e', b'r', b'r', 0xff];
    let srv_stdout = expected_stdout.clone();
    let srv_stderr = expected_stderr.clone();

    let server_task = tokio::spawn(async move {
        loop {
            let Ok((stream, _)) = listener.accept().await else {
                break;
            };
            let out_bytes = srv_stdout.clone();
            let err_bytes = srv_stderr.clone();
            tokio::spawn(async move {
                let io = TokioIo::new(stream);
                let svc = service_fn(move |req: Request<Incoming>| {
                    let out_bytes = out_bytes.clone();
                    let err_bytes = err_bytes.clone();
                    async move {
                        let (tx, mut rx) = mpsc::channel::<Bytes>(16);
                        let mut reader = NdjsonReader::new(req.into_body(), MAX_NDJSON_FRAME_BYTES);
                        let mut status = StatusCode::OK;
                        let mut err_header: Option<&'static str> = None;

                        if let Some(line) = reader.next_line().await.ok().flatten() {
                            let frame: ClientFrame = serde_json::from_str(&line).unwrap();
                            let ClientFrame::Invoke(invoke) = frame else {
                                panic!("expected ClientFrame::Invoke, got {frame:?}");
                            };
                            assert_eq!(invoke.mode, Mode::Native);

                            if invoke.prompt == "http-refusal" {
                                status = StatusCode::SERVICE_UNAVAILABLE;
                                err_header = Some("gateway_stopping");
                                drop(tx);
                            } else {
                                tokio::spawn(async move {
                                    let send = |f: ServerFrame| encode_ndjson_line(&f).unwrap();
                                    match invoke.prompt.as_str() {
                                        "binary-ok" => {
                                            let _ = tx
                                                .send(send(ServerFrame::Started {
                                                    run_id: "r-bin".into(),
                                                    family: "agy".into(),
                                                    account_id: "a1".into(),
                                                    driver: "agy-native".into(),
                                                }))
                                                .await;
                                            let _ = tx
                                                .send(send(ServerFrame::Stdout {
                                                    data: out_bytes[..4].to_vec(),
                                                }))
                                                .await;
                                            let _ = tx
                                                .send(send(ServerFrame::Stderr {
                                                    data: err_bytes[..3].to_vec(),
                                                }))
                                                .await;
                                            let _ = tx
                                                .send(send(ServerFrame::Stdout {
                                                    data: out_bytes[4..].to_vec(),
                                                }))
                                                .await;
                                            let _ = tx
                                                .send(send(ServerFrame::Stderr {
                                                    data: err_bytes[3..].to_vec(),
                                                }))
                                                .await;
                                            let _ = tx
                                                .send(send(ServerFrame::Exit {
                                                    code: Some(0),
                                                    signal: None,
                                                }))
                                                .await;
                                        }
                                        "exit-1" => {
                                            let _ = tx
                                                .send(send(ServerFrame::Started {
                                                    run_id: "r-1".into(),
                                                    family: "agy".into(),
                                                    account_id: "a1".into(),
                                                    driver: "agy-native".into(),
                                                }))
                                                .await;
                                            let _ = tx
                                                .send(send(ServerFrame::Exit {
                                                    code: Some(1),
                                                    signal: None,
                                                }))
                                                .await;
                                        }
                                        "exit-42" => {
                                            let _ = tx
                                                .send(send(ServerFrame::Started {
                                                    run_id: "r-42".into(),
                                                    family: "agy".into(),
                                                    account_id: "a1".into(),
                                                    driver: "agy-native".into(),
                                                }))
                                                .await;
                                            let _ = tx
                                                .send(send(ServerFrame::Exit {
                                                    code: Some(42),
                                                    signal: None,
                                                }))
                                                .await;
                                        }
                                        "signal-9" => {
                                            let _ = tx
                                                .send(send(ServerFrame::Started {
                                                    run_id: "r-sig".into(),
                                                    family: "agy".into(),
                                                    account_id: "a1".into(),
                                                    driver: "agy-native".into(),
                                                }))
                                                .await;
                                            let _ = tx
                                                .send(send(ServerFrame::Exit {
                                                    code: None,
                                                    signal: Some(9),
                                                }))
                                                .await;
                                        }
                                        "gateway-err" => {
                                            let _ = tx
                                                .send(send(ServerFrame::Error {
                                                    code: "account_unavailable".into(),
                                                    message: "all accounts busy".into(),
                                                }))
                                                .await;
                                        }
                                        other => panic!("unexpected prompt {other}"),
                                    }
                                });
                            }
                        } else {
                            status = StatusCode::BAD_REQUEST;
                            drop(tx);
                        }

                        let body =
                            poll_fn(move |cx| match rx.poll_recv(cx) {
                                std::task::Poll::Ready(Some(b)) => std::task::Poll::Ready(Some(
                                    Ok::<_, std::io::Error>(Frame::data(b)),
                                )),
                                std::task::Poll::Ready(None) => std::task::Poll::Ready(None),
                                std::task::Poll::Pending => std::task::Poll::Pending,
                            });
                        let mut resp = Response::new(StreamBody::new(body));
                        *resp.status_mut() = status;
                        if let Some(reason) = err_header {
                            resp.headers_mut().insert(
                                symbiotic_harness::protocol::ERROR,
                                hyper::header::HeaderValue::from_static(reason),
                            );
                        }
                        Ok::<_, hyper::Error>(resp)
                    }
                });
                let _ = hyper::server::conn::http2::Builder::new(TokioExecutor::new())
                    .serve_connection(io, svc)
                    .await;
            });
        }
    });

    let bin = env!("CARGO_BIN_EXE_symbiotic-harness");
    let run_native = |prompt: &str, extra: &[&str]| {
        let mut cmd = tokio::process::Command::new(bin);
        cmd.args([
            "run",
            "--socket",
            sock.to_str().unwrap(),
            "--family",
            "agy",
            "--mode",
            "native",
            "--prompt",
            prompt,
        ]);
        cmd.args(extra);
        async move {
            tokio::time::timeout(Duration::from_secs(10), cmd.output())
                .await
                .expect("symbiotic-harness native run timed out")
                .unwrap()
        }
    };

    // 1. Raw stdout/stderr with invalid UTF-8, NUL bytes, no final newline; nothing added to stdout.
    let out_bin = run_native("binary-ok", &[]).await;
    assert_eq!(out_bin.status.code(), Some(0));
    assert_eq!(out_bin.stdout, expected_stdout);
    assert_eq!(out_bin.stderr, expected_stderr);

    // 2. Non-zero exit codes 1 and 42 arrive unchanged with empty stdout/stderr.
    let out_1 = run_native("exit-1", &[]).await;
    assert_eq!(out_1.status.code(), Some(1));
    assert!(out_1.stdout.is_empty());
    assert!(out_1.stderr.is_empty());

    let out_42 = run_native("exit-42", &[]).await;
    assert_eq!(out_42.status.code(), Some(42));
    assert!(out_42.stdout.is_empty());
    assert!(out_42.stderr.is_empty());

    // 3. Signal termination maps to 128 + signal (128 + 9 = 137).
    let out_sig = run_native("signal-9", &[]).await;
    assert_eq!(out_sig.status.code(), Some(128 + 9));
    assert!(out_sig.stdout.is_empty());
    assert!(out_sig.stderr.is_empty());

    // 4. Gateway error before program starts goes to stderr, adds nothing to stdout, pins exit 125.
    let out_err = run_native("gateway-err", &[]).await;
    assert_eq!(
        out_err.status.code(),
        Some(i32::from(NATIVE_GATEWAY_ERROR_EXIT_CODE))
    );
    assert!(out_err.stdout.is_empty());
    let stderr_err = String::from_utf8_lossy(&out_err.stderr);
    assert!(
        stderr_err.contains("account_unavailable"),
        "expected gateway error on stderr, got: {stderr_err}"
    );

    // 5. HTTP-level pre-start refusal also goes to stderr and pins exit 125.
    let out_http = run_native("http-refusal", &[]).await;
    assert_eq!(
        out_http.status.code(),
        Some(i32::from(NATIVE_GATEWAY_ERROR_EXIT_CODE))
    );
    assert!(out_http.stdout.is_empty());
    let stderr_http = String::from_utf8_lossy(&out_http.stderr);
    assert!(
        stderr_http.contains("gateway_stopping"),
        "expected HTTP refusal on stderr, got: {stderr_http}"
    );

    // 6. --json is rejected in native mode with empty stdout and pinned exit 125.
    let out_json = run_native("binary-ok", &["--json"]).await;
    assert_eq!(
        out_json.status.code(),
        Some(i32::from(NATIVE_GATEWAY_ERROR_EXIT_CODE))
    );
    assert!(out_json.stdout.is_empty());
    assert!(
        String::from_utf8_lossy(&out_json.stderr).contains("takes neither --json"),
        "expected --json rejection on stderr"
    );

    server_task.abort();
}
