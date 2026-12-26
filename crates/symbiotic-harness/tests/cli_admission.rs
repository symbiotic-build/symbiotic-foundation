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
                                "wait_secs": 0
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
#[tokio::test]
async fn native_review_advertises_and_calls_read_only_tools() {
    use serde_json::json;
    use symbiotic_harness::protocol::ServerFrame::{Exit, McpRequest};
    let dir = tempfile::tempdir().unwrap();
    let socket = dir.path().join("review.sock");
    let workspace = dir.path().join("repo");
    let inputs = dir.path().join("inputs");
    std::fs::create_dir(&workspace).unwrap();
    std::fs::create_dir(&inputs).unwrap();
    let note = inputs.canonicalize().unwrap().join("note");
    std::fs::write(&note, "review").unwrap();
    let config = inputs.join("agy-mcp.json");
    let script = r#"
        set -eu
        read -r init
        echo '{"jsonrpc":"2.0","id":1,"result":{}}'
        read -r notification
        read -r list
        echo '{"jsonrpc":"2.0","id":2,"result":{"tools":[{"name":"lookup","inputSchema":{}}]}}'
        read -r call
        echo 'server diagnostics' >&2
        echo '{"jsonrpc":"2.0","id":3,"result":{"content":[{"type":"text","text":"found"}]}}'
        read -r stop
    "#;
    std::fs::write(
        &config,
        json!({"mcpServers":{"fathom":{
            "type":"stdio","command":"/bin/sh","args":["-c",script]
        }}})
        .to_string(),
    )
    .unwrap();
    let request = |name: &str, arguments| McpRequest {
        id: name.into(),
        body: json!({"jsonrpc":"2.0","id":name,"method":"tools/call","params":{"name":name,"arguments":arguments}}),
    };
    let frames = vec![
        request("read_file", json!({"path":note})),
        request("write_file", json!({"path":"new","content":"bad"})),
        request("lookup", json!({})),
        Exit {
            code: Some(0),
            signal: None,
        },
    ];
    let listener = tokio::net::UnixListener::bind(&socket).unwrap();
    let gateway = tokio::spawn(answer_one_call(
        listener,
        frames,
        Some(&[
            "read_file",
            "list_dir",
            "search_files",
            "read_page",
            "lookup",
        ]),
    ));
    let mut program = tokio::process::Command::new(env!("CARGO_BIN_EXE_symbiotic-harness"));
    program
        .args(["run", "--mode", "native", "--socket"])
        .arg(&socket)
        .arg("--workspace")
        .arg(&workspace)
        .args(["--read-only", "--read-dir"])
        .arg(&inputs)
        .arg("--mcp-config")
        .arg(&config)
        .args([
            "--family",
            "agy",
            "--model",
            "fixture",
            "--timeout-secs",
            "10",
            "--system-prompt-append",
            "review",
            "--prompt",
            "inspect",
        ]);
    let output = tokio::time::timeout(std::time::Duration::from_secs(10), program.output())
        .await
        .unwrap()
        .unwrap();
    assert!(output.status.success(), "{:?}", output.stderr);
    assert!(output.stdout.is_empty() && output.stderr.is_empty());
    let answers = gateway.await.unwrap();
    let texts: Vec<_> = answers
        .iter()
        .map(|answer| &answer["body"]["result"]["content"][0]["text"])
        .collect();
    assert_eq!(texts, ["review", "read_only", "found"]);
    assert!(!workspace.join("new").exists());
}

#[test]
fn read_only_rejects_shell_before_connecting() {
    let dir = tempfile::tempdir().unwrap();
    let output = Command::new(env!("CARGO_BIN_EXE_symbiotic-harness"))
        .args(["run", "--mode", "native", "--socket"])
        .arg(dir.path().join("missing"))
        .arg("--workspace")
        .arg(dir.path())
        .args([
            "--read-only",
            "--allow-shell",
            "--family",
            "agy",
            "--prompt",
            "review",
        ])
        .output()
        .unwrap();
    assert_eq!(output.status.code(), Some(125));
    assert!(
        String::from_utf8(output.stderr)
            .unwrap()
            .contains("invalid_input:--read-only conflicts with --allow-shell")
    );
}

#[cfg(unix)]
#[tokio::test]
async fn sigterm_during_discovery_closes_server_group_fifo() {
    use tokio::io::AsyncReadExt;
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("alive");
    for path in [&path, &dir.path().join("gate")] {
        let fifo = std::ffi::CString::new(path.as_os_str().as_encoded_bytes()).unwrap();
        // SAFETY: the path is a live NUL-terminated string.
        assert_eq!(unsafe { libc::mkfifo(fifo.as_ptr(), 0o600) }, 0);
    }
    let mut reader = tokio::net::unix::pipe::OpenOptions::new()
        .open_receiver(&path)
        .unwrap();
    // Keep the FIFO open until the server's child takes over.
    let starter = tokio::net::unix::pipe::OpenOptions::new()
        .open_sender(&path)
        .unwrap();
    let config = dir.path().join("config.json");
    std::fs::write(&config,serde_json::json!({"mcpServers":{"fixture":{
        "command":"/bin/sh","args":["-c","read init; exec 3>alive; (printf R >&3; read x <gate) & wait"]
    }}}).to_string()).unwrap();
    let child = tokio::process::Command::new(env!("CARGO_BIN_EXE_symbiotic-harness"))
        .args(["run", "--mode", "native", "--socket"])
        .arg(dir.path().join("missing"))
        .arg("--workspace")
        .arg(dir.path())
        .arg("--mcp-config")
        .arg(config)
        .args(["--read-only", "--family", "agy", "--prompt", "review"])
        .stderr(std::process::Stdio::piped())
        .kill_on_drop(true)
        .spawn()
        .unwrap();
    tokio::time::timeout(std::time::Duration::from_secs(5), async {
        let mut byte = [0];
        reader.read_exact(&mut byte).await.unwrap();
        assert_eq!(byte, *b"R");
        drop(starter);
        let pid = i32::try_from(child.id().unwrap()).unwrap();
        // SAFETY: the harness is our unreaped child.
        assert_eq!(unsafe { libc::kill(pid, libc::SIGTERM) }, 0);
        let output = child.wait_with_output().await.unwrap();
        assert_eq!(output.status.code(), Some(125));
        assert!(
            String::from_utf8(output.stderr)
                .unwrap()
                .contains("cancelled")
        );
        assert_eq!(reader.read(&mut byte).await.unwrap(), 0);
    })
    .await
    .unwrap();
}

/// A gateway that answers every call with the same frames, or refuses it with a reason when there are none. It
/// sends the final frame only after the caller has answered each tool request, and returns those answers.
#[cfg(unix)]
async fn answer_one_call(
    listener: tokio::net::UnixListener,
    frames: Vec<symbiotic_harness::protocol::ServerFrame>,
    expected_tools: Option<&'static [&'static str]>,
) -> Vec<serde_json::Value> {
    use hyper::{Response, body::Frame, service::service_fn};
    use hyper_util::rt::{TokioExecutor, TokioIo};
    use symbiotic_harness::{encode_ndjson_line, ndjson::NdjsonReader, protocol};

    let (answered, mut answers) = tokio::sync::mpsc::unbounded_channel();
    let (stream, _) = listener.accept().await.unwrap();
    let service = service_fn(move |request: hyper::Request<hyper::body::Incoming>| {
        let (frames, answered) = (frames.clone(), answered.clone());
        async move {
            let mut reader =
                NdjsonReader::new(request.into_body(), protocol::MAX_NDJSON_FRAME_BYTES);
            let invoke = reader.next_line().await.unwrap().unwrap();
            assert!(invoke.contains(r#""mode":"native""#), "{invoke}");
            if let Some(names) = expected_tools {
                let invoke: serde_json::Value = serde_json::from_str(&invoke).unwrap();
                assert_eq!(invoke["mcp_tools"], serde_json::json!(names));
            }
            let mut response = Response::builder();
            if frames.is_empty() {
                response = response
                    .status(503)
                    .header(protocol::ERROR, "gateway_stopping");
            }
            let (tx, mut rx) = tokio::sync::mpsc::channel(16);
            tokio::spawn(async move {
                for frame in frames {
                    let is_request = matches!(frame, protocol::ServerFrame::McpRequest { .. });
                    let _ = tx.send(encode_ndjson_line(&frame).unwrap()).await;
                    if is_request && let Ok(Some(line)) = reader.next_line().await {
                        let _ = answered.send(serde_json::from_str(&line).unwrap());
                    }
                }
            });
            let body = futures_util::stream::poll_fn(move |cx| {
                rx.poll_recv(cx)
                    .map(|line| line.map(|line| Ok::<_, std::io::Error>(Frame::data(line))))
            });
            Ok::<_, hyper::Error>(
                response
                    .body(http_body_util::StreamBody::new(body))
                    .unwrap(),
            )
        }
    });
    let _ = hyper::server::conn::http2::Builder::new(TokioExecutor::new())
        .serve_connection(TokioIo::new(stream), service)
        .await;
    let mut seen = Vec::new();
    while let Ok(answer) = answers.try_recv() {
        seen.push(answer);
    }
    seen
}

/// Run the program in native mode against `answer_one_call`.
#[cfg(unix)]
async fn run_native(
    frames: Vec<symbiotic_harness::protocol::ServerFrame>,
    extra: &[&str],
) -> (std::process::Output, Vec<serde_json::Value>) {
    let dir = tempfile::tempdir().unwrap();
    let socket = dir.path().join("native.sock");
    let listener = tokio::net::UnixListener::bind(&socket).unwrap();
    let server = tokio::spawn(answer_one_call(listener, frames, None));
    let mut program = tokio::process::Command::new(env!("CARGO_BIN_EXE_symbiotic-harness"));
    program.arg("run").arg("--socket").arg(&socket);
    program.args(["--family", "agy", "--mode", "native", "--prompt", "hi"]);
    let limit = std::time::Duration::from_secs(10);
    let output = tokio::time::timeout(limit, program.args(extra).output())
        .await
        .expect("the program did not end")
        .unwrap();
    // This ends a server that the program never called.
    let _ = tokio::net::UnixStream::connect(&socket).await;
    (output, server.await.unwrap())
}

#[cfg(unix)]
#[tokio::test]
async fn native_mode_passes_on_output_and_exit_code_and_keeps_its_own_errors_apart() {
    use symbiotic_harness::protocol::ServerFrame::{Error, Exit, Stderr, Stdout};

    let exit = |code, signal| Exit { code, signal };
    let raw = vec![
        Stdout {
            data: vec![0, 0xff, 0xfe, b'o'],
        },
        Stderr {
            data: vec![0x80, 0, b'e'],
        },
        Stdout {
            data: vec![b'u', 0, 0xc3],
        },
        Stderr { data: vec![0xff] },
        exit(Some(0), None),
    ];
    let busy = Error {
        code: "account_unavailable".into(),
        message: "all accounts busy".into(),
    };
    let own = i32::from(symbiotic_harness::NATIVE_GATEWAY_ERROR_EXIT_CODE);
    // The frames, more switches, and the program's exit code, output and error text.
    type Case<'a> = (
        Vec<symbiotic_harness::protocol::ServerFrame>,
        &'a [&'a str],
        i32,
        &'a [u8],
        &'a [u8],
    );
    let cases: [Case; 7] = [
        (
            raw.clone(),
            &[],
            0,
            &[0, 0xff, 0xfe, b'o', b'u', 0, 0xc3],
            &[0x80, 0, b'e', 0xff],
        ),
        (vec![exit(Some(42), None)], &[], 42, b"", b""),
        (vec![exit(None, Some(9))], &[], 128 + 9, b"", b""),
        (vec![busy], &[], own, b"", b"account_unavailable"),
        (vec![], &[], own, b"", b"gateway_stopping"),
        (
            raw.clone(),
            &["--json"],
            own,
            b"",
            b"native mode takes no --json",
        ),
        (
            raw,
            &["--allow-shell"],
            own,
            b"",
            b"--allow-shell requires --workspace",
        ),
    ];
    for (frames, extra, code, stdout, stderr) in cases {
        let (output, _) = run_native(frames, extra).await;
        let text = String::from_utf8_lossy(&output.stderr);
        assert_eq!(output.status.code(), Some(code), "{text}");
        assert_eq!(output.stdout, stdout, "{text}");
        if code == own {
            assert!(
                text.contains(std::str::from_utf8(stderr).unwrap()),
                "{text}"
            );
        } else {
            assert_eq!(output.stderr, stderr);
        }
    }
}

#[cfg(unix)]
#[tokio::test]
async fn native_mode_answers_tool_requests_from_the_workspace() {
    use symbiotic_harness::protocol::ServerFrame::{Exit, McpRequest};

    let workspace = tempfile::tempdir().unwrap();
    std::fs::write(workspace.path().join("note.txt"), "marker 7391").unwrap();
    let folder = workspace.path().to_str().unwrap();
    let request = |tool: &str, arguments: serde_json::Value| McpRequest {
        id: tool.into(),
        body: serde_json::json!({
            "jsonrpc": "2.0", "id": tool, "method": "tools/call",
            "params": { "name": tool, "arguments": arguments }
        }),
    };
    let frames = vec![
        request("read_file", serde_json::json!({ "path": "note.txt" })),
        request(
            "run_command",
            serde_json::json!({ "command": "cat note.txt" }),
        ),
        Exit {
            code: Some(0),
            signal: None,
        },
    ];
    for (extra, commands_run) in [
        (vec!["--workspace", folder], false),
        (vec!["--workspace", folder, "--allow-shell"], true),
    ] {
        let (output, answers) = run_native(frames.clone(), &extra).await;
        assert_eq!(output.status.code(), Some(0));
        assert!(output.stdout.is_empty() && output.stderr.is_empty());
        let texts: Vec<String> = answers.iter().map(ToString::to_string).collect();
        assert_eq!(texts.len(), 2);
        assert!(texts[0].contains("marker 7391"), "{}", texts[0]);
        assert_eq!(
            texts[1].contains("marker 7391"),
            commands_run,
            "{}",
            texts[1]
        );
    }
}
