mod tool_validation;
mod workspace_io;

use super::*;

#[tokio::test]
async fn run_command_scrubs_inherited_secrets_and_kills_process_group_on_timeout() {
    let exe = std::env::current_exe().unwrap();
    let out = tokio::time::timeout(
        Duration::from_secs(15),
        tokio::process::Command::new(exe)
            .arg("--exact")
            .arg("tests::scrub_and_pgroup_child_entrypoint")
            .arg("--nocapture")
            .env("SYMBIOTIC_HARNESS_CHILD_CHECK", "1")
            .env("OPENAI_API_KEY", "sentinel_leak_openai")
            .env("ANTHROPIC_API_KEY", "sentinel_leak_anthropic")
            .env("SYMBIOTIC_VAULT_KEY", "sentinel_leak_vault")
            .output(),
    )
    .await
    .expect("child process timed out after 15s")
    .unwrap();
    assert!(
        out.status.success(),
        "child test failed: {}",
        String::from_utf8_lossy(&out.stderr)
    );
}

#[tokio::test]
async fn scrub_and_pgroup_child_entrypoint() {
    if std::env::var_os("SYMBIOTIC_HARNESS_CHILD_CHECK").is_none() {
        return;
    }
    let dir = tempfile::tempdir().unwrap();
    let srv = WorkerMcpServer::with_shell(WorkspaceJail::new(dir.path()).unwrap(), true);
    let resp = srv
        .handle_rpc(&json!({
            "jsonrpc": "2.0", "id": 1, "method": "tools/call",
            "params": {"name": "run_command", "arguments": {"command": "printf '%s:%s:%s' \"${OPENAI_API_KEY:-unset}\" \"${ANTHROPIC_API_KEY:-unset}\" \"${SYMBIOTIC_VAULT_KEY:-unset}\""}}
        }))
        .await;
    let text = resp.1["result"]["content"][0]["text"].as_str().unwrap();
    assert!(text.contains("unset:unset:unset"), "unexpected env: {text}");

    #[cfg(unix)]
    {
        use std::io::Read;
        use std::os::unix::fs::OpenOptionsExt;

        let fifo_path = dir.path().join("alive.fifo");
        let c_fifo = std::ffi::CString::new(fifo_path.as_os_str().as_encoded_bytes()).unwrap();
        assert_eq!(unsafe { libc::mkfifo(c_fifo.as_ptr(), 0o600) }, 0);
        let mut fifo_file = std::fs::OpenOptions::new()
            .read(true)
            .custom_flags(libc::O_NONBLOCK)
            .open(&fifo_path)
            .unwrap();

        let started = std::time::Instant::now();
        let timeout_rpc = json!({
            "jsonrpc": "2.0", "id": 2, "method": "tools/call",
            "params": {
                "name": "run_command",
                "arguments": {
                    "command": "( exec 3>alive.fifo; printf 'R' >&3; sleep 20 ) & wait",
                    "timeout_secs": 1
                }
            }
        });
        let mut rpc_fut = Box::pin(srv.handle_rpc(&timeout_rpc));
        let ready_deadline = tokio::time::Instant::now() + Duration::from_secs(5);
        let mut byte = [0u8; 1];
        loop {
            match fifo_file.read(&mut byte) {
                Ok(1) => {
                    assert_eq!(byte, [b'R']);
                    break;
                }
                Ok(0) => {}
                Ok(n) => panic!("unexpected byte count reading 1-byte FIFO readiness: {n}"),
                Err(err) if err.kind() == std::io::ErrorKind::WouldBlock => {}
                Err(err) => panic!("unexpected FIFO read error waiting for readiness: {err}"),
            }
            if tokio::time::Instant::now() >= ready_deadline {
                panic!("timed out waiting for child to signal readiness on alive.fifo");
            }
            tokio::select! {
                timed = &mut rpc_fut => {
                    panic!("run_command finished before child opened alive.fifo: {timed:?}");
                }
                _ = tokio::time::sleep(Duration::from_millis(10)) => {}
            }
        }

        let timed = tokio::time::timeout(Duration::from_secs(10), rpc_fut)
            .await
            .expect("run_command did not finish within 10s after readiness");
        assert_eq!(timed.1["result"]["isError"], json!(true));
        assert!(
            timed.1["result"]["content"][0]["text"]
                .as_str()
                .unwrap()
                .contains("command_timed_out")
        );
        assert!(started.elapsed() < Duration::from_secs(5));
        // Immediately on tool return (zero sleeps or PID polling), reading the FIFO yields
        // EOF (0 bytes), proving every descendant closed its inherited write FD before return.
        let mut eof_buf = [0u8; 1];
        assert_eq!(
            fifo_file.read(&mut eof_buf).unwrap(),
            0,
            "descendant write end of FIFO must already be closed at tool timeout return"
        );
    }
}
