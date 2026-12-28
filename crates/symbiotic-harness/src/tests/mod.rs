mod tool_validation;
mod workspace_io;

use super::*;
use std::time::Duration;

async fn command_call(server: &WorkerMcpServer, name: &str, args: Value) -> String {
    let (_, body) = server
        .handle_rpc(&json!({
            "jsonrpc":"2.0", "id":1, "method":"tools/call",
            "params":{"name":name,"arguments":args}
        }))
        .await;
    assert_eq!(body["result"]["isError"], false, "{body}");
    let text = body["result"]["content"][0]["text"].as_str().unwrap();
    assert!(text.len() <= 10_000);
    text.to_owned()
}

fn output(answer: &str) -> &str {
    answer
        .split_once(
            "--- output ---
",
        )
        .unwrap()
        .1
}

fn next_call(answer: &str) -> Value {
    let args = answer
        .lines()
        .find_map(|line| line.strip_prefix("next: read_command "))
        .unwrap();
    serde_json::from_str(args).unwrap()
}

#[tokio::test]
async fn run_command_scrubs_inherited_secrets_and_stop_kills_process_group() {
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

    let mut fifo = start_with_fifo(&srv, dir.path()).await;
    let stopped = command_call(&srv, "stop_command", json!({"command_id":"c2"})).await;
    assert!(stopped.contains("state: stopped\n"));
    assert_eq!(output(&stopped), "ready");
    assert_eq!(fifo.read(&mut [0]).unwrap(), 0, "child still holds FIFO");
}

async fn start_with_fifo(server: &WorkerMcpServer, root: &Path) -> fs::File {
    use std::os::unix::fs::OpenOptionsExt;
    let gate = std::ffi::CString::new(root.join("gate").as_os_str().as_encoded_bytes()).unwrap();
    assert_eq!(unsafe { libc::mkfifo(gate.as_ptr(), 0o600) }, 0);
    let path = root.join("alive.fifo");
    let c_fifo = std::ffi::CString::new(path.as_os_str().as_encoded_bytes()).unwrap();
    assert_eq!(unsafe { libc::mkfifo(c_fifo.as_ptr(), 0o600) }, 0);
    let mut fifo = fs::OpenOptions::new()
        .read(true)
        .custom_flags(libc::O_NONBLOCK)
        .open(path)
        .unwrap();
    let answer = command_call(
        server,
        "run_command",
        json!({
            "command":"(exec 3>alive.fifo; printf ready; printf R >&3; read line < gate) & wait",
            "wait_secs":0
        }),
    )
    .await;
    assert!(answer.contains("state: running\n"));
    tokio::time::timeout(Duration::from_secs(3), async {
        loop {
            let mut byte = [0];
            match fifo.read(&mut byte) {
                Ok(1) => {
                    assert_eq!(byte, [b'R']);
                    break;
                }
                Ok(0) => {}
                Err(err) if err.kind() == std::io::ErrorKind::WouldBlock => {}
                other => panic!("unexpected FIFO read: {other:?}"),
            }
            tokio::task::yield_now().await;
        }
    })
    .await
    .unwrap();
    fifo
}

#[tokio::test]
async fn ending_session_or_dropping_last_server_closes_descendant_fifo() {
    for end_session in [true, false] {
        let dir = tempfile::tempdir().unwrap();
        let server = WorkerMcpServer::with_shell(WorkspaceJail::new(dir.path()).unwrap(), true);
        let mut fifo = start_with_fifo(&server, dir.path()).await;
        let other = server.clone();
        drop(server);
        assert_eq!(
            fifo.read(&mut [0]).unwrap_err().kind(),
            std::io::ErrorKind::WouldBlock
        );
        if end_session {
            let (tx, _rx) = mpsc::channel(1);
            ToolAnswers::new(other.clone(), tx).stop().await;
            assert_eq!(fifo.read(&mut [0]).unwrap(), 0);
        } else {
            drop(other);
            tokio::time::timeout(Duration::from_secs(3), async {
                while let Err(err) = fifo.read(&mut [0]) {
                    assert_eq!(err.kind(), std::io::ErrorKind::WouldBlock);
                    tokio::task::yield_now().await;
                }
            })
            .await
            .unwrap();
        }
    }
}

#[tokio::test]
async fn command_over_output_limit_stops_and_keeps_output() {
    let dir = tempfile::tempdir().unwrap();
    let srv =
        WorkerMcpServer::with_output_limit(WorkspaceJail::new(dir.path()).unwrap(), true, 4096);
    let gate =
        std::ffi::CString::new(dir.path().join("gate").as_os_str().as_encoded_bytes()).unwrap();
    assert_eq!(unsafe { libc::mkfifo(gate.as_ptr(), 0o600) }, 0);
    // The second command ends by itself before the worker has read all of its output.
    for command in ["printf '%04097d' 0; read line < gate", "printf '%04097d' 0"] {
        let answer = command_call(
            &srv,
            "run_command",
            json!({"command":command,"wait_secs":3}),
        )
        .await;
        assert!(answer.contains("state: output_limit_reached\n"), "{answer}");
        assert_eq!(output(&answer), "0".repeat(4096));
    }
}

#[tokio::test]
async fn command_cannot_overwrite_its_earlier_output() {
    let dir = tempfile::tempdir().unwrap();
    let srv = WorkerMcpServer::with_shell(WorkspaceJail::new(dir.path()).unwrap(), true);
    let command = "printf 1; printf 2 > /dev/stderr; printf 3 | tee /dev/stderr; printf 4";
    let answer = command_call(&srv, "run_command", json!({"command":command})).await;
    assert_eq!(output(&answer), "12334");
}

#[tokio::test]
async fn only_the_last_sixteen_commands_are_readable() {
    let dir = tempfile::tempdir().unwrap();
    let srv = WorkerMcpServer::with_shell(WorkspaceJail::new(dir.path()).unwrap(), true);
    for i in 1..=17 {
        let answer = command_call(
            &srv,
            "run_command",
            json!({"command":format!("printf {i}")}),
        )
        .await;
        assert!(answer.starts_with(&format!("command_id: c{i}\n")));
        assert!(!answer.contains("next:"));
    }
    assert_eq!(
        output(&command_call(&srv, "read_command", json!({"command_id":"c2"})).await),
        "2"
    );
    for id in ["c1", "c18"] {
        let (_, body) = srv
            .handle_rpc(&json!({"jsonrpc":"2.0","id":1,"method":"tools/call",
            "params":{"name":"read_command","arguments":{"command_id":id}}}))
            .await;
        assert_eq!(body["result"]["isError"], true);
        let error = body["result"]["content"][0]["text"].as_str().unwrap();
        assert!(error.contains("command_unknown") && error.contains("16"));
    }
}
