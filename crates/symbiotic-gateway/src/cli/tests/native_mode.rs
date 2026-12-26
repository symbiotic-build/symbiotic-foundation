use super::*;

#[test]
fn an_agy_account_needs_a_program_and_takes_no_api_key() {
    let dir = tempfile::tempdir().unwrap();
    let accepted = |change: fn(&mut CliAccountConfig)| {
        let mut acc = test_account("a1", DriverKind::AgyNative);
        acc.binary = Some("/opt/agy".into());
        change(&mut acc);
        let cli = CliConfig {
            max_queue_wait_seconds: 0,
            socket_path: dir.path().join("cli.sock"),
            group_readable: false,
            max_connections: 16,
            runtime_root: dir.path().join("runtime"),
            egress_proxy: None,
            accounts: vec![acc],
        };
        base_gateway_config(dir.path(), cli)
            .validate_routes()
            .is_ok()
    };
    assert!(accepted(|_| ()));
    assert!(!accepted(
        |acc| acc.api_key_file = Some("/unused.key".into())
    ));
    assert!(!accepted(|acc| acc.binary = None));
    assert!(accepted(|acc| {
        acc.binary = None;
        acc.enabled = false;
    }));
}

#[tokio::test]
async fn cli_pool_routes_native_mode_exclusively_to_agy_native() {
    let dir = tempfile::tempdir().unwrap();
    let state_dir = dir.path().join("state");
    fs::create_dir_all(&state_dir).unwrap();
    fs::set_permissions(&state_dir, fs::Permissions::from_mode(0o700)).unwrap();

    let runtime = Runtime::open(RuntimeConfig {
        state_dir: Some(state_dir),
        ..RuntimeConfig::default()
    })
    .unwrap();

    let a_print = test_account("agy-print-1", DriverKind::AgyPrint);
    let a_native = test_account("agy-native-1", DriverKind::AgyNative);
    let cli_cfg = CliConfig {
        max_queue_wait_seconds: 0,
        socket_path: dir.path().join("cli.sock"),
        group_readable: false,
        max_connections: 16,
        runtime_root: dir.path().join("runtime"),
        egress_proxy: None,
        accounts: vec![a_print.clone(), a_native.clone()],
    };
    let gw_cfg = base_gateway_config(dir.path(), cli_cfg);
    let records = Records::open(&gw_cfg, Arc::new(chrono::Utc::now)).unwrap();

    let mixed_pool = CliPool::open(&[a_print.clone(), a_native.clone()], &runtime).unwrap();
    let native_lease = mixed_pool
        .acquire(&test_invoke("agy", Mode::Native), &records, None)
        .await
        .unwrap();
    assert_eq!(native_lease.account.driver, DriverKind::AgyNative);
    drop(native_lease);

    let stateless_lease = mixed_pool
        .acquire(&test_invoke("agy", Mode::Stateless), &records, None)
        .await
        .unwrap();
    assert_eq!(stateless_lease.account.driver, DriverKind::AgyPrint);
    drop(stateless_lease);

    let print_only = CliPool::open(&[a_print], &runtime).unwrap();
    let (code, _, _) = print_only
        .acquire(&test_invoke("agy", Mode::Native), &records, None)
        .await
        .err()
        .unwrap();
    assert_eq!(code, "unsupported_mode");

    let native_only = CliPool::open(&[a_native], &runtime).unwrap();
    let (code, _, _) = native_only
        .acquire(&test_invoke("agy", Mode::Stateless), &records, None)
        .await
        .err()
        .unwrap();
    assert_eq!(code, "unsupported_mode");
}

/// One call through the gateway: the exit status, the output and the error output, or the refusal.
async fn call(
    server: &queue::Server,
    prompt: &str,
    timeout_secs: u64,
    cancel: impl std::future::Future<Output = ()>,
) -> Result<(symbiotic_harness::NativeExitStatus, Vec<u8>, Vec<u8>), String> {
    let mut request = test_invoke("agy", Mode::Native);
    request.prompt = prompt.into();
    request.timeout_secs = Some(timeout_secs);
    let (mut out, mut err) = (Vec::new(), Vec::new());
    let exit = HarnessClient::invoke_native_until(
        &server.socket,
        None,
        request,
        None,
        &mut out,
        &mut err,
        cancel,
    )
    .await
    .map_err(|error| error.to_string())?;
    Ok((exit, out, err))
}

#[tokio::test]
async fn output_and_exit_code_reach_the_caller_unchanged() {
    let server = queue::serve(
        r#"case "$PROMPT" in
  bytes) cat "$LOG.out" & cat "$LOG.err" >&2; wait ;;
  exit) printf partial; exit 42 ;;
  signal) kill -KILL $$ ;;
esac"#,
        1,
        60,
        0,
    );
    // Zero bytes, invalid UTF-8 and no line end, more than one frame holds.
    let bytes = |factor: usize| -> Vec<u8> {
        (0..1_114_119)
            .map(|i| {
                if i % 5 < 2 {
                    [0, 0xff][i % 5]
                } else {
                    (i * factor) as u8
                }
            })
            .collect()
    };
    let (out, err) = (bytes(29), bytes(19));
    fs::write(server.path("log.out"), &out).unwrap();
    fs::write(server.path("log.err"), &err).unwrap();
    for (prompt, code, signal, stdout, stderr) in [
        ("bytes", Some(0), None, &out[..], &err[..]),
        ("exit", Some(42), None, b"partial", b""),
        ("signal", None, Some(libc::SIGKILL), b"", b""),
    ] {
        // The account has one place and a long cooldown, so a call that counts as failed stops the next one.
        let (exit, got_out, got_err) = call(&server, prompt, 15, std::future::pending())
            .await
            .unwrap();
        assert_eq!((exit.code, exit.signal), (code, signal), "{prompt}");
        assert_eq!(exit.driver, "agy-native");
        assert!(got_out == stdout && got_err == stderr, "{prompt}");
    }
    server.no_folder_is_left().await;
}

/// The caller cancels, or the time limit ends the call. Neither may leave a process behind.
#[tokio::test]
async fn an_ended_call_leaves_no_process_behind() {
    for (timeout_secs, cancelled, reason) in
        [(30, true, "cancelled"), (1, false, "invocation_timed_out")]
    {
        let server = queue::serve("sleep 30 & echo $! > \"$LOG\"; wait", 1, 60, 0);
        let log = server.path("log");
        let child = || fs::read_to_string(&log).ok()?.trim().parse::<i32>().ok();
        let started = queue::until("the program starts a child", || child().is_some());
        let cancel = async {
            started.await;
            if !cancelled {
                std::future::pending::<()>().await;
            }
        };
        let error = call(&server, "slow", timeout_secs, cancel)
            .await
            .unwrap_err();
        assert!(error.contains(reason), "{error}");
        let child = child().expect("the program wrote the id of its child");
        // SAFETY: signal 0 only asks whether the process exists.
        queue::until("the child ends", || unsafe { libc::kill(child, 0) } == -1).await;
    }
}

/// The program finds the worker in its working folder, as `agy` does, and reads a file there. Its output still
/// reaches the caller unchanged.
#[tokio::test]
async fn a_native_call_uses_the_tools_of_the_worker() {
    let workspace = tempfile::tempdir().unwrap();
    let marker = uuid::Uuid::new_v4().to_string();
    fs::write(workspace.path().join("note.txt"), &marker).unwrap();
    fs::write(workspace.path().join("long.txt"), "x".repeat(20_000)).unwrap();
    let server = queue::serve(
        r#"python3 -I - <<'END'
import json, urllib.request
worker = json.load(open('.agents/mcp_config.json'))['mcpServers']['worker']
def read(path):
    call = {'jsonrpc': '2.0', 'id': path, 'method': 'tools/call', 'params': {'name': 'read_file', 'arguments': {'path': path}}}
    request = urllib.request.Request(worker['serverUrl'], json.dumps(call).encode(), {**worker['headers'], 'Content-Type': 'application/json'})
    return json.load(urllib.request.urlopen(request))['result']
print(json.dumps(sorted(worker['tools'])))
print(read('note.txt')['content'][0]['text'])
print(read('long.txt').get('isError'))
END"#,
        1,
        1,
        0,
    );
    let jail = symbiotic_harness::WorkspaceJail::new(workspace.path()).unwrap();
    let (mut out, mut err) = (Vec::new(), Vec::new());
    let exit = HarnessClient::invoke_native_until(
        &server.socket,
        None,
        test_invoke("agy", Mode::Native),
        Some(symbiotic_harness::WorkerMcpServer::new(jail)),
        &mut out,
        &mut err,
        std::future::pending(),
    )
    .await
    .unwrap();
    let mut names = symbiotic_harness::WorkerMcpServer::tool_names_for(false);
    names.sort();
    let out = String::from_utf8(out).unwrap();
    let (tools, answers) = out.split_once('\n').unwrap();
    assert_eq!(serde_json::from_str::<Vec<String>>(tools).unwrap(), names);
    assert_eq!(
        answers,
        format!("{marker}\nTrue\n"),
        "{}",
        String::from_utf8_lossy(&err)
    );
    assert_eq!(exit.code, Some(0));
}

#[tokio::test]
async fn a_prompt_that_agy_would_shorten_is_refused() {
    let server = queue::serve("true", 1, 1, 0);
    let longest = "x".repeat(160 * 1024);
    let (exit, ..) = call(&server, &longest, 15, std::future::pending())
        .await
        .unwrap();
    assert_eq!(exit.code, Some(0));
    let error = call(&server, &(longest + "x"), 15, std::future::pending())
        .await
        .unwrap_err();
    assert!(error.contains("invalid_input"), "{error}");
}
