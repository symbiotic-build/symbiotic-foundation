//! More calls than places: calls wait in the order of arrival instead of failing.
use super::*;
use std::path::PathBuf;

pub(super) struct Server {
    dir: tempfile::TempDir,
    pub(super) socket: PathBuf,
    _stop: tokio::sync::oneshot::Sender<()>,
}

/// A gateway with one `agy` account and a program that runs `script` (`$PROMPT` holds the prompt).
pub(super) fn serve(
    script: &str,
    places: usize,
    cooldown_secs: u64,
    max_queue_wait_seconds: u64,
) -> Server {
    let dir = tempfile::tempdir().unwrap();
    let program = dir.path().join("fake-agy.sh");
    let script = format!(
        "#!/bin/sh\nPROMPT=$(sed 's/.*\"content\":\"\\([^\"]*\\)\".*/\\1/')\nLOG=\"{}\"\n{script}\n",
        dir.path().join("log").display()
    );
    fs::write(&program, script).unwrap();
    make_program(&program);
    let sockets = dir.path().join("sock");
    fs::create_dir_all(&sockets).unwrap();
    fs::set_permissions(&sockets, fs::Permissions::from_mode(0o700)).unwrap();
    let mut account = test_account("agy-1", DriverKind::AgyNative);
    use_binary(&mut account, program);
    account.max_in_flight = places;
    account.cooldown_secs = cooldown_secs;
    let config = base_gateway_config(
        dir.path(),
        CliConfig {
            max_queue_wait_seconds,
            socket_path: sockets.join("harness.sock"),
            group_readable: false,
            max_connections: 32,
            max_exit_connections: default_max_exit_connections(),
            runtime_root: dir.path().join("runtime"),
            egress_proxy: None,
            accounts: vec![account],
        },
    );
    let socket = config.cli.as_ref().unwrap().socket_path.clone();
    let gateway = Gateway::open(config).unwrap();
    let listener = bind(&gateway).unwrap().unwrap();
    let (stop, stopped) = tokio::sync::oneshot::channel::<()>();
    tokio::spawn(async move {
        let end = async move {
            let _ = stopped.await;
            Ok(())
        };
        serve_until(gateway, listener, end, false).await
    });
    Server {
        dir,
        socket,
        _stop: stop,
    }
}

impl Server {
    pub(super) fn path(&self, name: &str) -> PathBuf {
        self.dir.path().join(name)
    }

    /// Each call has a folder with the worker's token. It must go when the call ends.
    pub(super) async fn no_folder_is_left(&self) {
        let runtime = self.path("runtime");
        until("the folders of the calls go", || {
            fs::read_dir(&runtime).unwrap().next().is_none()
        })
        .await;
    }
}

async fn call(socket: PathBuf, prompt: String) -> Result<i32, String> {
    let request = InvokeRequest {
        family: "agy".into(),
        model: None,
        mode: Mode::Native,
        prompt,
        system_prompt_append: None,
        json_schema: None,
        timeout_secs: Some(20),
        mcp_tools: vec![],
    };
    let (mut out, mut err) = (Vec::new(), Vec::new());
    HarnessClient::invoke_native(&socket, None, request, &mut out, &mut err)
        .await
        .map(|exit| exit.code.unwrap())
        .map_err(|error| error.to_string())
}

fn log(server: &Server) -> Vec<String> {
    let text = fs::read_to_string(server.path("log")).unwrap_or_default();
    text.lines().map(str::to_owned).collect()
}

pub(super) async fn until(what: &str, mut seen: impl FnMut() -> bool) {
    let end = std::time::Instant::now() + Duration::from_secs(10);
    while !seen() {
        assert!(std::time::Instant::now() < end, "timed out: {what}");
        tokio::time::sleep(Duration::from_millis(10)).await;
    }
}

#[tokio::test(flavor = "multi_thread")]
async fn more_calls_than_places_wait_and_all_succeed() {
    let server = serve(
        "echo \"start $PROMPT\" >> \"$LOG\"; sleep 0.3; echo \"end $PROMPT\" >> \"$LOG\"",
        2,
        60,
        30,
    );
    let calls: Vec<_> = (0..7)
        .map(|n| tokio::spawn(call(server.socket.clone(), format!("call-{n}"))))
        .collect();
    for running in calls {
        assert_eq!(running.await.unwrap(), Ok(0));
    }
    let (mut running, mut most, mut started) = (0, 0, 0);
    for line in log(&server) {
        if line.starts_with("start") {
            running += 1;
            started += 1;
        } else {
            running -= 1;
        }
        most = most.max(running);
    }
    assert_eq!((started, most), (7, 2));
}

#[tokio::test(flavor = "multi_thread")]
async fn waiting_calls_start_in_the_order_of_arrival() {
    let server = serve(
        "echo \"$PROMPT\" >> \"$LOG\"; [ \"$PROMPT\" = first ] && sleep 1; exit 0",
        1,
        60,
        30,
    );
    let mut calls = vec![tokio::spawn(call(server.socket.clone(), "first".into()))];
    until("the first call runs", || log(&server).len() == 1).await;
    for n in 0..4 {
        calls.push(tokio::spawn(call(server.socket.clone(), format!("w{n}"))));
        tokio::time::sleep(Duration::from_millis(100)).await;
    }
    for running in calls {
        assert_eq!(running.await.unwrap(), Ok(0));
    }
    assert_eq!(log(&server), ["first", "w0", "w1", "w2", "w3"]);
}

#[tokio::test(flavor = "multi_thread")]
async fn a_call_waits_for_the_end_of_a_cooldown() {
    let server = serve("echo \"$PROMPT\" >> \"$LOG\"; sleep 5", 1, 2, 30);
    // A call that hits its time limit puts the account on cooldown.
    let request = InvokeRequest {
        family: "agy".into(),
        model: None,
        mode: Mode::Native,
        prompt: "too slow".into(),
        system_prompt_append: None,
        json_schema: None,
        timeout_secs: Some(1),
        mcp_tools: vec![],
    };
    let error = HarnessClient::invoke_native(&server.socket, None, request, Vec::new(), Vec::new())
        .await
        .unwrap_err()
        .to_string();
    assert!(error.contains("invocation_timed_out"), "{error}");
    let started = std::time::Instant::now();
    assert_eq!(call(server.socket.clone(), "next".into()).await, Ok(0));
    assert!(started.elapsed() > Duration::from_secs(1));
}

#[tokio::test(flavor = "multi_thread")]
async fn a_call_whose_caller_left_never_starts() {
    let server = serve(
        "echo \"$PROMPT\" >> \"$LOG\"; [ \"$PROMPT\" = first ] && sleep 1; exit 0",
        1,
        60,
        30,
    );
    let first = tokio::spawn(call(server.socket.clone(), "first".into()));
    until("the first call runs", || log(&server).len() == 1).await;
    let left = tokio::spawn(call(server.socket.clone(), "left".into()));
    tokio::time::sleep(Duration::from_millis(200)).await;
    left.abort();
    assert_eq!(call(server.socket.clone(), "late".into()).await, Ok(0));
    assert_eq!(first.await.unwrap(), Ok(0));
    assert_eq!(log(&server), ["first", "late"]);
}

#[tokio::test(flavor = "multi_thread")]
async fn a_call_stops_waiting_at_the_time_limit() {
    let server = serve("echo \"$PROMPT\" >> \"$LOG\"; sleep 2", 1, 60, 1);
    let first = tokio::spawn(call(server.socket.clone(), "first".into()));
    until("the first call runs", || log(&server).len() == 1).await;
    let error = call(server.socket.clone(), "late".into())
        .await
        .unwrap_err();
    assert!(error.contains("queue_wait_timed_out"), "{error}");
    assert_eq!(first.await.unwrap(), Ok(0));
    assert_eq!(log(&server), ["first"]);
}

#[tokio::test]
async fn only_calls_for_the_same_accounts_share_a_line() {
    let accounts = [
        test_account("native", DriverKind::AgyNative),
        test_account("acp", DriverKind::AgyAcp),
    ];
    let state = tempfile::tempdir().unwrap();
    fs::set_permissions(state.path(), fs::Permissions::from_mode(0o700)).unwrap();
    let runtime = Runtime::open(RuntimeConfig {
        state_dir: Some(state.path().to_path_buf()),
        ..RuntimeConfig::default()
    })
    .unwrap();
    let pool = CliPool::open(&accounts, &runtime).unwrap();
    let native = pool.line(&test_invoke("agy", Mode::Native)).unwrap();
    let _next = native.lock().await;
    let same = pool.line(&test_invoke("agy", Mode::Native)).unwrap();
    assert!(same.try_lock().is_err());
    let other = pool.line(&test_invoke("agy", Mode::McpBridge)).unwrap();
    assert!(other.try_lock().is_ok());
    let nobody = pool.line(&test_invoke("claude", Mode::Native)).unwrap_err();
    assert_eq!(nobody.0, "family_not_configured");
}
