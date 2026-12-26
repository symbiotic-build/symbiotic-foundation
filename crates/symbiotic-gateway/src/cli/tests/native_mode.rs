use super::*;

#[test]
fn cli_config_rejects_api_key_file_for_agy_native() {
    let dir = tempfile::tempdir().unwrap();
    let mut acc = test_account("a1", DriverKind::AgyNative);
    acc.api_key_file = Some(dir.path().join("unused.key"));
    let cli = CliConfig {
        max_queue_wait_seconds: 0,
        socket_path: dir.path().join("cli.sock"),
        group_readable: false,
        max_connections: 16,
        runtime_root: dir.path().join("runtime"),
        egress_proxy: None,
        accounts: vec![acc],
    };
    assert!(
        base_gateway_config(dir.path(), cli)
            .validate_routes()
            .is_err()
    );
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

#[tokio::test]
async fn gateway_cli_native_mode_streams_binary_exit_codes_signal_usage_and_cancel() {
    let dir = tempfile::tempdir().unwrap();

    let len = 1024 * 1024 + 65_543;
    let mut expected_out = Vec::with_capacity(len);
    let mut expected_err = Vec::with_capacity(len);
    for i in 0..len {
        expected_out.push(match i % 6 {
            0 => 0x00,
            1 => 0xff,
            2 => 0xfe,
            3 => 0x80,
            _ => ((i * 29) & 0xff) as u8,
        });
        expected_err.push(match i % 5 {
            0 => 0xff,
            1 => 0x00,
            2 => 0xc2,
            _ => ((i * 19 + 3) & 0xff) as u8,
        });
    }
    *expected_out.last_mut().unwrap() = 0xfe;
    *expected_err.last_mut().unwrap() = 0x00;

    let bin_out_path = dir.path().join("out.bin");
    let bin_err_path = dir.path().join("err.bin");
    let valid_json_path = dir.path().join("valid.json");
    let broken_json_path = dir.path().join("broken.bin");
    let cancel_pid_path = dir.path().join("cancel.pid");

    let valid_json_bytes = br#"{"status":"SUCCESS","response":"ok","usage":{"input_tokens":15,"output_tokens":6,"thinking_tokens":2,"cache_read_tokens":4,"total_tokens":27}}"#;
    let broken_json_bytes = b"{\"usage\": {broken\x00\xff";

    fs::write(&bin_out_path, &expected_out).unwrap();
    fs::write(&bin_err_path, &expected_err).unwrap();
    fs::write(&valid_json_path, valid_json_bytes).unwrap();
    fs::write(&broken_json_path, broken_json_bytes).unwrap();

    let fake_agy = dir.path().join("fake-agy-native.sh");
    let script = format!(
        r#"#!/bin/sh
case "$*" in
  *binary-1mib*)
    cat "{bin_out}" &
    p1=$!
    cat "{bin_err}" >&2 &
    p2=$!
    wait "$p1" && wait "$p2"
    exit 0
    ;;
  *exit-1*)
    printf 'err-one' >&2
    exit 1
    ;;
  *exit-42*)
    printf 'out-42'
    exit 42
    ;;
  *kill-self*)
    kill -KILL $$
    ;;
  *valid-usage*)
    cat "{valid_json}"
    exit 0
    ;;
  *broken-usage*)
    cat "{broken_json}"
    exit 0
    ;;
  *slow-cancel*)
    sleep 30 &
    echo $! > "{cancel_pid}"
    wait
    ;;
esac
"#,
        bin_out = bin_out_path.display(),
        bin_err = bin_err_path.display(),
        valid_json = valid_json_path.display(),
        broken_json = broken_json_path.display(),
        cancel_pid = cancel_pid_path.display(),
    );
    fs::write(&fake_agy, script).unwrap();
    fs::set_permissions(&fake_agy, fs::Permissions::from_mode(0o755)).unwrap();

    let sock_dir = dir.path().join("sock");
    fs::create_dir_all(&sock_dir).unwrap();
    fs::set_permissions(&sock_dir, fs::Permissions::from_mode(0o700)).unwrap();

    let mut acc = test_account("agy-native-1", DriverKind::AgyNative);
    use_binary(&mut acc, fake_agy);
    acc.max_in_flight = 1;
    acc.cooldown_secs = 60;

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
    let sock = cfg.cli.as_ref().unwrap().socket_path.clone();
    let gateway = Gateway::open(cfg).unwrap();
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

    let pop_record = |gw: &Gateway| {
        let records = gw.cli_state().unwrap().records.clone();
        async move {
            records.outbox.flush().await.unwrap();
            let (seq, raw) = records
                .outbox
                .first()
                .await
                .unwrap()
                .expect("expected outbox record");
            records.outbox.delete(seq).await.unwrap();
            serde_json::from_str::<serde_json::Value>(&raw).unwrap()
        }
    };

    // 1. >1 MiB binary with invalid UTF-8, NUL bytes, no final newline on both streams.
    let mut got_out = Vec::new();
    let mut got_err = Vec::new();
    let st = HarnessClient::invoke_native(
        &sock,
        Some("native-bin"),
        InvokeRequest {
            family: "agy".into(),
            model: None,
            mode: Mode::Native,
            prompt: "binary-1mib".into(),
            system_prompt_append: None,
            json_schema: None,
            timeout_secs: Some(15),
            mcp_tools: vec![],
        },
        &mut got_out,
        &mut got_err,
    )
    .await
    .unwrap();
    assert_eq!(st.code, Some(0));
    assert_eq!(st.signal, None);
    assert_eq!(st.driver, "agy-native");
    assert_eq!(got_out, expected_out);
    assert_eq!(got_err, expected_err);
    let rec_bin = pop_record(&gateway).await;
    assert_eq!(rec_bin["status"], 200);
    assert!(rec_bin["usage"].is_null());

    // 2. Exit codes 1, 42, and signal kill all arrive as normal outcomes without triggering cooldown.
    let mut out_1 = Vec::new();
    let mut err_1 = Vec::new();
    let st1 = HarnessClient::invoke_native(
        &sock,
        Some("native-exit-1"),
        InvokeRequest {
            family: "agy".into(),
            model: None,
            mode: Mode::Native,
            prompt: "exit-1".into(),
            system_prompt_append: None,
            json_schema: None,
            timeout_secs: Some(10),
            mcp_tools: vec![],
        },
        &mut out_1,
        &mut err_1,
    )
    .await
    .unwrap();
    assert_eq!(st1.code, Some(1));
    assert_eq!(st1.signal, None);
    assert_eq!(st1.process_exit_code(), 1);
    assert!(out_1.is_empty());
    assert_eq!(err_1, b"err-one");
    let _ = pop_record(&gateway).await;

    let mut out_42 = Vec::new();
    let mut err_42 = Vec::new();
    let st42 = HarnessClient::invoke_native(
        &sock,
        Some("native-exit-42"),
        InvokeRequest {
            family: "agy".into(),
            model: None,
            mode: Mode::Native,
            prompt: "exit-42".into(),
            system_prompt_append: None,
            json_schema: None,
            timeout_secs: Some(10),
            mcp_tools: vec![],
        },
        &mut out_42,
        &mut err_42,
    )
    .await
    .unwrap();
    assert_eq!(st42.code, Some(42));
    assert_eq!(st42.signal, None);
    assert_eq!(st42.process_exit_code(), 42);
    assert_eq!(out_42, b"out-42");
    assert!(err_42.is_empty());
    let _ = pop_record(&gateway).await;

    let mut out_sig = Vec::new();
    let mut err_sig = Vec::new();
    let st_sig = HarnessClient::invoke_native(
        &sock,
        Some("native-sig"),
        InvokeRequest {
            family: "agy".into(),
            model: None,
            mode: Mode::Native,
            prompt: "kill-self".into(),
            system_prompt_append: None,
            json_schema: None,
            timeout_secs: Some(10),
            mcp_tools: vec![],
        },
        &mut out_sig,
        &mut err_sig,
    )
    .await
    .unwrap();
    assert_eq!(st_sig.code, None);
    assert_eq!(st_sig.signal, Some(libc::SIGKILL));
    assert_eq!(st_sig.process_exit_code(), (128 + libc::SIGKILL) as u8);
    let _ = pop_record(&gateway).await;

    // 3. Valid JSON records usage into gateway outbox while keeping caller bytes exact.
    let mut out_valid = Vec::new();
    let mut err_valid = Vec::new();
    let st_valid = HarnessClient::invoke_native(
        &sock,
        Some("native-valid-usage"),
        InvokeRequest {
            family: "agy".into(),
            model: None,
            mode: Mode::Native,
            prompt: "valid-usage".into(),
            system_prompt_append: None,
            json_schema: None,
            timeout_secs: Some(10),
            mcp_tools: vec![],
        },
        &mut out_valid,
        &mut err_valid,
    )
    .await
    .unwrap();
    assert_eq!(st_valid.code, Some(0));
    assert_eq!(out_valid, valid_json_bytes);
    let rec_valid = pop_record(&gateway).await;
    assert_eq!(rec_valid["usage"]["normalized"]["input_tokens"], 19);
    assert_eq!(rec_valid["usage"]["normalized"]["cached_input_tokens"], 4);
    assert_eq!(rec_valid["usage"]["normalized"]["output_tokens"], 8);
    assert_eq!(rec_valid["usage"]["normalized"]["reasoning_tokens"], 2);
    assert_eq!(rec_valid["usage"]["provider"]["input_tokens"], 15);

    // 4. Broken JSON leaves usage unknown in gateway outbox and changes nothing for caller.
    let mut out_broken = Vec::new();
    let mut err_broken = Vec::new();
    let st_broken = HarnessClient::invoke_native(
        &sock,
        Some("native-broken-usage"),
        InvokeRequest {
            family: "agy".into(),
            model: None,
            mode: Mode::Native,
            prompt: "broken-usage".into(),
            system_prompt_append: None,
            json_schema: None,
            timeout_secs: Some(10),
            mcp_tools: vec![],
        },
        &mut out_broken,
        &mut err_broken,
    )
    .await
    .unwrap();
    assert_eq!(st_broken.code, Some(0));
    assert_eq!(out_broken, broken_json_bytes);
    let rec_broken = pop_record(&gateway).await;
    assert_eq!(rec_broken["status"], 200);
    assert!(rec_broken["usage"].is_null());

    // 5. Cancel ends the running program and its children.
    struct PidCleanup(Option<i32>);
    impl Drop for PidCleanup {
        fn drop(&mut self) {
            if let Some(pid) = self.0 {
                unsafe {
                    libc::kill(-pid, libc::SIGKILL);
                    libc::kill(pid, libc::SIGKILL);
                }
            }
        }
    }

    let (cancel_tx, cancel_rx) = tokio::sync::oneshot::channel::<()>();
    let cancel_sock = sock.clone();
    let invoke_task = tokio::spawn(async move {
        let mut out = Vec::new();
        let mut err = Vec::new();
        HarnessClient::invoke_native_until(
            &cancel_sock,
            Some("native-cancel"),
            InvokeRequest {
                family: "agy".into(),
                model: None,
                mode: Mode::Native,
                prompt: "slow-cancel".into(),
                system_prompt_append: None,
                json_schema: None,
                timeout_secs: Some(30),
                mcp_tools: vec![],
            },
            &mut out,
            &mut err,
            async move {
                let _ = cancel_rx.await;
            },
        )
        .await
    });

    let pid_deadline = std::time::Instant::now() + Duration::from_secs(5);
    let child_pid = loop {
        if let Ok(raw) = fs::read_to_string(&cancel_pid_path)
            && let Some(line) = raw.lines().next()
            && let Ok(pid) = line.trim().parse::<i32>()
        {
            break pid;
        }
        assert!(
            std::time::Instant::now() < pid_deadline,
            "timed out waiting for cancel.pid"
        );
        tokio::time::sleep(Duration::from_millis(20)).await;
    };
    let mut cleanup = PidCleanup(Some(child_pid));

    let _ = cancel_tx.send(());
    let cancel_err = tokio::time::timeout(Duration::from_secs(5), invoke_task)
        .await
        .expect("cancelled native invocation must finish promptly")
        .unwrap()
        .unwrap_err()
        .to_string();
    assert!(
        cancel_err.contains("cancelled"),
        "expected cancelled error, got: {cancel_err}"
    );

    let kill_deadline = std::time::Instant::now() + Duration::from_secs(2);
    loop {
        let rc = unsafe { libc::kill(child_pid, 0) };
        if rc == -1 && std::io::Error::last_os_error().raw_os_error() == Some(libc::ESRCH) {
            cleanup.0 = None;
            break;
        }
        assert!(
            std::time::Instant::now() < kill_deadline,
            "cancelled child pid {child_pid} stayed alive"
        );
        tokio::time::sleep(Duration::from_millis(20)).await;
    }

    let _ = stop_tx.send(());
    srv_task.await.unwrap().unwrap();
}

#[tokio::test]
async fn gateway_cli_native_mode_timeout_kills_program_and_children() {
    struct PidCleanup(Option<i32>);
    impl Drop for PidCleanup {
        fn drop(&mut self) {
            if let Some(pid) = self.0 {
                unsafe {
                    libc::kill(-pid, libc::SIGKILL);
                    libc::kill(pid, libc::SIGKILL);
                }
            }
        }
    }

    let dir = tempfile::tempdir().unwrap();
    let child_pid_path = dir.path().join("timeout.pid");
    let fake_agy = dir.path().join("fake-agy-timeout.sh");
    let script = format!(
        "#!/bin/sh\nsleep 30 &\necho $! > \"{}\"\nwait\n",
        child_pid_path.display()
    );
    fs::write(&fake_agy, script).unwrap();
    fs::set_permissions(&fake_agy, fs::Permissions::from_mode(0o755)).unwrap();

    let sock_dir = dir.path().join("sock");
    fs::create_dir_all(&sock_dir).unwrap();
    fs::set_permissions(&sock_dir, fs::Permissions::from_mode(0o700)).unwrap();

    let mut acc = test_account("agy-native-timeout", DriverKind::AgyNative);
    use_binary(&mut acc, fake_agy);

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
    let sock = cfg.cli.as_ref().unwrap().socket_path.clone();
    let gateway = Gateway::open(cfg).unwrap();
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

    let mut out = Vec::new();
    let mut err = Vec::new();
    let timeout_err = HarnessClient::invoke_native(
        &sock,
        Some("native-timeout"),
        InvokeRequest {
            family: "agy".into(),
            model: None,
            mode: Mode::Native,
            prompt: "slow".into(),
            system_prompt_append: None,
            json_schema: None,
            timeout_secs: Some(1),
            mcp_tools: vec![],
        },
        &mut out,
        &mut err,
    )
    .await
    .unwrap_err()
    .to_string();
    assert!(
        timeout_err.contains("invocation_timed_out:"),
        "expected invocation_timed_out, got: {timeout_err}"
    );

    if let Ok(raw) = fs::read_to_string(&child_pid_path)
        && let Some(line) = raw.lines().next()
        && let Ok(child_pid) = line.trim().parse::<i32>()
    {
        let mut cleanup = PidCleanup(Some(child_pid));
        let kill_deadline = std::time::Instant::now() + Duration::from_secs(2);
        loop {
            let rc = unsafe { libc::kill(child_pid, 0) };
            if rc == -1 && std::io::Error::last_os_error().raw_os_error() == Some(libc::ESRCH) {
                cleanup.0 = None;
                break;
            }
            assert!(
                std::time::Instant::now() < kill_deadline,
                "timed-out child pid {child_pid} stayed alive"
            );
            tokio::time::sleep(Duration::from_millis(20)).await;
        }
    }

    let _ = stop_tx.send(());
    srv_task.await.unwrap().unwrap();
}
