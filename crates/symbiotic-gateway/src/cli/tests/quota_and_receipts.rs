use super::*;

#[tokio::test]
async fn cli_pool_rechecks_quota_and_cooldown_after_selection_delay() {
    use tokio::io::{AsyncBufReadExt, AsyncWriteExt, BufReader};

    async fn run_case(late_cooldown: bool) {
        let dir = tempfile::tempdir().unwrap();
        let core_sock = dir.path().join("core.sock");
        let core_listener = tokio::net::UnixListener::bind(&core_sock).unwrap();
        let (codex2_entered_tx, codex2_entered_rx) = tokio::sync::oneshot::channel::<()>();
        let (codex2_release_tx, codex2_release_rx) = tokio::sync::oneshot::channel::<()>();
        let entered_slot = Arc::new(Mutex::new(Some(codex2_entered_tx)));
        let release_slot = Arc::new(Mutex::new(Some(codex2_release_rx)));
        let core_task = tokio::spawn(async move {
            loop {
                let Ok((stream, _)) = core_listener.accept().await else {
                    break;
                };
                let entered = Arc::clone(&entered_slot);
                let release = Arc::clone(&release_slot);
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
                        let req_val: serde_json::Value =
                            serde_json::from_str(line.trim()).unwrap_or(serde_json::Value::Null);
                        let acc = req_val
                            .pointer("/args/account")
                            .and_then(|v| v.as_str())
                            .unwrap_or("");
                        let now = chrono::Utc::now();
                        let reset = now + chrono::Duration::hours(2);
                        let budgets = if acc == "default/codex-1" {
                            let entered_tx = entered.lock().unwrap().take();
                            if let Some(tx) = entered_tx {
                                let _ = tx.send(());
                            }
                            let release_rx = release.lock().unwrap().take();
                            if let Some(rx) = release_rx {
                                let _ = rx.await;
                            }
                            serde_json::json!([{
                                "id": "default/codex-1/codex.secondary",
                                "account": "default/codex-1",
                                "name": "codex.secondary",
                                "unit": "percent",
                                "limit": 100.0,
                                "spent": 10.0,
                                "warn_at": 0.9,
                                "state": "open",
                                "over_limit_allowed": false,
                                "open_decision_ids": [],
                                "reading": {
                                    "name": "codex.secondary",
                                    "unit": "percent",
                                    "used": 10.0,
                                    "limit": 100.0,
                                    "window_minutes": 10080,
                                    "read_at": now,
                                    "resets_at": reset
                                },
                                "updated": now
                            }])
                        } else {
                            serde_json::json!([{
                                "id": "default/codex-2/codex.secondary",
                                "account": "default/codex-2",
                                "name": "codex.secondary",
                                "unit": "percent",
                                "limit": 100.0,
                                "spent": 100.0,
                                "warn_at": 0.9,
                                "state": "exhausted",
                                "over_limit_allowed": false,
                                "open_decision_ids": [],
                                "reading": {
                                    "name": "codex.secondary",
                                    "unit": "percent",
                                    "used": 100.0,
                                    "limit": 100.0,
                                    "window_minutes": 10080,
                                    "read_at": now,
                                    "resets_at": reset
                                },
                                "updated": now
                            }])
                        };
                        let reply = serde_json::json!({ "ok": { "budgets": budgets } });
                        let _ = reader
                            .get_mut()
                            .write_all(format!("{reply}\n").as_bytes())
                            .await;
                    }
                });
            }
        });

        let mut c1 = test_account("codex-1", DriverKind::Codex);
        c1.family = "codex".into();
        let mut c2 = test_account("codex-2", DriverKind::Codex);
        c2.family = "codex".into();
        let mut cfg = base_gateway_config(
            dir.path(),
            CliConfig {
                max_queue_wait_seconds: 0,
                socket_path: dir.path().join("harness.sock"),
                group_readable: false,
                max_connections: 16,
                max_exit_connections: default_max_exit_connections(),
                runtime_root: dir.path().join("runtime"),
                egress_proxy: None,
                accounts: vec![c1, c2],
            },
        );
        cfg.core_socket_path = Some(core_sock);
        let gateway = Gateway::open(cfg).unwrap();
        let cli = gateway.cli_state().unwrap();
        let pool = cli.pool.clone();
        let records = cli.records.clone();
        let admission_c1 = pool.slots[0].admission.clone();

        let req = InvokeRequest {
            family: "codex".into(),
            model: None,
            mode: Mode::Stateless,
            prompt: "hello".into(),
            system_prompt_append: None,
            json_schema: None,
            timeout_secs: Some(5),
            mcp_tools: vec![],
        };

        let acquire_task = tokio::spawn({
            let pool = pool.clone();
            let records = records.clone();
            let req = req.clone();
            async move { pool.acquire(&req, &records, None).await }
        });

        codex2_entered_rx.await.unwrap();
        if late_cooldown {
            admission_c1
                .note_cooldown(chrono::Utc::now() + chrono::Duration::seconds(60))
                .await
                .unwrap();
        } else {
            let future = chrono::Utc::now() + chrono::Duration::seconds(5);
            let reset = future + chrono::Duration::hours(2);
            records
                .budgets(&serde_json::json!([{
                    "id": "default/codex-1/codex.secondary",
                    "account": "default/codex-1",
                    "name": "codex.secondary",
                    "unit": "percent",
                    "limit": 100.0,
                    "spent": 100.0,
                    "warn_at": 0.9,
                    "state": "exhausted",
                    "over_limit_allowed": false,
                    "open_decision_ids": [],
                    "reading": {
                        "name": "codex.secondary",
                        "unit": "percent",
                        "used": 100.0,
                        "limit": 100.0,
                        "window_minutes": 10080,
                        "read_at": future,
                        "resets_at": reset
                    },
                    "updated": future
                }]))
                .unwrap();
        }
        let _ = codex2_release_tx.send(());

        let Err(err) = acquire_task.await.unwrap() else {
            panic!("codex-1 must not be leased after late state change");
        };
        if late_cooldown {
            assert_eq!(err.0, "account_unavailable");
        } else {
            assert_eq!(err.0, "quota_exhausted");
            assert!(
                matches!(
                    err.2.as_ref().map(|s| s.account.as_str()),
                    Some("default/codex-1" | "default/codex-2")
                ),
                "expected configured account attribution on quota refusal, got: {:?}",
                err.2
            );
        }
        core_task.abort();
    }

    run_case(false).await;
    run_case(true).await;
}

#[tokio::test]
async fn cli_pool_fetches_open_codex_budget_once_per_acquire() {
    use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
    use tokio::io::{AsyncBufReadExt, AsyncWriteExt, BufReader};

    let dir = tempfile::tempdir().unwrap();
    let core_sock = dir.path().join("core.sock");
    let core_listener = tokio::net::UnixListener::bind(&core_sock).unwrap();
    let gets = Arc::new(AtomicUsize::new(0));
    let allow_over_limit = Arc::new(AtomicBool::new(false));
    let gets_task = Arc::clone(&gets);
    let allow_task = Arc::clone(&allow_over_limit);
    let core_task = tokio::spawn(async move {
        loop {
            let Ok((stream, _)) = core_listener.accept().await else {
                break;
            };
            let gets = Arc::clone(&gets_task);
            let allow = Arc::clone(&allow_task);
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
                    let req_val: serde_json::Value =
                        serde_json::from_str(line.trim()).unwrap_or(serde_json::Value::Null);
                    assert_eq!(req_val["call"], "budget.get");
                    gets.fetch_add(1, Ordering::SeqCst);
                    let now = chrono::Utc::now();
                    let reset = now + chrono::Duration::hours(2);
                    let (spent, state, over_limit) = if allow.load(Ordering::SeqCst) {
                        (100.0, "exhausted", true)
                    } else {
                        (10.0, "open", false)
                    };
                    let reply = serde_json::json!({
                        "ok": {
                            "budgets": [{
                                "id": "default/codex-1/codex.secondary",
                                "account": "default/codex-1",
                                "name": "codex.secondary",
                                "unit": "percent",
                                "limit": 100.0,
                                "spent": spent,
                                "warn_at": 0.9,
                                "state": state,
                                "over_limit_allowed": over_limit,
                                "open_decision_ids": [],
                                "reading": {
                                    "name": "codex.secondary",
                                    "unit": "percent",
                                    "used": spent,
                                    "limit": 100.0,
                                    "window_minutes": 10080,
                                    "read_at": now,
                                    "resets_at": reset
                                },
                                "updated": now
                            }]
                        }
                    });
                    let _ = reader
                        .get_mut()
                        .write_all(format!("{reply}\n").as_bytes())
                        .await;
                }
            });
        }
    });

    let mut c1 = test_account("codex-1", DriverKind::Codex);
    c1.family = "codex".into();
    let mut cfg = base_gateway_config(
        dir.path(),
        CliConfig {
            max_queue_wait_seconds: 0,
            socket_path: dir.path().join("harness.sock"),
            group_readable: false,
            max_connections: 16,
            max_exit_connections: default_max_exit_connections(),
            runtime_root: dir.path().join("runtime"),
            egress_proxy: None,
            accounts: vec![c1],
        },
    );
    cfg.core_socket_path = Some(core_sock);

    let req = InvokeRequest {
        family: "codex".into(),
        model: None,
        mode: Mode::Stateless,
        prompt: "hello".into(),
        system_prompt_append: None,
        json_schema: None,
        timeout_secs: Some(5),
        mcp_tools: vec![],
    };

    let gateway = Gateway::open(cfg.clone()).unwrap();
    let cli = gateway.cli_state().unwrap();
    let pool = cli.pool.clone();
    let records = cli.records.clone();

    // 1. Cold start: acquires open slot and runs exactly one Core budget lookup.
    let lease1 = pool.acquire(&req, &records, None).await.unwrap();
    assert_eq!(gets.load(Ordering::SeqCst), 1);
    drop(lease1);

    // 2. Warm open cache: still performs exactly one Core budget lookup per acquire.
    let lease2 = pool.acquire(&req, &records, None).await.unwrap();
    assert_eq!(gets.load(Ordering::SeqCst), 2);
    drop(lease2);

    // 3. Persist exhausted gate, restart Gateway so last_refresh is None, then grant
    // allow_over_limit in Core: ranking refreshes once and slot-claim does not re-fetch.
    let now = chrono::Utc::now();
    let reset = now + chrono::Duration::hours(2);
    records
        .budgets(&serde_json::json!([{
            "id": "default/codex-1/codex.secondary",
            "account": "default/codex-1",
            "name": "codex.secondary",
            "unit": "percent",
            "limit": 100.0,
            "spent": 100.0,
            "warn_at": 0.9,
            "state": "exhausted",
            "over_limit_allowed": false,
            "open_decision_ids": [],
            "reading": {
                "name": "codex.secondary",
                "unit": "percent",
                "used": 100.0,
                "limit": 100.0,
                "window_minutes": 10080,
                "read_at": now,
                "resets_at": reset
            },
            "updated": now
        }]))
        .unwrap();
    records.outbox.flush().await.unwrap();
    drop(records);
    drop(pool);
    drop(cli);
    drop(gateway);

    allow_over_limit.store(true, Ordering::SeqCst);
    let restarted = Gateway::open(cfg).unwrap();
    let cli2 = restarted.cli_state().unwrap();
    let lease3 = cli2.pool.acquire(&req, &cli2.records, None).await.unwrap();
    assert_eq!(gets.load(Ordering::SeqCst), 3);
    drop(lease3);

    core_task.abort();
}

#[tokio::test]
async fn records_run_skips_startup_quota_lookup_for_ungated_native_accounts() {
    use std::sync::atomic::{AtomicUsize, Ordering};
    use tokio::io::{AsyncBufReadExt, AsyncWriteExt, BufReader};

    let dir = tempfile::tempdir().unwrap();
    let core_sock = dir.path().join("core.sock");
    let core_listener = tokio::net::UnixListener::bind(&core_sock).unwrap();
    let budget_gets = Arc::new(AtomicUsize::new(0));
    let budget_gets_task = Arc::clone(&budget_gets);
    let (rec_tx, mut rec_rx) = tokio::sync::mpsc::channel::<serde_json::Value>(4);

    let core_task = tokio::spawn(async move {
        loop {
            let Ok((stream, _)) = core_listener.accept().await else {
                break;
            };
            let budget_gets = Arc::clone(&budget_gets_task);
            let rec_tx = rec_tx.clone();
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
                    let req_val: serde_json::Value =
                        serde_json::from_str(line.trim()).unwrap_or(serde_json::Value::Null);
                    let reply = if req_val["call"] == "budget.get" {
                        budget_gets.fetch_add(1, Ordering::SeqCst);
                        serde_json::json!({ "ok": { "budgets": [] } })
                    } else {
                        assert_eq!(req_val["call"], "request.record");
                        let _ = rec_tx.send(req_val["args"].clone()).await;
                        serde_json::json!({ "ok": { "duplicate": false, "seq": 1, "budgets": [] } })
                    };
                    let _ = reader
                        .get_mut()
                        .write_all(format!("{reply}\n").as_bytes())
                        .await;
                }
            });
        }
    });

    let agy = test_account("agy-1", DriverKind::AgyAcp);
    let mut cfg = base_gateway_config(
        dir.path(),
        CliConfig {
            max_queue_wait_seconds: 0,
            socket_path: dir.path().join("harness.sock"),
            group_readable: false,
            max_connections: 16,
            max_exit_connections: default_max_exit_connections(),
            runtime_root: dir.path().join("runtime"),
            egress_proxy: None,
            accounts: vec![agy],
        },
    );
    cfg.core_socket_path = Some(core_sock);
    let gateway = Gateway::open(cfg).unwrap();
    let records = gateway.cli_state().unwrap().records.clone();

    let rec = crate::records::RequestRecord {
        request_id: "cli-ungated-native-1".into(),
        job_id: "job-1".into(),
        account: "default/agy-1".into(),
        route: "cli:agy".into(),
        model: "gemini-4".into(),
        status: 200,
        time: chrono::Utc::now(),
        refused: None,
        usage: Some(crate::records::Usage {
            normalized: Default::default(),
            provider: serde_json::json!({}),
        }),
        meter: Default::default(),
    };
    records
        .outbox
        .insert(rec.request_id.clone(), serde_json::to_string(&rec).unwrap());

    let run_task = tokio::spawn({
        let records = Arc::clone(&records);
        async move { records.run().await }
    });
    let delivered = tokio::time::timeout(std::time::Duration::from_secs(3), rec_rx.recv())
        .await
        .expect("records.run must deliver pending outbox record")
        .unwrap();
    assert_eq!(delivered["request_id"], "cli-ungated-native-1");
    assert_eq!(
        budget_gets.load(Ordering::SeqCst),
        0,
        "ungated native-only accounts must not incur startup budget.get lookups"
    );

    run_task.abort();
    core_task.abort();
}

/// Durable outbox insert failure surfaces `receipt_persist_failed` and latches shutdown `StateUnavailable`.
#[tokio::test]
async fn gateway_cli_returns_uncertain_error_with_request_id_when_outbox_insert_fails() {
    let dir = tempfile::tempdir().unwrap();
    let ws = dir.path().join("ws");
    fs::create_dir_all(&ws).unwrap();
    let fake_claude = dir.path().join("fake-claude-ok.sh");
    fs::write(
        &fake_claude,
        "#!/bin/sh\ncat >/dev/null\nprintf '%s\\n' '{\"type\":\"result\",\"subtype\":\"success\",\"is_error\":false,\"duration_ms\":5,\"num_turns\":1,\"result\":\"ok\",\"usage\":{\"input_tokens\":3,\"output_tokens\":2}}'\n",
    )
    .unwrap();
    make_program(&fake_claude);

    let fake_agy = dir.path().join("fake-agy-ok.sh");
    fs::write(
        &fake_agy,
        "#!/bin/sh\ncat >/dev/null\nprintf '%s\\n' '{\"event\":\"complete\",\"status\":\"success\",\"response\":\"ok\"}'\n",
    )
    .unwrap();
    make_program(&fake_agy);

    let cli_sock = dir.path().join("harness.sock");
    let mut acc = test_account("c1", DriverKind::Claude);
    acc.family = "claude".into();
    use_binary(&mut acc, fake_claude);
    let mut agy_acc = test_account("a2", DriverKind::AgyPrint);
    use_binary(&mut agy_acc, fake_agy);
    let cli_cfg = CliConfig {
        max_queue_wait_seconds: 0,
        socket_path: cli_sock.clone(),
        group_readable: false,
        max_connections: 16,
        max_exit_connections: default_max_exit_connections(),
        runtime_root: dir.path().join("runtime"),
        egress_proxy: None,
        accounts: vec![acc, agy_acc],
    };
    let gw_cfg = base_gateway_config(dir.path(), cli_cfg);
    let gateway = Gateway::open(gw_cfg).unwrap();
    let outbox_path = gateway.config().state_dir.join("outbox.sqlite");
    let outbox_conn = rusqlite::Connection::open(&outbox_path).unwrap();
    outbox_conn
        .execute_batch(
            "CREATE TRIGGER fail_outbox_insert BEFORE INSERT ON outbox BEGIN SELECT RAISE(ABORT, 'synthetic disk full'); END;",
        )
        .unwrap();
    drop(outbox_conn);

    let listener = bind(&gateway).unwrap().unwrap();
    let (stop_tx, stop_rx) = tokio::sync::oneshot::channel::<()>();
    let srv_task = tokio::spawn(serve_until(
        gateway,
        listener,
        async move {
            let _ = stop_rx.await;
            Ok(())
        },
        false,
    ));

    let err = HarnessClient::invoke(
        &cli_sock,
        &ws,
        Some("job-outbox-fail"),
        InvokeRequest {
            family: "claude".into(),
            model: None,
            mode: Mode::Stateless,
            prompt: "hello".into(),
            system_prompt_append: None,
            json_schema: None,
            timeout_secs: Some(10),
            mcp_tools: vec![],
        },
    )
    .await
    .expect_err("failed outbox insert must not report completion success");
    let msg = err.to_string();
    assert!(
        msg.contains("receipt_persist_failed") && msg.contains("request_id=cli-"),
        "expected receipt_persist_failed with request_id, got: {msg}"
    );

    // Accept and complete a subsequent request after task reaping via try_join_next, then
    // verify clean shutdown still surfaces the lost receipt as StateUnavailable.
    let outbox_conn = rusqlite::Connection::open(&outbox_path).unwrap();
    outbox_conn
        .execute_batch("DROP TRIGGER fail_outbox_insert;")
        .unwrap();
    drop(outbox_conn);

    let ok_after = HarnessClient::invoke(
        &cli_sock,
        &ws,
        Some("job-after-outbox-fail"),
        InvokeRequest {
            family: "agy".into(),
            model: None,
            mode: Mode::Stateless,
            prompt: "hello-after".into(),
            system_prompt_append: None,
            json_schema: None,
            timeout_secs: Some(10),
            mcp_tools: vec![],
        },
    )
    .await
    .unwrap();
    assert_eq!(ok_after.status, "success");

    let _ = stop_tx.send(());
    assert!(
        matches!(srv_task.await.unwrap(), Err(GatewayError::StateUnavailable)),
        "gateway shutdown must propagate receipt_persist_failed even after reaping finished tasks"
    );
}

/// Timeout and shutdown failure paths surface `receipt_persist_failed` when outbox write fails.
#[tokio::test]
async fn gateway_cli_shutdown_and_timeout_surface_receipt_persist_failure() {
    let dir = tempfile::tempdir().unwrap();
    let ws = dir.path().join("ws");
    fs::create_dir_all(&ws).unwrap();
    let started_flag = dir.path().join("started.flag");
    let fake_agy = dir.path().join("fake-agy-sleep.sh");
    let script = format!(
        "#!/bin/sh\ncat >/dev/null\ntouch \"{}\"\nexec sleep 10\n",
        started_flag.display()
    );
    fs::write(&fake_agy, script).unwrap();
    make_program(&fake_agy);

    let cli_sock = dir.path().join("harness.sock");
    let mut a1 = test_account("a1", DriverKind::AgyPrint);
    use_binary(&mut a1, fake_agy.clone());
    let mut c2 = test_account("c2", DriverKind::Claude);
    c2.family = "claude".into();
    use_binary(&mut c2, fake_agy);
    let cli_cfg = CliConfig {
        max_queue_wait_seconds: 0,
        socket_path: cli_sock.clone(),
        group_readable: false,
        max_connections: 16,
        max_exit_connections: default_max_exit_connections(),
        runtime_root: dir.path().join("runtime"),
        egress_proxy: None,
        accounts: vec![a1, c2],
    };
    let gw_cfg = base_gateway_config(dir.path(), cli_cfg);
    let gateway = Gateway::open(gw_cfg).unwrap();
    let outbox_path = gateway.config().state_dir.join("outbox.sqlite");
    let outbox_conn = rusqlite::Connection::open(&outbox_path).unwrap();
    outbox_conn
        .execute_batch(
            "CREATE TRIGGER fail_outbox_insert BEFORE INSERT ON outbox BEGIN SELECT RAISE(ABORT, 'synthetic disk full'); END;",
        )
        .unwrap();
    drop(outbox_conn);

    let listener = bind(&gateway).unwrap().unwrap();
    let (stop_tx, stop_rx) = tokio::sync::oneshot::channel::<()>();
    let srv_task = tokio::spawn(serve_until(
        gateway,
        listener,
        async move {
            let _ = stop_rx.await;
            Ok(())
        },
        false,
    ));

    // 1. Timed-out invocation when SQLite outbox rejects receipt insert.
    let timeout_err = HarnessClient::invoke(
        &cli_sock,
        &ws,
        Some("job-timeout-outbox-fail"),
        InvokeRequest {
            family: "agy".into(),
            model: None,
            mode: Mode::Stateless,
            prompt: "sleep-timeout".into(),
            system_prompt_append: None,
            json_schema: None,
            timeout_secs: Some(1),
            mcp_tools: vec![],
        },
    )
    .await
    .expect_err("failed outbox insert after timeout must return receipt_persist_failed");
    let timeout_msg = timeout_err.to_string();
    assert!(
        timeout_msg.contains("receipt_persist_failed")
            && timeout_msg.contains("invocation_timed_out")
            && timeout_msg.contains("request_id=cli-"),
        "expected receipt_persist_failed naming invocation_timed_out + request_id, got: {timeout_msg}"
    );

    let _ = fs::remove_file(&started_flag);

    // 2. Shutdown-cancelled invocation on independent account when SQLite outbox rejects receipt insert.
    let shut_fut = HarnessClient::invoke(
        &cli_sock,
        &ws,
        Some("job-shutdown-outbox-fail"),
        InvokeRequest {
            family: "claude".into(),
            model: None,
            mode: Mode::Stateless,
            prompt: "sleep-shutdown".into(),
            system_prompt_append: None,
            json_schema: None,
            timeout_secs: Some(10),
            mcp_tools: vec![],
        },
    );
    tokio::pin!(shut_fut);
    let mut stop_tx = Some(stop_tx);
    let shutdown_err = loop {
        tokio::select! {
            res = &mut shut_fut => {
                break res.expect_err("failed outbox insert during shutdown must fail cleanly");
            }
            _ = tokio::time::sleep(Duration::from_millis(10)), if stop_tx.is_some() => {
                if started_flag.exists()
                    && let Some(tx) = stop_tx.take()
                {
                    let _ = tx.send(());
                }
            }
        }
    };
    let shut_msg = shutdown_err.to_string();
    assert!(
        shut_msg.contains("receipt_persist_failed")
            && shut_msg.contains("cancelled_during_gateway_shutdown")
            && shut_msg.contains("request_id=cli-"),
        "expected receipt_persist_failed naming cancelled_during_gateway_shutdown + request_id, got: {shut_msg}"
    );

    assert!(
        matches!(srv_task.await.unwrap(), Err(GatewayError::StateUnavailable)),
        "clean shutdown drain must return StateUnavailable when failure receipt could not be persisted"
    );
}

/// Claude `--json-schema` launch delivery, `>64 KiB` `invalid_input` refusal, Claude missing/raw-`null`/fenced-`null` completion (`structured_output: None`), `agy-print` fenced `{"ok":true}` fallback extraction, and `agy-print` schema-present raw-`null`/fenced-`null` `driver_failed` refusal.
#[tokio::test]
async fn gateway_cli_claude_delivers_json_schema_arg_and_refuses_oversized_schema() {
    let dir = tempfile::tempdir().unwrap();
    let ws = dir.path().join("ws");
    fs::create_dir_all(&ws).unwrap();
    let args_log = dir.path().join("claude-args.log");
    let fake_claude = dir.path().join("fake-claude-schema.sh");
    let claude_script = format!(
        r#"#!/bin/sh
for a in "$@"; do
  printf '%s\n' "$a" >> "{log}"
done
prompt=$(cat)
case "$prompt" in
  raw-null)
printf '%s\n' '{{"type":"result","subtype":"success","is_error":false,"duration_ms":5,"num_turns":1,"result":"null","usage":{{"input_tokens":3,"output_tokens":2}}}}'
;;
  fenced-null)
printf '%s\n' '{{"type":"result","subtype":"success","is_error":false,"duration_ms":5,"num_turns":1,"result":"```json\nnull\n```","usage":{{"input_tokens":3,"output_tokens":2}}}}'
;;
  *)
printf '%s\n' '{{"type":"result","subtype":"success","is_error":false,"duration_ms":5,"num_turns":1,"result":"ok","usage":{{"input_tokens":3,"output_tokens":2}}}}'
;;
esac
"#,
        log = args_log.display()
    );
    fs::write(&fake_claude, claude_script).unwrap();
    make_program(&fake_claude);

    let fake_agy = dir.path().join("fake-agy-schema.sh");
    let agy_script = r#"#!/bin/sh
case "$(cat)" in
  *raw-null*)
printf '%s\n' '{"event":"result","result":{"status":"SUCCESS","response":"null","usage":{"input_tokens":3,"output_tokens":2}}}'
;;
  *fenced-null*)
printf '%s\n' '{"event":"result","result":{"status":"SUCCESS","response":"```json\nnull\n```","usage":{"input_tokens":3,"output_tokens":2}}}'
;;
  *fenced-ok*)
printf '%s\n' '{"event":"result","result":{"status":"SUCCESS","response":"```json\n{\"ok\":true}\n```","usage":{"input_tokens":3,"output_tokens":2}}}'
;;
  *)
printf '%s\n' '{"event":"result","result":{"status":"SUCCESS","response":"ok","usage":{"input_tokens":3,"output_tokens":2}}}'
;;
esac
"#;
    fs::write(&fake_agy, agy_script).unwrap();
    make_program(&fake_agy);

    let cli_sock = dir.path().join("harness.sock");
    let mut c1 = test_account("c1", DriverKind::Claude);
    c1.family = "claude".into();
    use_binary(&mut c1, fake_claude.clone());
    let mut c2 = test_account("c2", DriverKind::Claude);
    c2.family = "claude".into();
    use_binary(&mut c2, fake_claude);
    let mut agy1 = test_account("agy1", DriverKind::AgyPrint);
    agy1.family = "agy".into();
    agy1.cooldown_secs = 0;
    use_binary(&mut agy1, fake_agy);
    let cli_cfg = CliConfig {
        max_queue_wait_seconds: 0,
        socket_path: cli_sock.clone(),
        group_readable: false,
        max_connections: 16,
        max_exit_connections: default_max_exit_connections(),
        runtime_root: dir.path().join("runtime"),
        egress_proxy: None,
        accounts: vec![c1, c2, agy1],
    };
    let gw_cfg = base_gateway_config(dir.path(), cli_cfg);
    let gateway = Gateway::open(gw_cfg).unwrap();
    let listener = bind(&gateway).unwrap().unwrap();
    let (stop_tx, stop_rx) = tokio::sync::oneshot::channel::<()>();
    let srv_task = tokio::spawn(serve_until(
        gateway,
        listener,
        async move {
            let _ = stop_rx.await;
            Ok(())
        },
        false,
    ));

    let schema = serde_json::json!({"type":"object","properties":{"ok":{"type":"boolean"}}});
    let res = HarnessClient::invoke(
        &cli_sock,
        &ws,
        Some("job-claude-schema-ok"),
        InvokeRequest {
            family: "claude".into(),
            model: None,
            mode: Mode::Stateless,
            prompt: "hello".into(),
            system_prompt_append: None,
            json_schema: Some(schema.clone()),
            timeout_secs: Some(10),
            mcp_tools: vec![],
        },
    )
    .await
    .unwrap();
    assert_eq!(res.status, "success");
    assert_eq!(res.response, "ok");
    assert_eq!(res.structured_output, None);

    let logged_first = fs::read_to_string(&args_log).unwrap();
    let arg_lines: Vec<&str> = logged_first.lines().collect();
    assert!(
        arg_lines.windows(2).any(|w| w
            == [
                "--json-schema",
                "{\"properties\":{\"ok\":{\"type\":\"boolean\"}},\"type\":\"object\"}"
            ]),
        "expected compact --json-schema argv pair at child launch boundary, got: {arg_lines:?}"
    );
    let first_arg_count = arg_lines.len();

    let big_err = HarnessClient::invoke(
        &cli_sock,
        &ws,
        Some("job-claude-schema-big"),
        InvokeRequest {
            family: "claude".into(),
            model: None,
            mode: Mode::Stateless,
            prompt: "hello".into(),
            system_prompt_append: None,
            json_schema: Some(serde_json::json!({
                "type": "string",
                "description": "x".repeat(70_000)
            })),
            timeout_secs: Some(10),
            mcp_tools: vec![],
        },
    )
    .await
    .expect_err("oversized schema must be rejected before spawning Claude child");
    assert!(
        big_err.to_string().contains("invalid_input"),
        "expected invalid_input error for oversized schema, got: {big_err}"
    );
    let logged_after = fs::read_to_string(&args_log).unwrap();
    assert_eq!(
        logged_after.lines().count(),
        first_arg_count,
        "oversized schema must not spawn a Claude child"
    );

    for (label, prompt) in [("raw-null", "raw-null"), ("fenced-null", "fenced-null")] {
        let claude_res = HarnessClient::invoke(
            &cli_sock,
            &ws,
            Some(&format!("job-claude-{label}")),
            InvokeRequest {
                family: "claude".into(),
                model: None,
                mode: Mode::Stateless,
                prompt: prompt.into(),
                system_prompt_append: None,
                json_schema: Some(schema.clone()),
                timeout_secs: Some(10),
                mcp_tools: vec![],
            },
        )
        .await
        .unwrap();
        assert_eq!(claude_res.status, "success");
        assert_eq!(
            claude_res.structured_output, None,
            "Claude {label} fallback text must map to structured_output=None"
        );

        let agy_err = HarnessClient::invoke(
            &cli_sock,
            &ws,
            Some(&format!("job-agy-{label}")),
            InvokeRequest {
                family: "agy".into(),
                model: None,
                mode: Mode::Stateless,
                prompt: prompt.into(),
                system_prompt_append: None,
                json_schema: Some(schema.clone()),
                timeout_secs: Some(10),
                mcp_tools: vec![],
            },
        )
        .await
        .expect_err(&format!(
            "agy-print with schema and {label} fallback must fail with driver_failed"
        ));
        assert!(
            agy_err.to_string().contains("driver_failed"),
            "expected driver_failed for agy-print {label}, got: {agy_err}"
        );
    }

    let agy_ok = HarnessClient::invoke(
        &cli_sock,
        &ws,
        Some("job-agy-fenced-ok"),
        InvokeRequest {
            family: "agy".into(),
            model: None,
            mode: Mode::Stateless,
            prompt: "fenced-ok".into(),
            system_prompt_append: None,
            json_schema: Some(schema),
            timeout_secs: Some(10),
            mcp_tools: vec![],
        },
    )
    .await
    .unwrap();
    assert_eq!(agy_ok.status, "success");
    assert_eq!(
        agy_ok.structured_output,
        Some(serde_json::json!({"ok": true}))
    );

    let _ = stop_tx.send(());
    srv_task.await.unwrap().unwrap();
}

/// Native quota refusal surfaces `receipt_persist_failed` when outbox write fails.
#[tokio::test]
async fn gateway_cli_quota_refusal_surfaces_receipt_persist_failure_and_shutdown_error() {
    let dir = tempfile::tempdir().unwrap();
    let ws = dir.path().join("ws");
    fs::create_dir_all(&ws).unwrap();
    let spawns_log = dir.path().join("spawns.log");
    let fake_codex = dir.path().join("fake-codex.sh");
    let script = format!(
        "#!/bin/sh\necho spawned >> \"{}\"\ncat >/dev/null\n",
        spawns_log.display()
    );
    fs::write(&fake_codex, script).unwrap();
    make_program(&fake_codex);

    let cli_sock = dir.path().join("harness.sock");
    let mut codex = test_account("codex-1", DriverKind::Codex);
    codex.family = "codex".into();
    use_binary(&mut codex, fake_codex);
    let cli_cfg = CliConfig {
        max_queue_wait_seconds: 0,
        socket_path: cli_sock.clone(),
        group_readable: false,
        max_connections: 16,
        max_exit_connections: default_max_exit_connections(),
        runtime_root: dir.path().join("runtime"),
        egress_proxy: None,
        accounts: vec![codex],
    };
    let gw_cfg = base_gateway_config(dir.path(), cli_cfg);
    let gateway = Gateway::open(gw_cfg).unwrap();

    let now = chrono::Utc::now();
    gateway.cli_state().unwrap().records.observe(
        "default/codex-1",
        &[crate::records::Reading {
            name: "codex.weekly".into(),
            unit: "percent".into(),
            used: Some(100.0),
            remaining: Some(0.0),
            limit: Some(100.0),
            window_minutes: Some(10_080),
            read_at: Some(now),
            resets_at: Some(now + chrono::Duration::hours(2)),
        }],
        now,
    );

    let outbox_conn =
        rusqlite::Connection::open(gateway.config().state_dir.join("outbox.sqlite")).unwrap();
    outbox_conn
        .execute_batch(
            "CREATE TRIGGER fail_outbox_insert BEFORE INSERT ON outbox BEGIN SELECT RAISE(ABORT, 'synthetic disk full'); END;",
        )
        .unwrap();
    drop(outbox_conn);

    let listener = bind(&gateway).unwrap().unwrap();
    let (stop_tx, stop_rx) = tokio::sync::oneshot::channel::<()>();
    let srv_task = tokio::spawn(serve_until(
        gateway,
        listener,
        async move {
            let _ = stop_rx.await;
            Ok(())
        },
        false,
    ));

    let err = HarnessClient::invoke(
        &cli_sock,
        &ws,
        Some("job-quota-outbox-fail"),
        InvokeRequest {
            family: "codex".into(),
            model: None,
            mode: Mode::Stateless,
            prompt: "hello".into(),
            system_prompt_append: None,
            json_schema: None,
            timeout_secs: Some(10),
            mcp_tools: vec![],
        },
    )
    .await
    .expect_err("failed outbox insert for refusal must surface receipt_persist_failed");
    let msg = err.to_string();
    assert!(
        msg.contains("receipt_persist_failed")
            && msg.contains("dispatch refused")
            && msg.contains("quota")
            && msg.contains("request_id=cli-"),
        "expected receipt_persist_failed confirming refusal + request_id, got: {msg}"
    );
    assert!(
        !spawns_log.exists(),
        "exhausted account must refuse without spawning CLI child"
    );

    let _ = stop_tx.send(());
    assert!(
        matches!(srv_task.await.unwrap(), Err(GatewayError::StateUnavailable)),
        "clean shutdown must return StateUnavailable when quota refusal receipt failed to persist"
    );
}

/// Account slot stays held until durable cooldown persistence finishes.
#[tokio::test]
async fn gateway_cli_slot_remains_held_while_cooldown_persists() {
    let dir = tempfile::tempdir().unwrap();
    let ws = dir.path().join("ws");
    fs::create_dir_all(&ws).unwrap();
    let fake_agy = dir.path().join("fake-agy-fail.sh");
    fs::write(&fake_agy, "#!/bin/sh\ncat >/dev/null\nexit 1\n").unwrap();
    make_program(&fake_agy);

    let cli_sock = dir.path().join("harness.sock");
    let mut acc = test_account("a1", DriverKind::AgyPrint);
    acc.max_in_flight = 1;
    acc.cooldown_secs = 60;
    use_binary(&mut acc, fake_agy);
    let cli_cfg = CliConfig {
        max_queue_wait_seconds: 0,
        socket_path: cli_sock.clone(),
        group_readable: false,
        max_connections: 16,
        max_exit_connections: default_max_exit_connections(),
        runtime_root: dir.path().join("runtime"),
        egress_proxy: None,
        accounts: vec![acc],
    };
    let gw_cfg = base_gateway_config(dir.path(), cli_cfg);
    let gateway = Gateway::open(gw_cfg).unwrap();
    let cli_state = gateway.cli_state().unwrap();
    let outbox_path = gateway.config().state_dir.join("outbox.sqlite");
    let queue_path = gateway
        .config()
        .state_dir
        .join(symbiotic_ai_runtime::QUEUE_DATABASE);
    let listener = bind(&gateway).unwrap().unwrap();
    let (stop_tx, stop_rx) = tokio::sync::oneshot::channel::<()>();
    let srv_task = tokio::spawn(serve_until(
        gateway,
        listener,
        async move {
            let _ = stop_rx.await;
            Ok(())
        },
        false,
    ));

    let lock_conn = rusqlite::Connection::open(&queue_path).unwrap();
    lock_conn.execute_batch("BEGIN IMMEDIATE;").unwrap();

    let call_sock = cli_sock.clone();
    let call_ws = ws.clone();
    let call1 = tokio::spawn(async move {
        HarnessClient::invoke(
            &call_sock,
            &call_ws,
            Some("job-cooldown-slot-hold"),
            InvokeRequest {
                family: "agy".into(),
                model: None,
                mode: Mode::Stateless,
                prompt: "fail-once".into(),
                system_prompt_append: None,
                json_schema: None,
                timeout_secs: Some(10),
                mcp_tools: vec![],
            },
        )
        .await
    });

    let deadline = tokio::time::Instant::now() + Duration::from_secs(5);
    let mut reached_cooldown_write = false;
    while tokio::time::Instant::now() < deadline {
        let outbox_rows: i64 = rusqlite::Connection::open(&outbox_path)
            .ok()
            .and_then(|conn| {
                conn.query_row("SELECT COUNT(*) FROM outbox", [], |r| r.get(0))
                    .ok()
            })
            .unwrap_or(0);
        if outbox_rows == 1
            && tokio::time::timeout(
                Duration::from_millis(20),
                cli_state.pool.slots[0].admission.send_gate(),
            )
            .await
            .is_err()
        {
            reached_cooldown_write = true;
            break;
        }
        tokio::time::sleep(Duration::from_millis(10)).await;
    }
    assert!(
        reached_cooldown_write,
        "expected invocation to reach note_cooldown holding send_gate against locked queue.sqlite"
    );

    let available_during_write = cli_state.pool.slots[0].admission.available().unwrap();
    lock_conn.execute_batch("ROLLBACK;").unwrap();
    drop(lock_conn);

    assert_eq!(
        available_during_write, 0,
        "account slot must remain held until durable cooldown persistence completes"
    );

    let err1 = call1
        .await
        .unwrap()
        .expect_err("failing CLI invocation must surface driver_failed");
    assert!(
        err1.to_string().contains("driver_failed"),
        "expected driver_failed, got: {err1}"
    );
    assert_eq!(
        cli_state.pool.slots[0].admission.available().unwrap(),
        1,
        "slot must be released once cooldown write finishes"
    );

    let err2 = HarnessClient::invoke(
        &cli_sock,
        &ws,
        Some("job-after-cooldown-persisted"),
        InvokeRequest {
            family: "agy".into(),
            model: None,
            mode: Mode::Stateless,
            prompt: "blocked-by-cooldown".into(),
            system_prompt_append: None,
            json_schema: None,
            timeout_secs: Some(10),
            mcp_tools: vec![],
        },
    )
    .await
    .expect_err("account on persisted cooldown must refuse subsequent dispatch");
    assert!(
        err2.to_string().contains("account_unavailable"),
        "expected account_unavailable on cooldown, got: {err2}"
    );

    let _ = stop_tx.send(());
    srv_task.await.unwrap().unwrap();
}

/// Per-account `cooldown_persist_failed` isolation, HTTP `503` `refused` receipt & `health_path` resilience across both listeners.
#[tokio::test]
async fn gateway_cli_cooldown_persist_failure_surfaces_error_and_halts_admission() {
    use tokio::io::{AsyncReadExt, AsyncWriteExt};

    let dir = tempfile::tempdir().unwrap();
    let ws = dir.path().join("ws");
    fs::create_dir_all(&ws).unwrap();
    let invocations_log = dir.path().join("invocations.log");
    let fake_agy = dir.path().join("fake-agy-cooldown-fail.sh");
    let script = format!(
        r#"#!/bin/sh
cat >/dev/null
echo ran >> "{log}"
count=$(wc -l < "{log}")
if [ "$count" -eq 1 ]; then
  exit 1
fi
printf '%s\n' '{{"event":"complete","status":"success","response":"should never run"}}'
"#,
        log = invocations_log.display()
    );
    fs::write(&fake_agy, script).unwrap();
    make_program(&fake_agy);

    let fake_claude = dir.path().join("fake-claude-independent-ok.sh");
    fs::write(
        &fake_claude,
        "#!/bin/sh\ncat >/dev/null\nprintf '%s\\n' '{\"type\":\"result\",\"subtype\":\"success\",\"is_error\":false,\"duration_ms\":5,\"num_turns\":1,\"result\":\"independent-cli-ok\",\"usage\":{\"input_tokens\":3,\"output_tokens\":2}}'\n",
    )
    .unwrap();
    make_program(&fake_claude);

    let key_path_a1 = dir.path().join("pass_a1.key");
    fs::write(&key_path_a1, "secret-token-a1").unwrap();
    fs::set_permissions(&key_path_a1, fs::Permissions::from_mode(0o600)).unwrap();

    let key_path_a2 = dir.path().join("pass_a2.key");
    fs::write(&key_path_a2, "secret-token-a2").unwrap();
    fs::set_permissions(&key_path_a2, fs::Permissions::from_mode(0o600)).unwrap();

    let mock_listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let mock_addr = mock_listener.local_addr().unwrap();
    let a1_hits = Arc::new(AtomicUsize::new(0));
    let a2_hits = Arc::new(AtomicUsize::new(0));
    let a1_srv = a1_hits.clone();
    let a2_srv = a2_hits.clone();
    let mock_task = tokio::spawn(async move {
        while let Ok((mut sock, _)) = mock_listener.accept().await {
            let mut buf = [0u8; 4096];
            let n = sock.read(&mut buf).await.unwrap_or(0);
            let req_head = String::from_utf8_lossy(&buf[..n]);
            if req_head.starts_with("POST /a1 ") {
                a1_srv.fetch_add(1, Ordering::SeqCst);
            } else if req_head.starts_with("POST /a2 ") {
                a2_srv.fetch_add(1, Ordering::SeqCst);
            }
            let sse_body = b"data: {\"type\":\"response.completed\",\"response\":{}}\n\n";
            let reply = format!(
                "HTTP/1.1 200 OK\r\nContent-Type: text/event-stream\r\nContent-Length: {}\r\nx-codex-credits-has-credits: true\r\nConnection: close\r\n\r\n",
                sse_body.len()
            );
            let _ = sock.write_all(reply.as_bytes()).await;
            let _ = sock.write_all(sse_body).await;
            let _ = sock.shutdown().await;
        }
    });

    let cli_sock = dir.path().join("harness.sock");
    let pass_sock = dir.path().join("pass.sock");
    let health_dir = dir.path().join("health");
    let health_dir_bak = dir.path().join("health.bak");
    fs::create_dir_all(&health_dir).unwrap();
    fs::set_permissions(&health_dir, fs::Permissions::from_mode(0o700)).unwrap();
    let health_path = health_dir.join("health.json");

    let mut acc1 = test_account("a1", DriverKind::AgyPrint);
    acc1.max_in_flight = 1;
    acc1.cooldown_secs = 60;
    use_binary(&mut acc1, fake_agy);

    let mut acc2 = test_account("a2", DriverKind::Claude);
    acc2.family = "claude".into();
    acc2.max_in_flight = 1;
    acc2.cooldown_secs = 60;
    use_binary(&mut acc2, fake_claude);

    let cli_cfg = CliConfig {
        max_queue_wait_seconds: 0,
        socket_path: cli_sock.clone(),
        group_readable: false,
        max_connections: 16,
        max_exit_connections: default_max_exit_connections(),
        runtime_root: dir.path().join("runtime"),
        egress_proxy: None,
        accounts: vec![acc1, acc2],
    };
    let mut gw_cfg = base_gateway_config(dir.path(), cli_cfg);
    gw_cfg.passthrough = serde_json::from_value(serde_json::json!({
        "socket_path": pass_sock.clone(),
        "health_path": health_path.clone(),
        "max_connections": 8,
        "routes": [
            {
                "name": "responses_a1",
                "tenant": "default",
                "account": "a1",
                "account_sharing_key": null,
                "method": "post",
                "path": "/v1/responses-a1",
                "destination": "https://provider.invalid/a1",
                "secret": {"backend": "owner_only_file", "path": key_path_a1},
                "stream": "openai_responses",
                "forward_headers": ["content-type"],
                "max_request_bytes": 4096,
                "max_response_bytes": 4096,
                "max_in_flight": 1,
                "requests_per_minute": null,
                "idle_timeout_seconds": 1
            },
            {
                "name": "responses_a2",
                "tenant": "default",
                "account": "a2",
                "account_sharing_key": null,
                "method": "post",
                "path": "/v1/responses-a2",
                "destination": "https://provider.invalid/a2",
                "secret": {"backend": "owner_only_file", "path": key_path_a2},
                "stream": "openai_responses",
                "forward_headers": ["content-type"],
                "max_request_bytes": 4096,
                "max_response_bytes": 4096,
                "max_in_flight": 1,
                "requests_per_minute": null,
                "idle_timeout_seconds": 1
            }
        ]
    }))
    .unwrap();
    let mut gateway = Gateway::open(gw_cfg).unwrap();
    gateway.set_test_wire_base(format!("http://{mock_addr}"));
    let outbox_path = gateway.config().state_dir.join("outbox.sqlite");
    let records_ref = gateway.inner.passthrough.records_handle();
    let queue_conn = rusqlite::Connection::open(
        gateway
            .config()
            .state_dir
            .join(symbiotic_ai_runtime::QUEUE_DATABASE),
    )
    .unwrap();
    queue_conn
        .execute_batch(
            "CREATE TRIGGER fail_cooldown_insert BEFORE INSERT ON queue_cooldowns BEGIN SELECT RAISE(ABORT, 'simulated queue disk full'); END;",
        )
        .unwrap();
    drop(queue_conn);

    let cli_listener = bind(&gateway).unwrap().unwrap();
    let pass_listener = crate::passthrough::bind(&gateway).unwrap();
    let (stop_tx, stop_rx) = tokio::sync::watch::channel(false);
    let pass_stop_tx = stop_tx.clone();
    let mut pass_stop_rx = stop_rx.clone();
    let pass_gw = gateway.clone();
    let pass_task = tokio::spawn(async move {
        let res = crate::passthrough::serve_until(
            pass_gw,
            pass_listener,
            async move {
                while !*pass_stop_rx.borrow() {
                    if pass_stop_rx.changed().await.is_err() {
                        break;
                    }
                }
                Ok(())
            },
            crate::passthrough::current_uid(),
        )
        .await;
        let _ = pass_stop_tx.send(true);
        res
    });
    let cli_stop_tx = stop_tx.clone();
    let mut cli_stop_rx = stop_rx;
    let cli_task = tokio::spawn(async move {
        let res = serve_until(
            gateway,
            cli_listener,
            async move {
                while !*cli_stop_rx.borrow() {
                    if cli_stop_rx.changed().await.is_err() {
                        break;
                    }
                }
                Ok(())
            },
            false,
        )
        .await;
        let _ = cli_stop_tx.send(true);
        res
    });

    // Wait for startup health snapshot before breaking the health directory.
    let init_health_deadline = tokio::time::Instant::now() + Duration::from_secs(3);
    loop {
        if let Ok(bytes) = fs::read(&health_path)
            && let Ok(val) = serde_json::from_slice::<serde_json::Value>(&bytes)
            && val["state"] == "running"
        {
            break;
        }
        assert!(
            tokio::time::Instant::now() < init_health_deadline,
            "startup health.json was not written"
        );
        tokio::time::sleep(Duration::from_millis(20)).await;
    }
    // Force running health snapshot writes (cooldown_changes, pass.changed, heartbeat) to fail
    // with ENOENT while cooldown persistence also fails.
    fs::rename(&health_dir, &health_dir_bak).unwrap();

    let err1 = HarnessClient::invoke(
        &cli_sock,
        &ws,
        Some("job-cooldown-write-fail-1"),
        InvokeRequest {
            family: "agy".into(),
            model: None,
            mode: Mode::Stateless,
            prompt: "first".into(),
            system_prompt_append: None,
            json_schema: None,
            timeout_secs: Some(10),
            mcp_tools: vec![],
        },
    )
    .await
    .expect_err(
        "failed cooldown persistence must fail the invocation with cooldown_persist_failed",
    );
    let msg1 = err1.to_string();
    assert!(
        msg1.contains("cooldown_persist_failed")
            && msg1.contains("durable cooldown persistence failed")
            && msg1.contains("request_id=cli-"),
        "expected cooldown_persist_failed with request_id, got: {msg1}"
    );

    let outbox_conn = rusqlite::Connection::open(&outbox_path).unwrap();
    let status_row: (i64, String) = outbox_conn
        .query_row(
            "SELECT json_extract(record, '$.status'), request_id FROM outbox",
            [],
            |r| Ok((r.get(0)?, r.get(1)?)),
        )
        .unwrap();
    assert_eq!(status_row.0, 502);
    drop(outbox_conn);

    // Give the background cooldown_changes watcher a moment to observe the failed health write.
    tokio::time::sleep(Duration::from_millis(50)).await;
    assert!(
        !pass_task.is_finished() && !cli_task.is_finished(),
        "neither listener may exit when a running health snapshot write fails"
    );

    let err2 = HarnessClient::invoke(
        &cli_sock,
        &ws,
        Some("job-cooldown-write-fail-2"),
        InvokeRequest {
            family: "agy".into(),
            model: None,
            mode: Mode::Stateless,
            prompt: "second".into(),
            system_prompt_append: None,
            json_schema: None,
            timeout_secs: Some(10),
            mcp_tools: vec![],
        },
    )
    .await
    .expect_err("subsequent dispatch must be refused once cooldown persistence failed");
    let msg2 = err2.to_string();
    assert!(
        msg2.contains("cooldown_persist_failed") && msg2.contains("dispatch refused"),
        "expected pre-dispatch cooldown_persist_failed refusal, got: {msg2}"
    );
    assert_eq!(
        fs::read_to_string(&invocations_log)
            .unwrap()
            .lines()
            .count(),
        1,
        "second dispatch must never spawn CLI after cooldown persistence failure"
    );

    // Even when quota is also exhausted on default/a1, cooldown_persist_failed (HTTP 503) must
    // take precedence over quota_exhausted (HTTP 402).
    let now_quota = chrono::Utc::now();
    let reset_quota = now_quota + chrono::Duration::hours(2);
    records_ref
        .budgets(&serde_json::json!([{
            "account": "default/a1",
            "name": "codex.secondary",
            "limit": 100.0,
            "spent": 100.0,
            "state": "exhausted",
            "over_limit_allowed": false,
            "reading": {
                "name": "codex.secondary",
                "unit": "percent",
                "used": 100.0,
                "remaining": 0.0,
                "limit": 100.0,
                "window_minutes": 10080,
                "read_at": now_quota,
                "resets_at": reset_quota
            },
            "updated": now_quota
        }]))
        .unwrap();

    // Shared HTTP passthrough on the affected account must return HTTP 503 with cooldown_persist_failed
    // and send zero upstream requests.
    let mut pass_stream_a1 = tokio::net::UnixStream::connect(&pass_sock).await.unwrap();
    pass_stream_a1
        .write_all(
            b"POST /v1/responses-a1 HTTP/1.1\r\nHost: localhost\r\nContent-Type: application/json\r\nContent-Length: 14\r\n\r\n{\"model\":\"m1\"}",
        )
        .await
        .unwrap();
    let mut resp_a1 = Vec::new();
    pass_stream_a1.read_to_end(&mut resp_a1).await.unwrap();
    let text_a1 = String::from_utf8_lossy(&resp_a1);
    assert!(
        text_a1.starts_with("HTTP/1.1 503 ")
            && text_a1.contains(r#"{"error":{"code":"cooldown_persist_failed"}}"#),
        "affected HTTP passthrough must return HTTP 503 cooldown_persist_failed even if quota is exhausted, got: {text_a1}"
    );
    assert_eq!(
        a1_hits.load(Ordering::SeqCst),
        0,
        "HTTP passthrough must send zero upstream requests on affected account"
    );
    // Outbox record for the HTTP cooldown refusal must carry status=503, refused="cooldown_persist_failed",
    // and usage=null so Core daily reconcile classifies it as refused rather than missing_usage.
    let refusal_deadline = tokio::time::Instant::now() + Duration::from_secs(3);
    let refusal_row: (i64, Option<String>, serde_json::Value) = loop {
        let conn = rusqlite::Connection::open(&outbox_path).unwrap();
        let found: Option<String> = conn
            .query_row(
                "SELECT record FROM outbox WHERE json_extract(record, '$.route') = 'responses_a1' ORDER BY seq DESC LIMIT 1",
                [],
                |r| r.get(0),
            )
            .ok();
        if let Some(raw) = found {
            let val: serde_json::Value = serde_json::from_str(&raw).unwrap();
            break (
                val["status"].as_i64().unwrap(),
                val["refused"].as_str().map(str::to_owned),
                val["usage"].clone(),
            );
        }
        assert!(
            tokio::time::Instant::now() < refusal_deadline,
            "timed out waiting for responses_a1 503 record in outbox.sqlite"
        );
        tokio::time::sleep(Duration::from_millis(20)).await;
    };
    assert_eq!(refusal_row.0, 503);
    assert_eq!(
        refusal_row.1.as_deref(),
        Some("cooldown_persist_failed"),
        "HTTP 503 cooldown_persist_failed must record refused=\"cooldown_persist_failed\""
    );
    assert!(
        refusal_row.2.is_null(),
        "HTTP cooldown refusal must record usage=null, got: {}",
        refusal_row.2
    );

    // Independent native CLI account a2 (claude) must continue working normally even while health writes fail.
    let ok_cli_a2 = HarnessClient::invoke(
        &cli_sock,
        &ws,
        Some("job-independent-a2-cli"),
        InvokeRequest {
            family: "claude".into(),
            model: None,
            mode: Mode::Stateless,
            prompt: "independent".into(),
            system_prompt_append: None,
            json_schema: None,
            timeout_secs: Some(10),
            mcp_tools: vec![],
        },
    )
    .await
    .expect("independent native account a2 must still admit requests");
    assert_eq!(ok_cli_a2.status, "success");
    assert_eq!(ok_cli_a2.response, "independent-cli-ok");

    // Independent HTTP passthrough route responses_a2 must continue reaching upstream normally.
    let mut pass_stream_a2 = tokio::net::UnixStream::connect(&pass_sock).await.unwrap();
    pass_stream_a2
        .write_all(
            b"POST /v1/responses-a2 HTTP/1.1\r\nHost: localhost\r\nContent-Type: application/json\r\nContent-Length: 14\r\n\r\n{\"model\":\"m2\"}",
        )
        .await
        .unwrap();
    let mut resp_a2 = Vec::new();
    pass_stream_a2.read_to_end(&mut resp_a2).await.unwrap();
    let text_a2 = String::from_utf8_lossy(&resp_a2);
    assert!(
        text_a2.starts_with("HTTP/1.1 200 "),
        "independent HTTP passthrough route must succeed with 200, got: {text_a2}"
    );
    assert_eq!(
        a2_hits.load(Ordering::SeqCst),
        1,
        "independent HTTP passthrough route must reach upstream"
    );
    assert!(
        !pass_task.is_finished() && !cli_task.is_finished(),
        "neither listener may exit after running health publication failures"
    );

    // Restore the health directory and trigger an update via a2 rate-limit headers so health.json recovers.
    fs::rename(&health_dir_bak, &health_dir).unwrap();
    let mut pass_stream_a2_recover = tokio::net::UnixStream::connect(&pass_sock).await.unwrap();
    pass_stream_a2_recover
        .write_all(
            b"POST /v1/responses-a2 HTTP/1.1\r\nHost: localhost\r\nContent-Type: application/json\r\nContent-Length: 14\r\n\r\n{\"model\":\"m2\"}",
        )
        .await
        .unwrap();
    let mut resp_a2_recover = Vec::new();
    pass_stream_a2_recover
        .read_to_end(&mut resp_a2_recover)
        .await
        .unwrap();
    assert!(String::from_utf8_lossy(&resp_a2_recover).starts_with("HTTP/1.1 200 "));
    assert_eq!(a2_hits.load(Ordering::SeqCst), 2);

    // Health snapshot must recover to "running", mark only responses_a1 unavailable with
    // admission_error="cooldown_persist_failed", and keep responses_a2 healthy.
    let health_deadline = tokio::time::Instant::now() + Duration::from_secs(3);
    let mut published_health: Option<serde_json::Value> = None;
    while tokio::time::Instant::now() < health_deadline {
        if let Ok(bytes) = fs::read(&health_path)
            && let Ok(val) = serde_json::from_slice::<serde_json::Value>(&bytes)
            && val["routes"]
                .as_array()
                .and_then(|arr| arr.iter().find(|r| r["name"] == "responses_a1"))
                .and_then(|r| r["admission_error"].as_str())
                == Some("cooldown_persist_failed")
        {
            published_health = Some(val);
            break;
        }
        tokio::time::sleep(Duration::from_millis(20)).await;
    }
    let health = published_health.expect(
        "health.json must recover and mark affected route admission_error=cooldown_persist_failed",
    );
    assert_eq!(health["state"], "running");
    let routes = health["routes"].as_array().unwrap();
    let r_a1 = routes.iter().find(|r| r["name"] == "responses_a1").unwrap();
    let r_a2 = routes.iter().find(|r| r["name"] == "responses_a2").unwrap();
    assert!(
        !r_a1["cooldown_until"].is_null(),
        "affected route must report intended cooldown_until alongside admission_error: {r_a1}"
    );
    assert!(
        r_a2.get("admission_error").is_none() && r_a2["cooldown_until"].is_null(),
        "independent route must stay healthy: {r_a2}"
    );

    let _ = stop_tx.send(true);
    mock_task.abort();
    pass_task.await.unwrap().unwrap();
    let stopped_health: serde_json::Value =
        serde_json::from_slice(&fs::read(&health_path).unwrap()).unwrap();
    assert_eq!(stopped_health["state"], "stopping");
    let stopped_a1 = stopped_health["routes"]
        .as_array()
        .unwrap()
        .iter()
        .find(|r| r["name"] == "responses_a1")
        .unwrap();
    assert_eq!(stopped_a1["admission_error"], "cooldown_persist_failed");
    assert!(
        matches!(cli_task.await.unwrap(), Err(GatewayError::StateUnavailable)),
        "clean shutdown must return StateUnavailable after cooldown persistence failure"
    );
}
