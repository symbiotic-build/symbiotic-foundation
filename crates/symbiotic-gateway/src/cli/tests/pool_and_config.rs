use super::*;

#[test]
fn driver_kind_deserializes_canonical_documented_names() {
    assert_eq!(
        serde_json::from_str::<DriverKind>(r#""agy-acp""#).unwrap(),
        DriverKind::AgyAcp
    );
    assert_eq!(
        serde_json::from_str::<DriverKind>(r#""agy-native""#).unwrap(),
        DriverKind::AgyNative
    );
    assert_eq!(
        serde_json::from_str::<DriverKind>(r#""agy-print""#).unwrap(),
        DriverKind::AgyPrint
    );
    assert_eq!(
        serde_json::from_str::<DriverKind>(r#""claude-print""#).unwrap(),
        DriverKind::Claude
    );
    assert_eq!(
        serde_json::from_str::<DriverKind>(r#""codex-exec""#).unwrap(),
        DriverKind::Codex
    );
}

#[test]
fn cli_config_rejects_duplicates_socket_collisions_and_agy_key_file() {
    let dir = tempfile::tempdir().unwrap();
    let cli = CliConfig {
        max_queue_wait_seconds: 0,
        socket_path: dir.path().join("cli.sock"),
        group_readable: false,
        peer_uid: None,
        max_connections: 16,
        runtime_root: dir.path().join("runtime"),
        egress_proxy: None,
        accounts: vec![
            test_account("a1", DriverKind::AgyAcp),
            test_account("a1", DriverKind::AgyPrint),
        ],
    };
    let cfg = base_gateway_config(dir.path(), cli);
    assert!(cfg.validate_routes().is_err());

    let colliding = CliConfig {
        max_queue_wait_seconds: 0,
        socket_path: dir.path().join("pass.sock"),
        group_readable: false,
        peer_uid: None,
        max_connections: 16,
        runtime_root: dir.path().join("runtime"),
        egress_proxy: None,
        accounts: vec![test_account("a1", DriverKind::AgyAcp)],
    };
    assert!(
        base_gateway_config(dir.path(), colliding)
            .validate_routes()
            .is_err()
    );

    let mut agy_with_key = test_account("a1", DriverKind::AgyAcp);
    agy_with_key.api_key_file = Some(dir.path().join("unused.key"));
    let key_cfg = CliConfig {
        max_queue_wait_seconds: 0,
        socket_path: dir.path().join("cli.sock"),
        group_readable: false,
        peer_uid: None,
        max_connections: 16,
        runtime_root: dir.path().join("runtime"),
        egress_proxy: None,
        accounts: vec![agy_with_key],
    };
    assert!(
        base_gateway_config(dir.path(), key_cfg)
            .validate_routes()
            .is_err()
    );
}

/// `passthrough.health_path` requires non-empty `passthrough.routes`.
#[test]
fn cli_config_rejects_passthrough_health_path_without_routes() {
    let dir = tempfile::tempdir().unwrap();
    let cli = CliConfig {
        max_queue_wait_seconds: 0,
        socket_path: dir.path().join("cli.sock"),
        group_readable: false,
        peer_uid: None,
        max_connections: 16,
        runtime_root: dir.path().join("runtime"),
        egress_proxy: None,
        accounts: vec![test_account("a1", DriverKind::AgyAcp)],
    };
    let mut cfg = base_gateway_config(dir.path(), cli);
    cfg.passthrough.health_path = Some(dir.path().join("health.json"));
    assert_eq!(
        cfg.validate_routes(),
        Err(GatewayError::InvalidRequest),
        "native-only configuration with empty passthrough.routes must reject health_path"
    );
    assert!(matches!(
        Gateway::open(cfg),
        Err(GatewayError::InvalidRequest)
    ));
}

#[tokio::test]
async fn cli_pool_classifies_unsupported_requests_and_accounts() {
    let dir = tempfile::tempdir().unwrap();
    let state_dir = dir.path().join("state");
    fs::create_dir_all(&state_dir).unwrap();
    fs::set_permissions(&state_dir, fs::Permissions::from_mode(0o700)).unwrap();

    let runtime = Runtime::open(RuntimeConfig {
        state_dir: Some(state_dir),
        ..RuntimeConfig::default()
    })
    .unwrap();

    let a1 = test_account("a1", DriverKind::AgyAcp);
    let a2 = test_account("a2", DriverKind::AgyPrint);
    let cli_cfg = CliConfig {
        max_queue_wait_seconds: 0,
        socket_path: dir.path().join("cli.sock"),
        group_readable: false,
        peer_uid: None,
        max_connections: 16,
        runtime_root: dir.path().join("runtime"),
        egress_proxy: None,
        accounts: vec![a1.clone(), a2.clone()],
    };
    let gw_cfg = base_gateway_config(dir.path(), cli_cfg);
    let records = Records::open(&gw_cfg, Arc::new(chrono::Utc::now)).unwrap();
    let pool = CliPool::open(&[a1, a2], &runtime).unwrap();

    let mut schema_req = test_invoke("agy", Mode::McpBridge);
    schema_req.json_schema = Some(serde_json::json!({"type":"object"}));
    let (code, _, _) = pool
        .acquire(&schema_req, &records, None)
        .await
        .err()
        .unwrap();
    assert_eq!(code, "unsupported_json_schema");

    let pool_print_only =
        CliPool::open(&[test_account("p1", DriverKind::AgyPrint)], &runtime).unwrap();
    let (code, _, _) = pool_print_only
        .acquire(&test_invoke("agy", Mode::McpBridge), &records, None)
        .await
        .err()
        .unwrap();
    assert_eq!(code, "unsupported_mode");

    let (code, _, _) = pool
        .acquire(
            &test_invoke("unknown-family", Mode::Stateless),
            &records,
            None,
        )
        .await
        .err()
        .unwrap();
    assert_eq!(code, "family_not_configured");
}

#[tokio::test]
async fn codex_cli_account_honors_quota_gate_refusal() {
    let dir = tempfile::tempdir().unwrap();
    let state_dir = dir.path().join("state");
    fs::create_dir_all(&state_dir).unwrap();
    fs::set_permissions(&state_dir, fs::Permissions::from_mode(0o700)).unwrap();
    let runtime = Runtime::open(RuntimeConfig {
        state_dir: Some(state_dir),
        ..RuntimeConfig::default()
    })
    .unwrap();

    let mut codex = test_account("codex-1", DriverKind::Codex);
    codex.family = "codex".into();
    let cli_cfg = CliConfig {
        max_queue_wait_seconds: 0,
        socket_path: dir.path().join("cli.sock"),
        group_readable: false,
        peer_uid: None,
        max_connections: 8,
        runtime_root: dir.path().join("runtime"),
        egress_proxy: None,
        accounts: vec![codex.clone()],
    };
    let gw_cfg = base_gateway_config(dir.path(), cli_cfg);
    let records = Records::open(&gw_cfg, Arc::new(chrono::Utc::now)).unwrap();
    let pool = CliPool::open(&[codex], &runtime).unwrap();

    records.observe(
        "default/codex-1",
        &[crate::records::Reading {
            name: "codex.weekly".into(),
            unit: "percent".into(),
            used: Some(100.0),
            remaining: Some(0.0),
            limit: Some(100.0),
            window_minutes: Some(10_080),
            resets_at: Some(chrono::Utc::now() + chrono::Duration::hours(2)),
            read_at: Some(chrono::Utc::now()),
        }],
        chrono::Utc::now(),
    );
    let (code, _, exhausted_acct) = pool
        .acquire(&test_invoke("codex", Mode::Stateless), &records, None)
        .await
        .err()
        .unwrap();
    assert_eq!(code, "quota_exhausted");
    assert_eq!(
        exhausted_acct,
        Some(QuotaRefusalScope {
            account: "default/codex-1".into(),
            default_model: None,
        })
    );
}

/// Sibling healthy account selection when another account fails cooldown persistence.
#[tokio::test]
async fn cli_pool_skips_cooldown_failed_account_and_selects_healthy_sibling() {
    let dir = tempfile::tempdir().unwrap();
    let state_dir = dir.path().join("state");
    fs::create_dir_all(&state_dir).unwrap();
    fs::set_permissions(&state_dir, fs::Permissions::from_mode(0o700)).unwrap();
    let runtime = Runtime::open(RuntimeConfig {
        state_dir: Some(state_dir),
        ..RuntimeConfig::default()
    })
    .unwrap();

    let a1 = test_account("agy-1", DriverKind::AgyPrint);
    let a2 = test_account("agy-2", DriverKind::AgyPrint);
    let cli_cfg = CliConfig {
        max_queue_wait_seconds: 0,
        socket_path: dir.path().join("cli.sock"),
        group_readable: false,
        peer_uid: None,
        max_connections: 8,
        runtime_root: dir.path().join("runtime"),
        egress_proxy: None,
        accounts: vec![a1.clone(), a2.clone()],
    };
    let gw_cfg = base_gateway_config(dir.path(), cli_cfg);
    let records = Records::open(&gw_cfg, Arc::new(chrono::Utc::now)).unwrap();
    let pool = CliPool::open(&[a1, a2], &runtime).unwrap();

    pool.slots[0]
        .admission
        .note_cooldown_write_failed()
        .await
        .unwrap();

    let lease = pool
        .acquire(&test_invoke("agy", Mode::Stateless), &records, None)
        .await
        .expect("healthy sibling agy-2 must remain selectable");
    assert_eq!(lease.account.id, "agy-2");
    drop(lease);

    pool.slots[1]
        .admission
        .note_cooldown_write_failed()
        .await
        .unwrap();
    let (code, _, _) = pool
        .acquire(&test_invoke("agy", Mode::Stateless), &records, None)
        .await
        .err()
        .expect("all accounts failed cooldown persistence must return cooldown_persist_failed");
    assert_eq!(code, "cooldown_persist_failed");
}

#[tokio::test]
async fn full_duplex_harness_and_gateway_cli_records_restart_unique_outbox_entry() {
    let dir = tempfile::tempdir().unwrap();
    let ws = dir.path().join("workspace");
    fs::create_dir_all(&ws).unwrap();
    fs::write(ws.join("note.txt"), "GATEWAY_HARNESS_OK").unwrap();

    let fake_agy = dir.path().join("fake-agy.sh");
    let script = r#"#!/bin/sh
while IFS= read -r line; do
  case "$line" in
*'"method":"initialize"'*)
  printf '%s\n' '{"jsonrpc":"2.0","id":1,"result":{"protocolVersion":1}}'
  ;;
*'"method":"session/new"'*)
  MCP_URL=$(printf '%s' "$line" | sed -n 's/.*"url":"\([^"]*\)".*/\1/p')
  TOKEN=$(printf '%s' "$line" | sed -n 's/.*"value":"Bearer \([^"]*\)".*/\1/p')
  printf '%s\n' '{"jsonrpc":"2.0","id":2,"result":{"sessionId":"s1"}}'
  ;;
*'"method":"session/set_model"'*)
  printf '%s\n' '{"jsonrpc":"2.0","id":3,"result":{}}'
  ;;
*'"method":"session/prompt"'*)
  RESP=$(python3 -c 'import sys,urllib.request
req=urllib.request.Request(sys.argv[1], data=sys.argv[2].encode(), headers={"Authorization":"Bearer "+sys.argv[3],"Content-Type":"application/json"}, method="POST")
print(urllib.request.urlopen(req).read().decode(), end="")' "$MCP_URL" '{"jsonrpc":"2.0","id":"mcp-1","method":"tools/call","params":{"name":"read_file","arguments":{"path":"note.txt"}}}' "$TOKEN")
  TEXT=$(printf '%s' "$RESP" | sed -n 's/.*"text":"\([^"]*\)".*/\1/p')
  printf '{"jsonrpc":"2.0","id":4,"result":{"stopReason":"end_turn","response":"%s","usage":{"inputTokens":9,"outputTokens":4,"totalTokens":13}}}\n' "$TEXT"
  ;;
  esac
done
"#;
    fs::write(&fake_agy, script).unwrap();
    make_program(&fake_agy);

    let sock_dir = dir.path().join("sock");
    fs::create_dir_all(&sock_dir).unwrap();
    fs::set_permissions(&sock_dir, fs::Permissions::from_mode(0o700)).unwrap();

    let mut acc = test_account("agy-1", DriverKind::AgyAcp);
    use_binary(&mut acc, fake_agy);
    acc.default_model = Some("gemini-4-carbon-low".into());

    let cfg = base_gateway_config(
        dir.path(),
        CliConfig {
            max_queue_wait_seconds: 0,
            socket_path: sock_dir.join("harness.sock"),
            group_readable: false,
            peer_uid: None,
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
        Some("run-gateway-cli-1"),
        InvokeRequest {
            family: "agy".into(),
            model: None,
            mode: Mode::McpBridge,
            prompt: "read note.txt".into(),
            system_prompt_append: None,
            json_schema: None,
            timeout_secs: Some(10),
            mcp_tools: vec![],
        },
    )
    .await
    .unwrap();

    assert_eq!(res.response, "GATEWAY_HARNESS_OK");
    assert_eq!(res.usage.total_tokens, 13);

    gateway
        .cli_state()
        .unwrap()
        .records
        .outbox
        .flush()
        .await
        .unwrap();
    let first = gateway
        .cli_state()
        .unwrap()
        .records
        .outbox
        .first()
        .await
        .unwrap();
    let (seq_key, record_json) = first.expect("expected request record in outbox");
    let parsed: serde_json::Value = serde_json::from_str(&record_json).unwrap();
    assert!(parsed["request_id"].as_str().unwrap().starts_with("cli-"));
    assert_ne!(seq_key, 0);
    assert_eq!(parsed["route"], "cli:agy");
    assert_eq!(parsed["account"], "default/agy-1");
    assert_eq!(parsed["usage"]["normalized"]["input_tokens"], 9);
    assert_eq!(parsed["usage"]["provider"]["inputTokens"], 9);

    let _ = stop_tx.send(());
    srv_task.await.unwrap().unwrap();
    drop(gateway);

    // Accepted #14: Reopen Gateway on the SAME state_dir and send a SECOND request with the
    // exact same caller run attribution; both must be persisted under distinct cli-... IDs.
    let gateway2 = Gateway::open(cfg.clone()).unwrap();
    let listener2 = bind(&gateway2).unwrap().unwrap();
    let (stop_tx2, mut stop_rx2) = tokio::sync::oneshot::channel::<()>();
    let gw2_clone = gateway2.clone();
    let srv_task2 = tokio::spawn(async move {
        serve_until(
            gw2_clone,
            listener2,
            async move {
                let _ = (&mut stop_rx2).await;
                Ok(())
            },
            false,
        )
        .await
    });

    let res2 = HarnessClient::invoke(
        &cfg.cli.as_ref().unwrap().socket_path,
        &ws,
        Some("run-gateway-cli-1"),
        InvokeRequest {
            family: "agy".into(),
            model: None,
            mode: Mode::McpBridge,
            prompt: "read note.txt again".into(),
            system_prompt_append: None,
            json_schema: None,
            timeout_secs: Some(10),
            mcp_tools: vec![],
        },
    )
    .await
    .unwrap();
    assert_eq!(res2.response, "GATEWAY_HARNESS_OK");

    let outbox = &gateway2.cli_state().unwrap().records.outbox;
    outbox.flush().await.unwrap();
    let (seq1, row1_json) = outbox.first().await.unwrap().expect("missing first row");
    outbox.delete(seq1).await.unwrap();
    let (seq2, row2_json) = outbox.first().await.unwrap().expect("missing second row");
    assert_ne!(seq1, seq2);
    let p1: serde_json::Value = serde_json::from_str(&row1_json).unwrap();
    let p2: serde_json::Value = serde_json::from_str(&row2_json).unwrap();
    assert_ne!(p1["request_id"], p2["request_id"]);
    assert_eq!(p1["job_id"], "run-gateway-cli-1");
    assert_eq!(p2["job_id"], "run-gateway-cli-1");

    let _ = stop_tx2.send(());
    srv_task2.await.unwrap().unwrap();
}

#[test]
fn cli_config_validates_shared_account_policies_with_passthrough() {
    let dir = tempfile::tempdir().unwrap();
    let key_path = dir.path().join("key");
    fs::write(&key_path, "secret-token").unwrap();
    fs::set_permissions(&key_path, fs::Permissions::from_mode(0o600)).unwrap();

    let make_cfg = |rpm: Option<u32>, route_max: usize, cli_max: usize| -> GatewayConfig {
        let mut acc = test_account("shared-1", DriverKind::AgyPrint);
        acc.tenant = "tenant".into();
        acc.max_in_flight = cli_max;
        let mut cfg: GatewayConfig = serde_json::from_value(serde_json::json!({
            "state_dir": dir.path().join("state"),
            "core_socket_path": dir.path().join("core.sock"),
            "max_secret_bytes": 4096,
            "max_header_bytes": 65536,
            "io_timeout_seconds": 2,
            "passthrough": {
                "socket_path": dir.path().join("pass.sock"),
                "max_connections": 8,
                "routes": [{
                    "name": "responses",
                    "tenant": "tenant",
                    "account": "shared-1",
                    "account_sharing_key": null,
                    "method": "post",
                    "path": "/v1/responses",
                    "destination": "https://provider.invalid/answer",
                    "secret": {"backend": "owner_only_file", "path": key_path},
                    "stream": "openai_responses",
                    "forward_headers": ["content-type"],
                    "max_request_bytes": 4096,
                    "max_response_bytes": 4096,
                    "max_in_flight": route_max,
                    "requests_per_minute": rpm,
                    "idle_timeout_seconds": 1
                }]
            }
        }))
        .unwrap();
        cfg.cli = Some(CliConfig {
            max_queue_wait_seconds: 0,
            socket_path: dir.path().join("cli.sock"),
            group_readable: false,
            peer_uid: None,
            max_connections: 16,
            runtime_root: dir.path().join("runtime"),
            egress_proxy: None,
            accounts: vec![acc],
        });
        cfg
    };

    assert!(make_cfg(Some(10), 2, 2).validate_routes().is_err());
    assert!(make_cfg(None, 2, 1).validate_routes().is_err());

    let matching = make_cfg(None, 2, 2);
    matching.validate_routes().unwrap();
    let state_dir = matching.state_dir.clone();
    fs::create_dir_all(&state_dir).unwrap();
    fs::set_permissions(&state_dir, fs::Permissions::from_mode(0o700)).unwrap();
    Gateway::open(matching).unwrap();
}

#[tokio::test]
async fn full_duplex_harness_and_gateway_cli_transfers_escape_heavy_2mib_write_file() {
    let dir = tempfile::tempdir().unwrap();
    let ws = dir.path().join("workspace");
    fs::create_dir_all(&ws).unwrap();

    let content = "\u{0001}".repeat(2 * 1024 * 1024);
    let expected_bytes = content.as_bytes().to_vec();
    let rpc_req = serde_json::json!({
        "jsonrpc": "2.0",
        "id": 99,
        "method": "tools/call",
        "params": {
            "name": "write_file",
            "arguments": {
                "path": "escape.dat",
                "content": content
            }
        }
    });
    let payload_file = dir.path().join("mcp-write-2mib.json");
    fs::write(&payload_file, serde_json::to_vec(&rpc_req).unwrap()).unwrap();

    let fake_agy = dir.path().join("fake-agy-2mib.sh");
    let script = format!(
        r#"#!/bin/sh
while IFS= read -r line; do
  case "$line" in
*'"method":"initialize"'*)
  printf '%s\n' '{{"jsonrpc":"2.0","id":1,"result":{{"protocolVersion":1}}}}'
  ;;
*'"method":"session/new"'*)
  MCP_URL=$(printf '%s' "$line" | sed -n 's/.*"url":"\([^"]*\)".*/\1/p')
  TOKEN=$(printf '%s' "$line" | sed -n 's/.*"value":"Bearer \([^"]*\)".*/\1/p')
  printf '%s\n' '{{"jsonrpc":"2.0","id":2,"result":{{"sessionId":"s1"}}}}'
  ;;
*'"method":"session/set_model"'*)
  printf '%s\n' '{{"jsonrpc":"2.0","id":3,"result":{{}}}}'
  ;;
*'"method":"session/prompt"'*)
  RESP=$(python3 -c 'import sys,urllib.request
with open(sys.argv[3],"rb") as f: data=f.read()
req=urllib.request.Request(sys.argv[1], data=data, headers={{"Authorization":"Bearer "+sys.argv[2],"Content-Type":"application/json"}}, method="POST")
print(urllib.request.urlopen(req).read().decode(), end="")' "$MCP_URL" "$TOKEN" "{payload}")
  IS_ERR=$(printf '%s' "$RESP" | sed -n 's/.*"isError":\([a-z]*\).*/\1/p')
  TEXT=$(printf '%s' "$RESP" | sed -n 's/.*"text":"\([^"]*\)".*/\1/p')
  printf '{{"jsonrpc":"2.0","id":4,"result":{{"stopReason":"end_turn","response":"isError=%s text=%s","usage":{{"inputTokens":1,"outputTokens":1,"totalTokens":2}}}}}}\n' "$IS_ERR" "$TEXT"
  ;;
  esac
done
"#,
        payload = payload_file.display()
    );
    fs::write(&fake_agy, script).unwrap();
    make_program(&fake_agy);

    let sock_dir = dir.path().join("sock");
    fs::create_dir_all(&sock_dir).unwrap();
    fs::set_permissions(&sock_dir, fs::Permissions::from_mode(0o700)).unwrap();

    let mut acc = test_account("agy-2mib", DriverKind::AgyAcp);
    use_binary(&mut acc, fake_agy);
    acc.default_model = Some("gemini-4-carbon-low".into());
    let cfg = base_gateway_config(
        dir.path(),
        CliConfig {
            max_queue_wait_seconds: 0,
            socket_path: sock_dir.join("harness.sock"),
            group_readable: false,
            peer_uid: None,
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
        Some("run-2mib-write"),
        InvokeRequest {
            family: "agy".into(),
            model: None,
            mode: Mode::McpBridge,
            prompt: "write escape.dat".into(),
            system_prompt_append: None,
            json_schema: None,
            timeout_secs: Some(20),
            mcp_tools: vec![],
        },
    )
    .await
    .unwrap();

    assert_eq!(
        res.response,
        "isError=false text=wrote 2097152 bytes to escape.dat"
    );
    assert_eq!(fs::read(ws.join("escape.dat")).unwrap(), expected_bytes);

    let _ = stop_tx.send(());
    srv_task.await.unwrap().unwrap();
}

#[tokio::test]
async fn full_duplex_harness_substitutes_compact_error_when_tool_reply_exceeds_frame_limit() {
    let dir = tempfile::tempdir().unwrap();
    let ws = dir.path().join("workspace");
    fs::create_dir_all(&ws).unwrap();

    // 9 files under 2 MiB each produce > 17 MiB total (> 16 MiB frame limit) from search_files.
    let line_payload = format!("needle {}\n", "x".repeat(1_950_000));
    for i in 0..9 {
        fs::write(ws.join(format!("big-{i}.txt")), &line_payload).unwrap();
    }

    let rpc_req = serde_json::json!({
        "jsonrpc": "2.0",
        "id": 77,
        "method": "tools/call",
        "params": {
            "name": "search_files",
            "arguments": {
                "pattern": "needle"
            }
        }
    });
    let payload_file = dir.path().join("mcp-oversized-search.json");
    fs::write(&payload_file, serde_json::to_vec(&rpc_req).unwrap()).unwrap();

    let fake_agy = dir.path().join("fake-agy-oversized.sh");
    let resp_capture = dir.path().join("tool-resp.json");
    let status_capture = dir.path().join("tool-status.txt");
    let script = format!(
        r#"#!/bin/sh
while IFS= read -r line; do
  case "$line" in
*'"method":"initialize"'*)
  printf '%s\n' '{{"jsonrpc":"2.0","id":1,"result":{{"protocolVersion":1}}}}'
  ;;
*'"method":"session/new"'*)
  MCP_URL=$(printf '%s' "$line" | sed -n 's/.*"url":"\([^"]*\)".*/\1/p')
  TOKEN=$(printf '%s' "$line" | sed -n 's/.*"value":"Bearer \([^"]*\)".*/\1/p')
  printf '%s\n' '{{"jsonrpc":"2.0","id":2,"result":{{"sessionId":"s1"}}}}'
  ;;
*'"method":"session/set_model"'*)
  printf '%s\n' '{{"jsonrpc":"2.0","id":3,"result":{{}}}}'
  ;;
*'"method":"session/prompt"'*)
  python3 -c 'import sys,urllib.error,urllib.request
with open(sys.argv[3],"rb") as f: data=f.read()
req=urllib.request.Request(sys.argv[1], data=data, headers={{"Authorization":"Bearer "+sys.argv[2],"Content-Type":"application/json"}}, method="POST")
try:
 r=urllib.request.urlopen(req); code=r.status; body=r.read()
except urllib.error.HTTPError as e:
 code=e.code; body=e.read()
with open(sys.argv[4],"wb") as f: f.write(body)
with open(sys.argv[5],"w") as f: f.write(str(code))' "$MCP_URL" "$TOKEN" "{payload}" "{capture}" "{status_capture}"
  printf '{{"jsonrpc":"2.0","id":4,"result":{{"stopReason":"end_turn","response":"captured-compact-error","usage":{{"inputTokens":1,"outputTokens":1,"totalTokens":2}}}}}}\n'
  ;;
  esac
done
"#,
        payload = payload_file.display(),
        capture = resp_capture.display(),
        status_capture = status_capture.display(),
    );
    fs::write(&fake_agy, script).unwrap();
    make_program(&fake_agy);

    let sock_dir = dir.path().join("sock");
    fs::create_dir_all(&sock_dir).unwrap();
    fs::set_permissions(&sock_dir, fs::Permissions::from_mode(0o700)).unwrap();

    let mut acc = test_account("agy-oversized", DriverKind::AgyAcp);
    use_binary(&mut acc, fake_agy);
    acc.default_model = Some("gemini-4-carbon-low".into());
    let cfg = base_gateway_config(
        dir.path(),
        CliConfig {
            max_queue_wait_seconds: 0,
            socket_path: sock_dir.join("harness.sock"),
            group_readable: false,
            peer_uid: None,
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
        Some("run-oversized-reply"),
        InvokeRequest {
            family: "agy".into(),
            model: None,
            mode: Mode::McpBridge,
            prompt: "trigger oversized search reply".into(),
            system_prompt_append: None,
            json_schema: None,
            timeout_secs: Some(20),
            mcp_tools: vec![],
        },
    )
    .await
    .unwrap();

    assert_eq!(res.response, "captured-compact-error");
    assert_eq!(
        fs::read_to_string(&status_capture).unwrap().trim(),
        "200",
        "oversized tool reply fallback must return HTTP 200 JSON-RPC error"
    );
    let captured: serde_json::Value =
        serde_json::from_slice(&fs::read(&resp_capture).unwrap()).unwrap();
    assert_eq!(
        captured,
        serde_json::json!({
            "jsonrpc": "2.0",
            "id": 77,
            "error": {
                "code": -32000,
                "message": "tool_response_too_large"
            }
        })
    );

    let _ = stop_tx.send(());
    srv_task.await.unwrap().unwrap();
}

#[tokio::test]
async fn gateway_cli_socket_enforces_saturation_and_cooldown_refusals() {
    let dir = tempfile::tempdir().unwrap();
    let ws = dir.path().join("workspace");
    fs::create_dir_all(&ws).unwrap();
    let started_dir = dir.path().join("started");
    fs::create_dir_all(&started_dir).unwrap();
    let release_dir = dir.path().join("release");
    fs::create_dir_all(&release_dir).unwrap();

    let fake_agy = dir.path().join("fake-agy-sat.sh");
    let script = format!(
        r#"#!/bin/sh
mkdir -p "{started}" "{release}"
case "$(cat)" in
  *fail-first*)
touch "{started}/fail"
while [ ! -f "{release}/fail_go" ]; do sleep 0.05; done
printf '%s\n' '{{"event":"step_update","step_update":{{"step_index":1,"state":"ACTIVE","usage":{{"input_tokens":3,"output_tokens":2,"total_tokens":5}}}}}}'
exit 1
;;
  *)
touch "{started}/ok"
while [ ! -f "{release}/ok_go" ]; do sleep 0.05; done
printf '%s\n' '{{"event":"result","result":{{"status":"SUCCESS","response":"OK","duration_seconds":0.1,"num_turns":1,"usage":{{"input_tokens":3,"output_tokens":2,"total_tokens":5}}}}}}'
;;
esac
"#,
        started = started_dir.display(),
        release = release_dir.display()
    );
    fs::write(&fake_agy, script).unwrap();
    make_program(&fake_agy);

    let sock_dir = dir.path().join("sock");
    fs::create_dir_all(&sock_dir).unwrap();
    fs::set_permissions(&sock_dir, fs::Permissions::from_mode(0o700)).unwrap();

    let mut acc = test_account("agy-sat", DriverKind::AgyPrint);
    use_binary(&mut acc, fake_agy);
    acc.max_in_flight = 2;
    acc.cooldown_secs = 30;
    let cfg = base_gateway_config(
        dir.path(),
        CliConfig {
            max_queue_wait_seconds: 0,
            socket_path: sock_dir.join("harness.sock"),
            group_readable: false,
            peer_uid: None,
            max_connections: 16,
            runtime_root: dir.path().join("runtime"),
            egress_proxy: None,
            accounts: vec![acc],
        },
    );
    let sock_path = cfg.cli.as_ref().unwrap().socket_path.clone();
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

    let make_req = |label: &str, prompt: &str| {
        let sock = sock_path.clone();
        let ws_c = ws.clone();
        let run_label = label.to_string();
        let prompt_s = prompt.to_string();
        tokio::spawn(async move {
            HarnessClient::invoke(
                &sock,
                &ws_c,
                Some(&run_label),
                InvokeRequest {
                    family: "agy".into(),
                    model: None,
                    mode: Mode::Stateless,
                    prompt: prompt_s,
                    system_prompt_append: None,
                    json_schema: None,
                    timeout_secs: Some(10),
                    mcp_tools: vec![],
                },
            )
            .await
        })
    };

    let t_fail = make_req("sat-1", "fail-first");
    let t_ok = make_req("sat-2", "succeed-second");
    tokio::time::timeout(Duration::from_secs(5), async {
        while !started_dir.join("fail").exists() || !started_dir.join("ok").exists() {
            tokio::time::sleep(Duration::from_millis(20)).await;
        }
    })
    .await
    .unwrap();

    // While both slots are saturated, 3rd caller through real socket gets account_unavailable.
    let sat_err = make_req("sat-3", "extra")
        .await
        .unwrap()
        .unwrap_err()
        .to_string();
    assert!(
        sat_err.contains("account_unavailable:"),
        "expected account_unavailable while saturated, got: {sat_err}"
    );

    // Fail the first sibling deterministically BEFORE releasing the second sibling.
    fs::write(release_dir.join("fail_go"), b"go").unwrap();
    let fail_err = t_fail.await.unwrap().unwrap_err().to_string();
    assert!(
        fail_err.contains("driver_failed:"),
        "expected failing sibling error, got: {fail_err}"
    );

    // Now let the second sibling succeed; it must NOT clear the earlier failure cooldown.
    fs::write(release_dir.join("ok_go"), b"go").unwrap();
    let ok_res = t_ok.await.unwrap().unwrap();
    assert_eq!(ok_res.response, "OK");

    let cool_err = make_req("sat-4", "after-ok")
        .await
        .unwrap()
        .unwrap_err()
        .to_string();
    assert!(
        cool_err.contains("account_unavailable:"),
        "expected account_unavailable on cooldown after sibling success, got: {cool_err}"
    );

    let _ = stop_tx.send(());
    srv_task.await.unwrap().unwrap();
}

/// Clean shutdown drain and outbox flush barrier.
#[tokio::test]
async fn gateway_cli_clean_shutdown_drains_active_invocation_and_rejects_late_dispatch() {
    let dir = tempfile::tempdir().unwrap();
    let ws = dir.path().join("workspace");
    fs::create_dir_all(&ws).unwrap();
    let spawns_log = dir.path().join("spawns.log");

    let fake_agy = dir.path().join("fake-agy-drain.sh");
    let script = format!(
        r#"#!/bin/sh
echo "spawned" >> "{log}"
printf '%s\n' '{{"event":"step_update","step_update":{{"step_index":1,"state":"ACTIVE","usage":{{"input_tokens":5,"output_tokens":1,"total_tokens":6}}}}}}'
sleep 10
"#,
        log = spawns_log.display()
    );
    fs::write(&fake_agy, script).unwrap();
    make_program(&fake_agy);

    let sock_dir = dir.path().join("sock");
    fs::create_dir_all(&sock_dir).unwrap();
    fs::set_permissions(&sock_dir, fs::Permissions::from_mode(0o700)).unwrap();

    let mut acc = test_account("agy-drain", DriverKind::AgyPrint);
    use_binary(&mut acc, fake_agy);
    let cfg = base_gateway_config(
        dir.path(),
        CliConfig {
            max_queue_wait_seconds: 0,
            socket_path: sock_dir.join("harness.sock"),
            group_readable: false,
            peer_uid: None,
            max_connections: 16,
            runtime_root: dir.path().join("runtime"),
            egress_proxy: None,
            accounts: vec![acc],
        },
    );
    let sock_path = cfg.cli.as_ref().unwrap().socket_path.clone();
    let gateway = Gateway::open(cfg.clone()).unwrap();
    let listener = bind(&gateway).unwrap().unwrap();
    let (stop_tx, mut stop_rx) = tokio::sync::oneshot::channel::<()>();
    let (flush_ready_tx, flush_ready_rx) = tokio::sync::oneshot::channel::<()>();
    let gw_clone = gateway.clone();
    let mut srv_task = tokio::spawn(async move {
        serve_until_with_flush_hook(
            gw_clone,
            listener,
            async move {
                let _ = (&mut stop_rx).await;
                Ok(())
            },
            false,
            Some(flush_ready_tx),
        )
        .await
    });

    let open_raw = |run_label: &'static str| {
        let sock = sock_path.clone();
        async move {
            let stream = UnixStream::connect(&sock).await.unwrap();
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
            let http_req = Request::builder()
                .method(Method::POST)
                .uri(protocol::ROUTE)
                .header(hyper::header::HOST, "localhost")
                .header("content-type", "application/x-ndjson")
                .header(protocol::RUN, run_label)
                .body(StreamBody::new(body_stream))
                .unwrap();
            let resp = sender.send_request(http_req).await.unwrap();
            assert_eq!(resp.status(), StatusCode::OK);
            (tx, resp, conn_task)
        }
    };

    // 1. Start active invocation and observe its emitted Usage frame before shutting down.
    let (tx1, resp1, conn1) = open_raw("run-drain-1").await;
    let mut invoke_line = serde_json::to_vec(&ClientFrame::Invoke(InvokeRequest {
        family: "agy".into(),
        model: None,
        mode: Mode::Stateless,
        prompt: "wait for shutdown".into(),
        system_prompt_append: None,
        json_schema: None,
        timeout_secs: Some(20),
        mcp_tools: vec![],
    }))
    .unwrap();
    invoke_line.push(b'\n');
    tx1.send(Bytes::from(invoke_line)).await.unwrap();

    let mut reader1 = NdjsonReader::new(resp1.into_body(), MAX_NDJSON_FRAME_BYTES);
    tokio::time::timeout(Duration::from_secs(5), async {
        loop {
            let line = reader1
                .next_line()
                .await
                .unwrap()
                .expect("expected stream1 frames before shutdown");
            if let ServerFrame::Usage(u) = serde_json::from_str::<ServerFrame>(&line).unwrap()
                && u.input_tokens == 5
            {
                break;
            }
        }
    })
    .await
    .unwrap();

    // 2. Open a second request that has been accepted (HTTP 200) and awaits its Invoke frame.
    let (tx2, resp2, conn2) = open_raw("run-drain-pending").await;
    let mut reader2 = NdjsonReader::new(resp2.into_body(), MAX_NDJSON_FRAME_BYTES);

    // 3. Hold an independent SQLite write lock on outbox.sqlite before triggering shutdown so
    // serve_until cannot return until outbox flush actually commits the cancelled record.
    let outbox_db_path = cfg.state_dir.join("outbox.sqlite");
    let lock_conn = rusqlite::Connection::open(&outbox_db_path).unwrap();
    lock_conn.execute_batch("BEGIN IMMEDIATE;").unwrap();

    // Trigger clean shutdown while stream1 is active, stream2 is accepted pre-dispatch, and
    // outbox.sqlite is write-locked.
    let _ = stop_tx.send(());

    // Stream2 is unblocked inside shutdown drain -> must refuse pre-dispatch with `gateway_stopping`.
    let mut late_line = serde_json::to_vec(&ClientFrame::Invoke(InvokeRequest {
        family: "agy".into(),
        model: None,
        mode: Mode::Stateless,
        prompt: "late pending request".into(),
        system_prompt_append: None,
        json_schema: None,
        timeout_secs: Some(5),
        mcp_tools: vec![],
    }))
    .unwrap();
    late_line.push(b'\n');
    let _ = tx2.send(Bytes::from(late_line)).await;
    let err2 = tokio::time::timeout(Duration::from_secs(5), async {
        loop {
            let line = reader2
                .next_line()
                .await
                .unwrap()
                .expect("expected terminal frame on stream2");
            if let ServerFrame::Error { code, .. } =
                serde_json::from_str::<ServerFrame>(&line).unwrap()
            {
                break code;
            }
        }
    })
    .await
    .unwrap();
    assert_eq!(err2, "gateway_stopping");

    drop(tx2);
    drop(reader2);
    tokio::time::timeout(Duration::from_secs(2), conn2)
        .await
        .unwrap()
        .unwrap();

    // While the independent SQLite write transaction is still held, stream1's checked outbox
    // commit and serve_until shutdown drain must remain blocked rather than returning early.
    assert!(
        tokio::time::timeout(Duration::from_millis(200), &mut srv_task)
            .await
            .is_err(),
        "serve_until returned before outbox.sqlite write lock released"
    );
    lock_conn.execute_batch("ROLLBACK;").unwrap();
    drop(lock_conn);

    // Stream1 was already dispatched -> once outbox commits, must terminate with `driver_failed` (NOT gateway_stopping).
    let err1 = tokio::time::timeout(Duration::from_secs(5), async {
        loop {
            let line = reader1
                .next_line()
                .await
                .unwrap()
                .expect("expected terminal frame on stream1");
            if let ServerFrame::Error { code, message } =
                serde_json::from_str::<ServerFrame>(&line).unwrap()
            {
                break (code, message);
            }
        }
    })
    .await
    .unwrap();
    assert_eq!(
        err1.0, "driver_failed",
        "post-dispatch shutdown must signal uncertain work: {:?}",
        err1
    );

    drop(tx1);
    drop(reader1);
    tokio::time::timeout(Duration::from_secs(2), conn1)
        .await
        .unwrap()
        .unwrap();
    tokio::time::timeout(Duration::from_secs(2), flush_ready_rx)
        .await
        .unwrap()
        .unwrap();

    srv_task.await.unwrap().unwrap();

    // Immediately upon server return (before any subsequent calls), verify directly via a fresh
    // SQLite Connection that the cancelled record was committed before serve_until returned.
    let verify_conn = rusqlite::Connection::open(&outbox_db_path).unwrap();
    let rec_json: String = verify_conn
        .query_row(
            "SELECT record FROM outbox ORDER BY seq LIMIT 1",
            [],
            |row| row.get(0),
        )
        .expect(
            "shutdown must commit in-flight cancelled record to outbox.sqlite before returning",
        );
    let parsed: serde_json::Value = serde_json::from_str(&rec_json).unwrap();
    assert_eq!(parsed["status"], 499);
    assert_eq!(parsed["usage"]["normalized"]["input_tokens"], 5);

    // Post-exit connection is also refused, and exactly one child spawned.
    let _late_err = HarnessClient::invoke(
        &sock_path,
        &ws,
        Some("run-drain-after-exit"),
        InvokeRequest {
            family: "agy".into(),
            model: None,
            mode: Mode::Stateless,
            prompt: "after exit".into(),
            system_prompt_append: None,
            json_schema: None,
            timeout_secs: Some(5),
            mcp_tools: vec![],
        },
    )
    .await
    .unwrap_err();

    let spawns = fs::read_to_string(&spawns_log).unwrap();
    assert_eq!(spawns.lines().count(), 1);
}

#[tokio::test]
async fn gateway_cli_closed_codex_gate_throttles_core_lookups_after_offline_restart() {
    let dir = tempfile::tempdir().unwrap();
    let ws = dir.path().join("workspace");
    fs::create_dir_all(&ws).unwrap();

    let fake_codex = dir.path().join("fake-codex-offline.sh");
    fs::write(&fake_codex, "#!/bin/sh\necho should not run\nexit 1\n").unwrap();
    make_program(&fake_codex);

    let sock_dir = dir.path().join("sock");
    fs::create_dir_all(&sock_dir).unwrap();
    fs::set_permissions(&sock_dir, fs::Permissions::from_mode(0o700)).unwrap();

    let mut codex = test_account("codex-offline", DriverKind::Codex);
    codex.family = "codex".into();
    use_binary(&mut codex, fake_codex);

    let cfg = base_gateway_config(
        dir.path(),
        CliConfig {
            max_queue_wait_seconds: 0,
            socket_path: sock_dir.join("harness.sock"),
            group_readable: false,
            peer_uid: None,
            max_connections: 16,
            runtime_root: dir.path().join("runtime"),
            egress_proxy: None,
            accounts: vec![codex],
        },
    );

    // First open persists an exhausted observation in `gate`, then shuts down cleanly.
    {
        let gw = Gateway::open(cfg.clone()).unwrap();
        let now = chrono::Utc::now();
        gw.cli_state().unwrap().records.observe(
            "default/codex-offline",
            &[crate::records::Reading {
                name: "codex.weekly".into(),
                unit: "percent".into(),
                used: Some(100.0),
                remaining: Some(0.0),
                limit: Some(100.0),
                window_minutes: Some(10_080),
                resets_at: Some(now + chrono::Duration::hours(2)),
                read_at: Some(now),
            }],
            now,
        );
        gw.cli_state()
            .unwrap()
            .records
            .outbox
            .flush()
            .await
            .unwrap();
    }

    // Bind a counting Core socket that accepts and immediately drops connections (simulating failure).
    let core_attempts = Arc::new(AtomicUsize::new(0));
    let core_attempts_srv = core_attempts.clone();
    let core_listener =
        tokio::net::UnixListener::bind(cfg.core_socket_path.as_deref().unwrap()).unwrap();
    let core_task = tokio::spawn(async move {
        loop {
            let Ok((stream, _)) = core_listener.accept().await else {
                break;
            };
            core_attempts_srv.fetch_add(1, Ordering::SeqCst);
            drop(stream);
        }
    });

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

    for run_id in ["offline-1", "offline-2"] {
        let err = HarnessClient::invoke(
            &cfg.cli.as_ref().unwrap().socket_path,
            &ws,
            Some(run_id),
            InvokeRequest {
                family: "codex".into(),
                model: None,
                mode: Mode::Stateless,
                prompt: "hello".into(),
                system_prompt_append: None,
                json_schema: None,
                timeout_secs: Some(5),
                mcp_tools: vec![],
            },
        )
        .await
        .unwrap_err()
        .to_string();
        assert!(
            err.contains("quota_exhausted:"),
            "expected persisted quota_exhausted refusal, got: {err}"
        );
    }

    assert_eq!(
        core_attempts.load(Ordering::SeqCst),
        1,
        "restored closed gate must throttle failed Core lookups to at most 1 per 10s"
    );

    let _ = stop_tx.send(());
    srv_task.await.unwrap().unwrap();
    core_task.abort();
}

/// `invocation_timed_out` retains decoded partial usage on the durable receipt.
#[tokio::test]
async fn gateway_cli_emits_invocation_timed_out_and_preserves_usage() {
    let dir = tempfile::tempdir().unwrap();
    let ws = dir.path().join("workspace");
    fs::create_dir_all(&ws).unwrap();

    let fake_agy = dir.path().join("fake-agy-slow.sh");
    let script = r#"#!/bin/sh
printf '%s\n' '{"event":"step_update","step_update":{"step_index":1,"state":"ACTIVE","usage":{"input_tokens":7,"output_tokens":3,"total_tokens":10}}}'
sleep 10
"#;
    fs::write(&fake_agy, script).unwrap();
    make_program(&fake_agy);

    let sock_dir = dir.path().join("sock");
    fs::create_dir_all(&sock_dir).unwrap();
    fs::set_permissions(&sock_dir, fs::Permissions::from_mode(0o700)).unwrap();

    let mut acc = test_account("agy-slow", DriverKind::AgyPrint);
    use_binary(&mut acc, fake_agy);
    let cfg = base_gateway_config(
        dir.path(),
        CliConfig {
            max_queue_wait_seconds: 0,
            socket_path: sock_dir.join("harness.sock"),
            group_readable: false,
            peer_uid: None,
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

    let err = HarnessClient::invoke(
        &cfg.cli.as_ref().unwrap().socket_path,
        &ws,
        Some("run-timeout-1"),
        InvokeRequest {
            family: "agy".into(),
            model: None,
            mode: Mode::Stateless,
            prompt: "slow work".into(),
            system_prompt_append: None,
            json_schema: None,
            timeout_secs: Some(1),
            mcp_tools: vec![],
        },
    )
    .await
    .unwrap_err();
    let err_msg = err.to_string();
    assert!(
        err_msg.contains("invocation_timed_out:"),
        "expected invocation_timed_out code, got: {err_msg}"
    );

    gateway
        .cli_state()
        .unwrap()
        .records
        .outbox
        .flush()
        .await
        .unwrap();
    let (_, record_json) = gateway
        .cli_state()
        .unwrap()
        .records
        .outbox
        .first()
        .await
        .unwrap()
        .expect("expected request record in outbox");
    let parsed: serde_json::Value = serde_json::from_str(&record_json).unwrap();
    assert_eq!(parsed["status"], 504);
    assert_eq!(parsed["usage"]["normalized"]["input_tokens"], 7);

    let _ = stop_tx.send(());
    srv_task.await.unwrap().unwrap();
}

#[tokio::test]
async fn gateway_cli_codex_quota_refusal_via_core_socket_and_offline_recovery() {
    use tokio::io::{AsyncBufReadExt, AsyncWriteExt, BufReader};

    let dir = tempfile::tempdir().unwrap();
    let ws = dir.path().join("workspace");
    fs::create_dir_all(&ws).unwrap();

    let fake_codex = dir.path().join("fake-codex.sh");
    let script = r#"#!/bin/sh
cat >/dev/null
printf '%s\n' '{"type":"item.completed","item":{"type":"agent_message","text":"should not run when exhausted"}}'
printf '%s\n' '{"type":"turn.completed","usage":{"input_tokens":5,"output_tokens":2}}'
"#;
    fs::write(&fake_codex, script).unwrap();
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
            peer_uid: None,
            max_connections: 16,
            runtime_root: dir.path().join("runtime"),
            egress_proxy: None,
            accounts: vec![codex],
        },
    );
    // Core is initially offline when gateway opens and performs initial check.
    let gateway = Gateway::open(cfg.clone()).unwrap();
    let initial_closed = gateway
        .cli_state()
        .unwrap()
        .records
        .closed_native("default/codex-1")
        .await
        .unwrap();
    assert!(!initial_closed);

    // Bind Core later with an exhausted budget for default/codex-1.
    let core_sock = cfg.core_socket_path.clone().unwrap();
    let core_listener = tokio::net::UnixListener::bind(&core_sock).unwrap();
    let matched_lookups = Arc::new(AtomicUsize::new(0));
    let core_matched_lookups = Arc::clone(&matched_lookups);
    let core_task = tokio::spawn(async move {
        loop {
            let Ok((stream, _)) = core_listener.accept().await else {
                break;
            };
            let matched_count = Arc::clone(&core_matched_lookups);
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
                    let matched = req_val.get("call").and_then(|v| v.as_str())
                        == Some("budget.get")
                        && req_val.pointer("/args/account").and_then(|v| v.as_str())
                            == Some("default/codex-1");
                    if matched {
                        matched_count.fetch_add(1, Ordering::Relaxed);
                    }
                    let reset = chrono::Utc::now() + chrono::Duration::hours(2);
                    let now = chrono::Utc::now();
                    let budgets = if matched {
                        serde_json::json!([{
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
                        }])
                    } else {
                        serde_json::json!([])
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

    let err = HarnessClient::invoke(
        &cfg.cli.as_ref().unwrap().socket_path,
        &ws,
        Some("run-codex-quota-1"),
        InvokeRequest {
            family: "codex".into(),
            model: None,
            mode: Mode::Stateless,
            prompt: "hello".into(),
            system_prompt_append: None,
            json_schema: None,
            timeout_secs: Some(5),
            mcp_tools: vec![],
        },
    )
    .await
    .unwrap_err();
    let err_msg = err.to_string();
    assert!(
        err_msg.contains("quota_exhausted:"),
        "expected quota_exhausted refusal through gateway socket, got: {err_msg}"
    );

    gateway
        .cli_state()
        .unwrap()
        .records
        .outbox
        .flush()
        .await
        .unwrap();
    let (_, record_json) = gateway
        .cli_state()
        .unwrap()
        .records
        .outbox
        .first()
        .await
        .unwrap()
        .expect("expected 402 request record in outbox");
    let parsed: serde_json::Value = serde_json::from_str(&record_json).unwrap();
    assert_eq!(parsed["status"], 402);
    assert_eq!(parsed["refused"], "quota_exhausted");
    assert_eq!(parsed["account"], "default/codex-1");
    assert!(
        matched_lookups.load(Ordering::Relaxed) >= 1,
        "expected fake Core to serve at least one matched budget.get lookup"
    );

    let _ = stop_tx.send(());
    srv_task.await.unwrap().unwrap();
    core_task.abort();
}

#[test]
fn cli_group_readable_requires_explicit_peer_uid() {
    let dir = tempfile::tempdir().unwrap();
    let cfg = base_gateway_config(
        dir.path(),
        CliConfig {
            max_queue_wait_seconds: 0,
            socket_path: dir.path().join("harness.sock"),
            group_readable: true,
            peer_uid: None,
            max_connections: 8,
            runtime_root: dir.path().join("runtime"),
            egress_proxy: None,
            accounts: vec![test_account("codex-1", DriverKind::Codex)],
        },
    );
    assert!(matches!(
        Gateway::open(cfg),
        Err(GatewayError::InvalidRequest)
    ));
}

#[tokio::test]
async fn cli_peer_uid_refuses_foreign_uid_before_http2_handshake() {
    use tokio::io::{AsyncReadExt, AsyncWriteExt};

    let dir = tempfile::tempdir().unwrap();
    let sock_dir = dir.path().join("sock");
    fs::create_dir_all(&sock_dir).unwrap();
    fs::set_permissions(&sock_dir, fs::Permissions::from_mode(0o700)).unwrap();

    // Pick a UID strictly different from our own EUID so peer_cred refuses our connection.
    // SAFETY: geteuid has no preconditions and accesses no caller memory.
    let foreign_uid = unsafe { libc::geteuid() }.wrapping_add(1);
    let sock_path = sock_dir.join("harness.sock");
    let cfg = base_gateway_config(
        dir.path(),
        CliConfig {
            max_queue_wait_seconds: 0,
            socket_path: sock_path.clone(),
            group_readable: false,
            peer_uid: Some(foreign_uid),
            max_connections: 8,
            runtime_root: dir.path().join("runtime"),
            egress_proxy: None,
            accounts: vec![test_account("codex-1", DriverKind::Codex)],
        },
    );
    let gateway = Gateway::open(cfg).unwrap();
    let listener = crate::cli::bind(&gateway).unwrap().unwrap();
    let (stop_tx, stop_rx) = tokio::sync::oneshot::channel::<()>();
    let srv_task = tokio::spawn(async move {
        crate::cli::serve_until(
            gateway,
            listener,
            async move {
                let _ = stop_rx.await;
                Ok(())
            },
            false,
        )
        .await
    });

    let mut stream = tokio::net::UnixStream::connect(&sock_path).await.unwrap();
    let _ = stream.write_all(b"PRI * HTTP/2.0\r\n\r\nSM\r\n\r\n").await;
    let mut buf = [0u8; 64];
    let n = tokio::time::timeout(Duration::from_secs(5), stream.read(&mut buf))
        .await
        .expect("refused peer should see immediate EOF/reset");
    match n {
        Ok(0) => {}
        Err(e) if e.kind() == std::io::ErrorKind::ConnectionReset => {}
        other => panic!("expected EOF or connection reset for foreign uid, got {other:?}"),
    }

    let _ = stop_tx.send(());
    srv_task.await.unwrap().unwrap();
}
