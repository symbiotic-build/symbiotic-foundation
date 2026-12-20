use super::*;
use symbiotic_ai_runtime::RuntimeConfig;
use symbiotic_harness::{HarnessClient, protocol::InvokeRequest};

fn test_account(id: &str, driver: DriverKind) -> CliAccountConfig {
    CliAccountConfig {
        tenant: "default".into(),
        id: id.into(),
        family: "agy".into(),
        driver,
        binary: None,
        home_dir: None,
        api_key_file: None,
        default_model: None,
        egress_proxy: None,
        env: BTreeMap::new(),
        max_in_flight: 1,
        cooldown_secs: 60,
        enabled: true,
    }
}

fn base_gateway_config(dir: &Path, cli: CliConfig) -> GatewayConfig {
    fs::set_permissions(dir, fs::Permissions::from_mode(0o700)).unwrap();
    let mut cfg: GatewayConfig = serde_json::from_value(serde_json::json!({
        "state_dir": dir.join("state"),
        "core_socket_path": dir.join("core.sock"),
        "max_secret_bytes": 65536,
        "max_header_bytes": 65536,
        "io_timeout_seconds": 2,
        "passthrough": {
            "socket_path": dir.join("pass.sock"),
            "max_connections": 8,
            "routes": []
        }
    }))
    .unwrap();
    cfg.cli = Some(cli);
    cfg
}

fn test_invoke(family: &str, mode: Mode) -> InvokeRequest {
    InvokeRequest {
        family: family.into(),
        model: None,
        mode,
        prompt: "hi".into(),
        system_prompt_append: None,
        json_schema: None,
        timeout_secs: None,
        mcp_tools: vec![],
    }
}

#[test]
fn driver_kind_deserializes_canonical_documented_names() {
    assert_eq!(
        serde_json::from_str::<DriverKind>(r#""agy-acp""#).unwrap(),
        DriverKind::AgyAcp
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
        socket_path: dir.path().join("cli.sock"),
        group_readable: false,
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
        socket_path: dir.path().join("pass.sock"),
        group_readable: false,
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
        socket_path: dir.path().join("cli.sock"),
        group_readable: false,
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
        socket_path: dir.path().join("cli.sock"),
        group_readable: false,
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
        socket_path: dir.path().join("cli.sock"),
        group_readable: false,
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
        socket_path: dir.path().join("cli.sock"),
        group_readable: false,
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
        socket_path: dir.path().join("cli.sock"),
        group_readable: false,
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
    fs::set_permissions(&fake_agy, fs::Permissions::from_mode(0o755)).unwrap();

    let sock_dir = dir.path().join("sock");
    fs::create_dir_all(&sock_dir).unwrap();
    fs::set_permissions(&sock_dir, fs::Permissions::from_mode(0o700)).unwrap();

    let mut acc = test_account("agy-1", DriverKind::AgyAcp);
    acc.binary = Some(fake_agy);
    acc.default_model = Some("gemini-4-carbon-low".into());

    let cfg = base_gateway_config(
        dir.path(),
        CliConfig {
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
            socket_path: dir.path().join("cli.sock"),
            group_readable: false,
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
    fs::set_permissions(&fake_agy, fs::Permissions::from_mode(0o755)).unwrap();

    let sock_dir = dir.path().join("sock");
    fs::create_dir_all(&sock_dir).unwrap();
    fs::set_permissions(&sock_dir, fs::Permissions::from_mode(0o700)).unwrap();

    let mut acc = test_account("agy-2mib", DriverKind::AgyAcp);
    acc.binary = Some(fake_agy);
    acc.default_model = Some("gemini-4-carbon-low".into());
    let cfg = base_gateway_config(
        dir.path(),
        CliConfig {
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
    fs::set_permissions(&fake_agy, fs::Permissions::from_mode(0o755)).unwrap();

    let sock_dir = dir.path().join("sock");
    fs::create_dir_all(&sock_dir).unwrap();
    fs::set_permissions(&sock_dir, fs::Permissions::from_mode(0o700)).unwrap();

    let mut acc = test_account("agy-oversized", DriverKind::AgyAcp);
    acc.binary = Some(fake_agy);
    acc.default_model = Some("gemini-4-carbon-low".into());
    let cfg = base_gateway_config(
        dir.path(),
        CliConfig {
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
case "$*" in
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
    fs::set_permissions(&fake_agy, fs::Permissions::from_mode(0o755)).unwrap();

    let sock_dir = dir.path().join("sock");
    fs::create_dir_all(&sock_dir).unwrap();
    fs::set_permissions(&sock_dir, fs::Permissions::from_mode(0o700)).unwrap();

    let mut acc = test_account("agy-sat", DriverKind::AgyPrint);
    acc.binary = Some(fake_agy);
    acc.max_in_flight = 2;
    acc.cooldown_secs = 30;
    let cfg = base_gateway_config(
        dir.path(),
        CliConfig {
            socket_path: sock_dir.join("harness.sock"),
            group_readable: false,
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
    fs::set_permissions(&fake_agy, fs::Permissions::from_mode(0o755)).unwrap();

    let sock_dir = dir.path().join("sock");
    fs::create_dir_all(&sock_dir).unwrap();
    fs::set_permissions(&sock_dir, fs::Permissions::from_mode(0o700)).unwrap();

    let mut acc = test_account("agy-drain", DriverKind::AgyPrint);
    acc.binary = Some(fake_agy);
    let cfg = base_gateway_config(
        dir.path(),
        CliConfig {
            socket_path: sock_dir.join("harness.sock"),
            group_readable: false,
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
    fs::set_permissions(&fake_codex, fs::Permissions::from_mode(0o755)).unwrap();

    let sock_dir = dir.path().join("sock");
    fs::create_dir_all(&sock_dir).unwrap();
    fs::set_permissions(&sock_dir, fs::Permissions::from_mode(0o700)).unwrap();

    let mut codex = test_account("codex-offline", DriverKind::Codex);
    codex.family = "codex".into();
    codex.binary = Some(fake_codex);

    let cfg = base_gateway_config(
        dir.path(),
        CliConfig {
            socket_path: sock_dir.join("harness.sock"),
            group_readable: false,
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
    fs::set_permissions(&fake_agy, fs::Permissions::from_mode(0o755)).unwrap();

    let sock_dir = dir.path().join("sock");
    fs::create_dir_all(&sock_dir).unwrap();
    fs::set_permissions(&sock_dir, fs::Permissions::from_mode(0o700)).unwrap();

    let mut acc = test_account("agy-slow", DriverKind::AgyPrint);
    acc.binary = Some(fake_agy);
    let cfg = base_gateway_config(
        dir.path(),
        CliConfig {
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
    fs::set_permissions(&fake_codex, fs::Permissions::from_mode(0o755)).unwrap();

    let sock_dir = dir.path().join("sock");
    fs::create_dir_all(&sock_dir).unwrap();
    fs::set_permissions(&sock_dir, fs::Permissions::from_mode(0o700)).unwrap();

    let mut codex = test_account("codex-1", DriverKind::Codex);
    codex.family = "codex".into();
    codex.binary = Some(fake_codex);

    let cfg = base_gateway_config(
        dir.path(),
        CliConfig {
            socket_path: sock_dir.join("harness.sock"),
            group_readable: false,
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
                socket_path: dir.path().join("harness.sock"),
                group_readable: false,
                max_connections: 16,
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
            socket_path: dir.path().join("harness.sock"),
            group_readable: false,
            max_connections: 16,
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
            socket_path: dir.path().join("harness.sock"),
            group_readable: false,
            max_connections: 16,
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
    fs::set_permissions(&fake_claude, fs::Permissions::from_mode(0o755)).unwrap();

    let fake_agy = dir.path().join("fake-agy-ok.sh");
    fs::write(
        &fake_agy,
        "#!/bin/sh\ncat >/dev/null\nprintf '%s\\n' '{\"event\":\"complete\",\"status\":\"success\",\"response\":\"ok\"}'\n",
    )
    .unwrap();
    fs::set_permissions(&fake_agy, fs::Permissions::from_mode(0o755)).unwrap();

    let cli_sock = dir.path().join("harness.sock");
    let mut acc = test_account("c1", DriverKind::Claude);
    acc.family = "claude".into();
    acc.binary = Some(fake_claude);
    let mut agy_acc = test_account("a2", DriverKind::AgyPrint);
    agy_acc.binary = Some(fake_agy);
    let cli_cfg = CliConfig {
        socket_path: cli_sock.clone(),
        group_readable: false,
        max_connections: 16,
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
    fs::set_permissions(&fake_agy, fs::Permissions::from_mode(0o755)).unwrap();

    let cli_sock = dir.path().join("harness.sock");
    let mut a1 = test_account("a1", DriverKind::AgyPrint);
    a1.binary = Some(fake_agy.clone());
    let mut c2 = test_account("c2", DriverKind::Claude);
    c2.family = "claude".into();
    c2.binary = Some(fake_agy);
    let cli_cfg = CliConfig {
        socket_path: cli_sock.clone(),
        group_readable: false,
        max_connections: 16,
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
    fs::set_permissions(&fake_claude, fs::Permissions::from_mode(0o755)).unwrap();

    let fake_agy = dir.path().join("fake-agy-schema.sh");
    let agy_script = r#"#!/bin/sh
case "$*" in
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
    fs::set_permissions(&fake_agy, fs::Permissions::from_mode(0o755)).unwrap();

    let cli_sock = dir.path().join("harness.sock");
    let mut c1 = test_account("c1", DriverKind::Claude);
    c1.family = "claude".into();
    c1.binary = Some(fake_claude.clone());
    let mut c2 = test_account("c2", DriverKind::Claude);
    c2.family = "claude".into();
    c2.binary = Some(fake_claude);
    let mut agy1 = test_account("agy1", DriverKind::AgyPrint);
    agy1.family = "agy".into();
    agy1.cooldown_secs = 0;
    agy1.binary = Some(fake_agy);
    let cli_cfg = CliConfig {
        socket_path: cli_sock.clone(),
        group_readable: false,
        max_connections: 16,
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
    fs::set_permissions(&fake_codex, fs::Permissions::from_mode(0o755)).unwrap();

    let cli_sock = dir.path().join("harness.sock");
    let mut codex = test_account("codex-1", DriverKind::Codex);
    codex.family = "codex".into();
    codex.binary = Some(fake_codex);
    let cli_cfg = CliConfig {
        socket_path: cli_sock.clone(),
        group_readable: false,
        max_connections: 16,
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
    fs::set_permissions(&fake_agy, fs::Permissions::from_mode(0o755)).unwrap();

    let cli_sock = dir.path().join("harness.sock");
    let mut acc = test_account("a1", DriverKind::AgyPrint);
    acc.max_in_flight = 1;
    acc.cooldown_secs = 60;
    acc.binary = Some(fake_agy);
    let cli_cfg = CliConfig {
        socket_path: cli_sock.clone(),
        group_readable: false,
        max_connections: 16,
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
    fs::set_permissions(&fake_agy, fs::Permissions::from_mode(0o755)).unwrap();

    let fake_claude = dir.path().join("fake-claude-independent-ok.sh");
    fs::write(
        &fake_claude,
        "#!/bin/sh\ncat >/dev/null\nprintf '%s\\n' '{\"type\":\"result\",\"subtype\":\"success\",\"is_error\":false,\"duration_ms\":5,\"num_turns\":1,\"result\":\"independent-cli-ok\",\"usage\":{\"input_tokens\":3,\"output_tokens\":2}}'\n",
    )
    .unwrap();
    fs::set_permissions(&fake_claude, fs::Permissions::from_mode(0o755)).unwrap();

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
    acc1.binary = Some(fake_agy);

    let mut acc2 = test_account("a2", DriverKind::Claude);
    acc2.family = "claude".into();
    acc2.max_in_flight = 1;
    acc2.cooldown_secs = 60;
    acc2.binary = Some(fake_claude);

    let cli_cfg = CliConfig {
        socket_path: cli_sock.clone(),
        group_readable: false,
        max_connections: 16,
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
    fs::set_permissions(&fake_agy, fs::Permissions::from_mode(0o755)).unwrap();

    let cli_sock = dir.path().join("harness.sock");
    let mut acc = test_account("agy-1", DriverKind::AgyPrint);
    acc.binary = Some(fake_agy);
    let cfg = base_gateway_config(
        dir.path(),
        CliConfig {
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
            "#!/bin/sh\necho ran >> \"{}\"\ncase \"$*\" in\n  *slow-sibling*)\n    : > \"{}\"\n    n=0\n    while [ ! -f \"{}\" ] && [ \"$n\" -lt 200 ]; do\n      sleep 0.05\n      n=$((n + 1))\n    done\n    pad=$(head -c 163840 /dev/zero | tr '\\0' 'S')\n    printf '%s\\n' \"{{\\\"event\\\":\\\"result\\\",\\\"result\\\":{{\\\"status\\\":\\\"SUCCESS\\\",\\\"response\\\":\\\"${{pad}}sibling-ok\\\",\\\"duration_seconds\\\":0.2,\\\"num_turns\\\":1}}}}\"\n    ;;\n  *)\n    printf '%s\\n' '{{\"event\":\"result\",\"result\":{{\"status\":\"SUCCESS\",\"response\":\"permit-ok\",\"duration_seconds\":0.1,\"num_turns\":1}}}}'\n    ;;\nesac\n",
            invocations_log.display(),
            sibling_ready.display(),
            sibling_release.display(),
        ),
    )
    .unwrap();
    fs::set_permissions(&fake_agy, fs::Permissions::from_mode(0o755)).unwrap();

    let cli_sock = dir.path().join("harness.sock");
    let mut acc = test_account("agy-1", DriverKind::AgyPrint);
    acc.binary = Some(fake_agy);
    let mut cfg = base_gateway_config(
        dir.path(),
        CliConfig {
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

                    let first_cmd = "touch first_started && read line < release.fifo";
                    let wait_cmd = "read line < release.fifo";
                    for idx in 1..=16usize {
                        tx.send(ServerFrame::McpRequest {
                            id: format!("mcp-{idx}"),
                            body: serde_json::json!({
                                "jsonrpc": "2.0",
                                "id": idx,
                                "method": "tools/call",
                                "params": {
                                    "name": "run_command",
                                    "arguments": {
                                        "command": if idx == 1 { first_cmd } else { wait_cmd },
                                        "timeout_secs": 30
                                    }
                                }
                            }),
                        })
                        .await
                        .unwrap();
                    }

                    // Wait deterministically until the first worker command holds the FIFO gate.
                    let ready_deadline = tokio::time::Instant::now() + Duration::from_secs(3);
                    while !ready_req.exists() {
                        assert!(
                            tokio::time::Instant::now() < ready_deadline,
                            "timed out waiting for first worker command to signal {} in {}",
                            ready_req.display(),
                            ws_req.display()
                        );
                        tokio::time::sleep(Duration::from_millis(10)).await;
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
    fs::set_permissions(&fake_agy, fs::Permissions::from_mode(0o755)).unwrap();

    let cli_sock = dir.path().join("harness.sock");
    let mut acc = test_account("agy-1", DriverKind::AgyPrint);
    acc.binary = Some(fake_agy);
    let cfg = base_gateway_config(
        dir.path(),
        CliConfig {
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
    fs::set_permissions(&fake_codex, fs::Permissions::from_mode(0o755)).unwrap();

    let sock_dir = dir.path().join("sock");
    fs::create_dir_all(&sock_dir).unwrap();
    fs::set_permissions(&sock_dir, fs::Permissions::from_mode(0o700)).unwrap();

    let mut codex = test_account("codex-1", DriverKind::Codex);
    codex.family = "codex".into();
    codex.binary = Some(fake_codex);

    let cfg = base_gateway_config(
        dir.path(),
        CliConfig {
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
    fs::set_permissions(&fake_agy, fs::Permissions::from_mode(0o755)).unwrap();

    let sock_dir = dir.path().join("sock");
    fs::create_dir_all(&sock_dir).unwrap();
    fs::set_permissions(&sock_dir, fs::Permissions::from_mode(0o700)).unwrap();

    let mut acc = test_account("agy-64", DriverKind::AgyPrint);
    acc.family = family.clone();
    acc.binary = Some(fake_agy);
    acc.egress_proxy = Some(format!("unix://{}", egress_sock.display()));

    let cfg = base_gateway_config(
        dir.path(),
        CliConfig {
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
