#![cfg(unix)]

use serde_json::{Value, json};
use std::{
    fs,
    os::unix::fs::PermissionsExt,
    path::Path,
    process::{Child, Command, Stdio},
    time::Duration,
};
use symbiotic_harness::{
    HarnessClient,
    protocol::{InvokeRequest, Mode},
};

struct ChildGuard(Option<Child>);

impl Drop for ChildGuard {
    fn drop(&mut self) {
        if let Some(mut child) = self.0.take() {
            let _ = child.kill();
            let _ = child.wait();
        }
    }
}

async fn core_call(state: &Path, call: &str, args: Value) -> Value {
    let reply = symbiotic_core_service::server::request(state, call, args)
        .await
        .expect("core request must succeed");
    assert!(
        reply.get("ok").is_some(),
        "expected ok reply from core {call}, got: {reply}"
    );
    reply["ok"].clone()
}

async fn spawn_real_core(core_state: &std::path::Path) -> tokio::task::JoinHandle<()> {
    let core_dir_task = core_state.to_path_buf();
    let core_task = tokio::spawn(async move {
        let _ = symbiotic_core_service::server::serve(&core_dir_task).await;
    });

    // Wait for real Core readiness via bounded events.since.
    let core_ready_deadline = tokio::time::Instant::now() + Duration::from_secs(5);
    loop {
        if let Ok(Ok(rep)) = tokio::time::timeout(
            Duration::from_millis(500),
            symbiotic_core_service::server::request(
                core_state,
                "events.since",
                json!({"after": 0, "limit": 1}),
            ),
        )
        .await
            && rep.get("ok").is_some()
        {
            break;
        }
        assert!(
            tokio::time::Instant::now() < core_ready_deadline,
            "real symbiotic-core did not become ready"
        );
        tokio::time::sleep(Duration::from_millis(50)).await;
    }
    core_task
}

/// Verifies [`GW-ACC-2A`](../../../docs/architecture/boundary.md#req-gw-acc-2a): Core weekly quota exhaustion refusal, `allow_over_limit` decision reopening, and clean daily `reconcile`.
#[tokio::test]
async fn gateway_cli_codex_real_core_refusal_allowance_and_reconcile() {
    let dir = tempfile::tempdir().unwrap();
    let core_state = dir.path().join("core-state");
    let gw_state = dir.path().join("gw-state");
    let gw_run = dir.path().join("gw-run");
    let gw_runtime = dir.path().join("gw-runtime");
    let codex_home = dir.path().join("codex-home");
    let codex_home_2 = dir.path().join("codex-home-2");
    let codex_home_alias = dir.path().join("codex-home-alias");
    let ws = dir.path().join("workspace");
    let empty_warden = dir.path().join("warden-state");
    for d in [
        &core_state,
        &gw_state,
        &gw_run,
        &gw_runtime,
        &codex_home,
        &codex_home_2,
        &codex_home_alias,
        &ws,
        &empty_warden,
    ] {
        fs::create_dir_all(d).unwrap();
        fs::set_permissions(d, fs::Permissions::from_mode(0o700)).unwrap();
    }

    let core_task = spawn_real_core(&core_state).await;

    let run_id = "real-core-cli-job-1";
    core_call(
        &core_state,
        "job.create",
        json!({
            "id": run_id,
            "kind": "harness_run",
            "product": "cli",
            "model_route": "cli:codex"
        }),
    )
    .await;

    // Seed real Core with an open weekly budget for non-default tenant research/codex-1,
    // verify the gateway caches an open state cleanly, then ingest exhaustion from a
    // separate meter producer so native dispatch blocks immediately.
    let now = chrono::Utc::now();
    let reset = now + chrono::Duration::hours(2);
    let now_str = now.to_rfc3339_opts(chrono::SecondsFormat::Millis, true);
    let reset_str = reset.to_rfc3339_opts(chrono::SecondsFormat::Millis, true);
    core_call(
        &core_state,
        "request.record",
        json!({
            "request_id": "seed-meter-open-1",
            "job_id": run_id,
            "account": "research/codex-1",
            "route": "passthrough:codex",
            "model": "gpt-5.4",
            "status": 200,
            "time": now_str,
            "usage": {
                "normalized": { "input_tokens": 5, "output_tokens": 2 },
                "provider": {}
            },
            "meter": {
                "readings": [{
                    "name": "codex.secondary",
                    "unit": "percent",
                    "used": 10.0,
                    "limit": 100.0,
                    "window_minutes": 10080,
                    "read_at": now_str,
                    "resets_at": reset_str
                }],
                "provider": {}
            }
        }),
    )
    .await;
    // Also seed a second exhausted account with a different default_model so pool-level refusal
    // exercises heterogeneous exhausted accounts while keeping step 1 deterministic on codex-1.
    core_call(
        &core_state,
        "request.record",
        json!({
            "request_id": "seed-meter-codex2-exhausted-0",
            "job_id": run_id,
            "account": "research/codex-2",
            "route": "passthrough:codex",
            "model": "gpt-5.4-mini",
            "status": 200,
            "time": now_str,
            "usage": {
                "normalized": { "input_tokens": 5, "output_tokens": 2 },
                "provider": {}
            },
            "meter": {
                "readings": [{
                    "name": "codex.secondary",
                    "unit": "percent",
                    "used": 100.0,
                    "limit": 100.0,
                    "window_minutes": 10080,
                    "read_at": now_str,
                    "resets_at": reset_str
                }],
                "provider": {}
            }
        }),
    )
    .await;

    let fake_codex = dir.path().join("fake-codex.sh");
    fs::write(
        &fake_codex,
        r#"#!/bin/sh
cat >/dev/null
printf '%s\n' '{"type":"item.completed","item":{"type":"agent_message","text":"real-core-ok"}}'
printf '%s\n' '{"type":"turn.completed","usage":{"input_tokens":7,"output_tokens":4}}'
"#,
    )
    .unwrap();
    fs::set_permissions(&fake_codex, fs::Permissions::from_mode(0o755)).unwrap();

    let cli_sock = gw_run.join("harness.sock");
    let gw_cfg_path = dir.path().join("gateway.json");
    let gw_cfg = json!({
        "state_dir": gw_state,
        "core_socket_path": core_state.join("core.sock"),
        "max_secret_bytes": 65536,
        "max_header_bytes": 65536,
        "io_timeout_seconds": 5,
        "passthrough": {
            "socket_path": gw_run.join("passthrough.sock"),
            "max_connections": 16,
            "routes": []
        },
        "cli": {
            "socket_path": cli_sock,
            "group_readable": false,
            "max_connections": 16,
            "runtime_root": gw_runtime,
            "accounts": [
                {
                    "tenant": "research",
                    "id": "codex-1",
                    "family": "codex",
                    "driver": "codex-exec",
                    "binary": fake_codex,
                    "home_dir": codex_home,
                    "default_model": "gpt-5.4"
                },
                {
                    "tenant": "research",
                    "id": "codex-2",
                    "family": "codex",
                    "driver": "codex-exec",
                    "binary": fake_codex,
                    "home_dir": codex_home_2,
                    "default_model": "gpt-5.4-mini"
                },
                {
                    "tenant": "research",
                    "id": "codex-alias",
                    "family": "coding",
                    "driver": "codex-exec",
                    "binary": fake_codex,
                    "home_dir": codex_home_alias
                }
            ]
        }
    });
    fs::write(&gw_cfg_path, serde_json::to_vec_pretty(&gw_cfg).unwrap()).unwrap();
    fs::set_permissions(&gw_cfg_path, fs::Permissions::from_mode(0o600)).unwrap();

    let child = Command::new(env!("CARGO_BIN_EXE_symbiotic-gateway"))
        .arg(&gw_cfg_path)
        .stdin(Stdio::null())
        .stdout(Stdio::null())
        .stderr(Stdio::null())
        .spawn()
        .expect("spawn symbiotic-gateway");
    let _gw_guard = ChildGuard(Some(child));

    let gw_ready_deadline = tokio::time::Instant::now() + Duration::from_secs(5);
    while tokio::net::UnixStream::connect(&cli_sock).await.is_err() {
        assert!(
            tokio::time::Instant::now() < gw_ready_deadline,
            "symbiotic-gateway harness socket did not bind"
        );
        tokio::time::sleep(Duration::from_millis(50)).await;
    }

    // 1. Open budget allows first invocation (caches open state in gateway).
    let open_res = HarnessClient::invoke(
        &cli_sock,
        &ws,
        Some(run_id),
        InvokeRequest {
            family: "codex".into(),
            model: None,
            mode: Mode::Stateless,
            prompt: "open-check".into(),
            system_prompt_append: None,
            json_schema: None,
            timeout_secs: Some(10),
            mcp_tools: vec![],
        },
    )
    .await
    .expect("open research/codex-1 must run");
    assert_eq!(open_res.status, "success");

    // Ensure request #1's open receipt reaches Core before seeding later exhaustion.
    let open_deadline = tokio::time::Instant::now() + Duration::from_secs(5);
    loop {
        let evs = core_call(
            &core_state,
            "events.since",
            json!({"after": 0, "limit": 100}),
        )
        .await;
        let settled = evs["events"].as_array().unwrap().iter().any(|e| {
            e["kind"] == "model.request"
                && e["payload"]["account"] == "research/codex-1"
                && e["payload"]["job_id"] == run_id
                && e["payload"]["route"] == "cli:codex"
                && e["payload"]["status"] == 200
                && e["payload"]["usage"]["normalized"]["input_tokens"] == 7
        });
        if settled {
            break;
        }
        assert!(
            tokio::time::Instant::now() < open_deadline,
            "timed out waiting for initial open 200 record delivery to real Core"
        );
        tokio::time::sleep(Duration::from_millis(50)).await;
    }

    // A separate meter producer later records exhaustion into real Core; native dispatch
    // refreshes from Core even though it had cached an open budget.
    let exhausted_time = (chrono::Utc::now() + chrono::Duration::seconds(1))
        .to_rfc3339_opts(chrono::SecondsFormat::Millis, true);
    core_call(
        &core_state,
        "request.record",
        json!({
            "request_id": "seed-meter-exhausted-2",
            "job_id": run_id,
            "account": "research/codex-1",
            "route": "passthrough:codex",
            "model": "gpt-5.4",
            "status": 200,
            "time": exhausted_time,
            "usage": {
                "normalized": { "input_tokens": 10, "output_tokens": 3 },
                "provider": {}
            },
            "meter": {
                "readings": [{
                    "name": "codex.secondary",
                    "unit": "percent",
                    "used": 100.0,
                    "limit": 100.0,
                    "window_minutes": 10080,
                    "read_at": exhausted_time,
                    "resets_at": reset_str
                }],
                "provider": {}
            }
        }),
    )
    .await;

    // 2. Next invocation must observe the external Core exhaustion and refuse with quota_exhausted.
    let err = HarnessClient::invoke(
        &cli_sock,
        &ws,
        Some(run_id),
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
    .expect_err("exhausted research/codex-1 must refuse");
    assert!(
        err.to_string().contains("quota_exhausted:"),
        "expected quota_exhausted refusal, got: {err}"
    );

    // Wait for background outbox delivery to commit the 402 record in real Core.
    let wait_deadline = tokio::time::Instant::now() + Duration::from_secs(5);
    loop {
        let evs = core_call(
            &core_state,
            "events.since",
            json!({"after": 0, "limit": 100}),
        )
        .await;
        let found_402 = evs["events"].as_array().unwrap().iter().any(|e| {
            let p = &e["payload"];
            let acct_model_matches = (p["account"] == "research/codex-1"
                && p["model"] == "gpt-5.4")
                || (p["account"] == "research/codex-2" && p["model"] == "gpt-5.4-mini");
            e["kind"] == "model.request"
                && p["job_id"] == run_id
                && p["status"] == 402
                && p["refused"] == "quota_exhausted"
                && acct_model_matches
        });
        if found_402 {
            break;
        }
        assert!(
            tokio::time::Instant::now() < wait_deadline,
            "timed out waiting for 402 record delivery to real Core"
        );
        tokio::time::sleep(Duration::from_millis(100)).await;
    }

    // 2. Grant allow_over_limit on the open -exhausted- decision in real Core.
    let b = core_call(
        &core_state,
        "budget.get",
        json!({"account": "research/codex-1"}),
    )
    .await;
    let open_ids = b["budgets"][0]["open_decision_ids"]
        .as_array()
        .expect("open_decision_ids");
    let exhausted_decision = open_ids
        .iter()
        .filter_map(Value::as_str)
        .find(|id| id.contains("-exhausted-"))
        .expect("expected open -exhausted- decision id")
        .to_string();
    core_call(
        &core_state,
        "decision.answer",
        json!({
            "decision_id": exhausted_decision,
            "revision": 1,
            "answer": { "kind": "option", "optionId": "allow_over_limit" },
            "answered_by": { "id": "operator", "kind": "human", "displayName": "Operator" }
        }),
    )
    .await;
    let b_after = core_call(
        &core_state,
        "budget.get",
        json!({"account": "research/codex-1"}),
    )
    .await;
    assert_eq!(b_after["budgets"][0]["over_limit_allowed"], json!(true));

    // 4. Wait for gateway admission to observe the Core allowance via bounded polling
    // (Records delivery or closed-gate refresh updates the cached budget without a fixed 10s sleep).
    let allow_deadline = tokio::time::Instant::now() + Duration::from_secs(15);
    let res = loop {
        match HarnessClient::invoke(
            &cli_sock,
            &ws,
            Some(run_id),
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
        {
            Ok(res) => break res,
            Err(err) if err.to_string().contains("quota_exhausted:") => {
                assert!(
                    tokio::time::Instant::now() < allow_deadline,
                    "timed out waiting for gateway to admit request after Core allow_over_limit"
                );
                tokio::time::sleep(Duration::from_millis(250)).await;
            }
            Err(err) => panic!("unexpected error waiting for post-allowance admission: {err}"),
        }
    };
    assert_eq!(res.status, "success");
    assert_eq!(res.response, "real-core-ok");

    let wait_200_deadline = tokio::time::Instant::now() + Duration::from_secs(5);
    loop {
        let evs = core_call(
            &core_state,
            "events.since",
            json!({"after": 0, "limit": 100}),
        )
        .await;
        let count_200 = evs["events"]
            .as_array()
            .unwrap()
            .iter()
            .filter(|e| {
                e["kind"] == "model.request"
                    && e["payload"]["account"] == "research/codex-1"
                    && e["payload"]["job_id"] == run_id
                    && e["payload"]["route"] == "cli:codex"
                    && e["payload"]["status"] == 200
                    && e["payload"]["usage"]["normalized"]["input_tokens"] == 7
            })
            .count();
        if count_200 >= 2 {
            break;
        }
        assert!(
            tokio::time::Instant::now() < wait_200_deadline,
            "timed out waiting for 200 record delivery to real Core"
        );
        tokio::time::sleep(Duration::from_millis(100)).await;
    }

    let report = core_call(
        &core_state,
        "reconcile",
        json!({
            "day": now.format("%Y-%m-%d").to_string(),
            "warden_state": empty_warden
        }),
    )
    .await;
    assert_eq!(report["passed"], json!(true), "reconcile failed: {report}");
    assert_eq!(report["requests"]["unknown_job"], json!([]));

    // 5. Custom family alias with both request model and account default_model omitted falls back to the configured family ("coding").
    core_call(
        &core_state,
        "request.record",
        json!({
            "request_id": "seed-meter-exhausted-alias",
            "job_id": run_id,
            "account": "research/codex-alias",
            "route": "passthrough:coding",
            "model": "gpt-5.4",
            "status": 200,
            "time": exhausted_time,
            "usage": {
                "normalized": { "input_tokens": 10, "output_tokens": 3 },
                "provider": {}
            },
            "meter": {
                "readings": [{
                    "name": "codex.secondary",
                    "unit": "percent",
                    "used": 100.0,
                    "limit": 100.0,
                    "window_minutes": 10080,
                    "read_at": exhausted_time,
                    "resets_at": reset_str
                }],
                "provider": {}
            }
        }),
    )
    .await;

    let alias_err = HarnessClient::invoke(
        &cli_sock,
        &ws,
        Some(run_id),
        InvokeRequest {
            family: "coding".into(),
            model: None,
            mode: Mode::Stateless,
            prompt: "hello-alias".into(),
            system_prompt_append: None,
            json_schema: None,
            timeout_secs: Some(10),
            mcp_tools: vec![],
        },
    )
    .await
    .expect_err("exhausted research/codex-alias under custom family must refuse");
    assert!(
        alias_err.to_string().contains("quota_exhausted:"),
        "expected quota_exhausted refusal for custom family, got: {alias_err}"
    );

    let alias_deadline = tokio::time::Instant::now() + Duration::from_secs(5);
    loop {
        let evs = core_call(
            &core_state,
            "events.since",
            json!({"after": 0, "limit": 100}),
        )
        .await;
        let found_alias_402 = evs["events"].as_array().unwrap().iter().any(|e| {
            let p = &e["payload"];
            e["kind"] == "model.request"
                && p["job_id"] == run_id
                && p["account"] == "research/codex-alias"
                && p["route"] == "cli:coding"
                && p["model"] == "coding"
                && p["status"] == 402
                && p["refused"] == "quota_exhausted"
        });
        if found_alias_402 {
            break;
        }
        assert!(
            tokio::time::Instant::now() < alias_deadline,
            "timed out waiting for custom-family 402 record delivery to real Core"
        );
        tokio::time::sleep(Duration::from_millis(100)).await;
    }

    core_task.abort();
}

/// Verifies [`GW-ACC-3A`](../../../docs/architecture/boundary.md#req-gw-acc-3a): outbox-first lookup plus paginated Core `events.since` deduplication by `request_id`.
#[tokio::test]
async fn gateway_cli_receipt_recovery_deduplicates_pending_outbox_and_core_events() {
    use std::collections::{BTreeSet, HashMap};

    let dir = tempfile::tempdir().unwrap();
    let gw_state = dir.path().join("gw-state");
    let gw_run = dir.path().join("gw-run");
    let gw_runtime = dir.path().join("gw-runtime");
    let core_state = dir.path().join("core-state");
    for d in [&gw_state, &gw_run, &gw_runtime, &core_state] {
        fs::create_dir_all(d).unwrap();
        fs::set_permissions(d, fs::Permissions::from_mode(0o700)).unwrap();
    }

    let core_task = spawn_real_core(&core_state).await;
    let run_id = "recovery-dedup-job-1";
    let now = chrono::Utc::now();
    let now_str = now.to_rfc3339_opts(chrono::SecondsFormat::Millis, true);
    let reset_str =
        (now + chrono::Duration::hours(2)).to_rfc3339_opts(chrono::SecondsFormat::Millis, true);

    core_call(
        &core_state,
        "job.create",
        json!({
            "id": run_id,
            "kind": "harness_run",
            "product": "cli",
            "model_route": "cli:agy"
        }),
    )
    .await;

    // 1. Seed two delivered attempts in Core so events.since pagination is exercised across
    // multiple batches, plus one duplicate in pending outbox.sqlite and one pending-only row.
    for req_id in ["cli-delivered-1", "cli-delivered-2"] {
        core_call(
            &core_state,
            "request.record",
            json!({
                "request_id": req_id,
                "job_id": run_id,
                "account": "default/agy-1",
                "route": "cli:agy",
                "model": "gemini-4",
                "status": 200,
                "time": now_str,
                "usage": { "normalized": { "input_tokens": 5, "output_tokens": 2 }, "provider": {} },
                "meter": {
                    "readings": [{
                        "name": "codex.secondary",
                        "unit": "percent",
                        "used": 5.0,
                        "limit": 100.0,
                        "window_minutes": 10080,
                        "read_at": now_str,
                        "resets_at": reset_str
                    }],
                    "provider": {}
                }
            }),
        )
        .await;
    }

    // Create outbox.sqlite schema via Gateway::open, then insert one in-flight overlap row
    // (cli-delivered-2) and one not-yet-delivered row (cli-pending-3) for the same job_id.
    let key_path = dir.path().join("key");
    fs::write(&key_path, "dummy-secret").unwrap();
    fs::set_permissions(&key_path, fs::Permissions::from_mode(0o600)).unwrap();
    let gw_cfg: symbiotic_gateway::GatewayConfig = serde_json::from_value(json!({
        "state_dir": gw_state,
        "core_socket_path": core_state.join("core.sock"),
        "max_secret_bytes": 65536,
        "max_header_bytes": 65536,
        "io_timeout_seconds": 5,
        "passthrough": {
            "socket_path": gw_run.join("passthrough.sock"),
            "max_connections": 16,
            "routes": []
        },
        "cli": {
            "socket_path": gw_run.join("harness.sock"),
            "group_readable": false,
            "max_connections": 16,
            "runtime_root": gw_runtime,
            "accounts": [{
                "tenant": "default",
                "id": "agy-1",
                "family": "agy",
                "driver": "agy-print"
            }]
        }
    }))
    .unwrap();
    let gw = symbiotic_gateway::Gateway::open(gw_cfg).unwrap();
    drop(gw);

    let outbox_conn =
        rusqlite::Connection::open(dir.path().join("gw-state/outbox.sqlite")).unwrap();
    for (req_id, status) in [("cli-delivered-2", 200u16), ("cli-pending-3", 504u16)] {
        let rec = json!({
            "request_id": req_id,
            "job_id": run_id,
            "account": "default/agy-1",
            "route": "cli:agy",
            "model": "gemini-4",
            "status": status,
            "time": now_str,
            "usage": null,
            "meter": { "readings": [], "provider": {} }
        });
        outbox_conn
            .execute(
                "INSERT INTO outbox(request_id, record) VALUES (?1, ?2)",
                rusqlite::params![req_id, rec.to_string()],
            )
            .unwrap();
    }

    // 2. Follow the documented lookup order:
    // Step A: collect pending rows from outbox.sqlite first.
    let mut by_request_id: HashMap<String, Value> = HashMap::new();
    let mut stmt = outbox_conn
        .prepare("SELECT record FROM outbox WHERE json_extract(record, '$.job_id') = ?1")
        .unwrap();
    let pending_rows = stmt.query_map([run_id], |r| r.get::<_, String>(0)).unwrap();
    for row in pending_rows {
        let parsed: Value = serde_json::from_str(&row.unwrap()).unwrap();
        let req_id = parsed["request_id"].as_str().unwrap().to_string();
        by_request_id.insert(req_id, parsed);
    }

    // Step B: paginate Core events.since from after=0 with limit=1 through the empty page.
    let mut after = 0i64;
    let mut pages = 0usize;
    loop {
        let page = core_call(
            &core_state,
            "events.since",
            json!({"after": after, "limit": 1}),
        )
        .await;
        pages += 1;
        let events = page["events"].as_array().unwrap();
        if events.is_empty() {
            break;
        }
        for ev in events {
            if ev["kind"] == "model.request" && ev["payload"]["job_id"] == run_id {
                let req_id = ev["payload"]["request_id"].as_str().unwrap().to_string();
                by_request_id
                    .entry(req_id)
                    .or_insert_with(|| ev["payload"].clone());
            }
        }
        after = page["last_seq"].as_i64().unwrap();
    }
    assert!(
        pages >= 3,
        "expected multiple events.since pages before empty terminator"
    );

    // Step C: deduplicate across pending + delivered stores yields the exact 3 unique attempts.
    let keys: BTreeSet<String> = by_request_id.keys().cloned().collect();
    let expected: BTreeSet<String> = ["cli-delivered-1", "cli-delivered-2", "cli-pending-3"]
        .into_iter()
        .map(str::to_string)
        .collect();
    assert_eq!(keys, expected);

    core_task.abort();
}

/// Verifies [`GW-ACC-2B`](../../../docs/architecture/boundary.md#req-gw-acc-2b): completed native turns without provider usage record `usage: null` and fail Core `reconcile` in `requests.without_usage`.
#[tokio::test]
async fn gateway_cli_terminal_response_without_usage_appears_in_core_reconcile_without_usage() {
    let dir = tempfile::tempdir().unwrap();
    let core_state = dir.path().join("core-state");
    let gw_state = dir.path().join("gw-state");
    let gw_run = dir.path().join("gw-run");
    let gw_runtime = dir.path().join("gw-runtime");
    let agy_home = dir.path().join("agy-home");
    let ws = dir.path().join("workspace");
    let empty_warden = dir.path().join("warden-state");
    for d in [
        &core_state,
        &gw_state,
        &gw_run,
        &gw_runtime,
        &agy_home,
        &ws,
        &empty_warden,
    ] {
        fs::create_dir_all(d).unwrap();
        fs::set_permissions(d, fs::Permissions::from_mode(0o700)).unwrap();
    }

    let core_task = spawn_real_core(&core_state).await;
    let run_id = "real-core-no-usage-job-1";
    let now = chrono::Utc::now();
    core_call(
        &core_state,
        "job.create",
        json!({
            "id": run_id,
            "kind": "harness_run",
            "product": "cli",
            "model_route": "cli:agy"
        }),
    )
    .await;

    // Fake agy ACP script completes with stopReason="end_turn" and emits NO usage fields anywhere.
    let fake_agy = dir.path().join("fake-agy-acp-no-usage.sh");
    fs::write(
        &fake_agy,
        r#"#!/bin/sh
while IFS= read -r line; do
  case "$line" in
    *'"method":"initialize"'*)
      printf '%s\n' '{"jsonrpc":"2.0","id":1,"result":{"protocolVersion":1}}'
      ;;
    *'"method":"session/new"'*)
      printf '%s\n' '{"jsonrpc":"2.0","id":2,"result":{"sessionId":"s-no-usage"}}'
      ;;
    *'"method":"session/prompt"'*)
      printf '%s\n' '{"jsonrpc":"2.0","id":3,"result":{"stopReason":"end_turn","response":"acp-no-usage-ok"}}'
      ;;
  esac
done
"#,
    )
    .unwrap();
    fs::set_permissions(&fake_agy, fs::Permissions::from_mode(0o755)).unwrap();

    let cli_sock = gw_run.join("harness.sock");
    let gw_cfg_path = dir.path().join("gateway.json");
    let gw_cfg = json!({
        "state_dir": gw_state,
        "core_socket_path": core_state.join("core.sock"),
        "max_secret_bytes": 65536,
        "max_header_bytes": 65536,
        "io_timeout_seconds": 5,
        "passthrough": {
            "socket_path": gw_run.join("passthrough.sock"),
            "max_connections": 16,
            "routes": []
        },
        "cli": {
            "socket_path": cli_sock,
            "group_readable": false,
            "max_connections": 16,
            "runtime_root": gw_runtime,
            "accounts": [{
                "tenant": "default",
                "id": "agy-1",
                "family": "agy",
                "driver": "agy-acp",
                "binary": fake_agy,
                "home_dir": agy_home
            }]
        }
    });
    fs::write(&gw_cfg_path, serde_json::to_vec_pretty(&gw_cfg).unwrap()).unwrap();
    fs::set_permissions(&gw_cfg_path, fs::Permissions::from_mode(0o600)).unwrap();

    let gw_bin = env!("CARGO_BIN_EXE_symbiotic-gateway");
    let child = Command::new(gw_bin)
        .arg(&gw_cfg_path)
        .stdin(Stdio::null())
        .stdout(Stdio::null())
        .stderr(Stdio::piped())
        .spawn()
        .expect("spawn symbiotic-gateway");
    let _gw_guard = ChildGuard(Some(child));

    let sock_deadline = tokio::time::Instant::now() + Duration::from_secs(5);
    while tokio::net::UnixStream::connect(&cli_sock).await.is_err() {
        assert!(
            tokio::time::Instant::now() < sock_deadline,
            "gateway harness.sock did not appear"
        );
        tokio::time::sleep(Duration::from_millis(50)).await;
    }

    let res = HarnessClient::invoke(
        &cli_sock,
        &ws,
        Some(run_id),
        InvokeRequest {
            family: "agy".into(),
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
    .expect("completed ACP turn without usage must still succeed");
    assert_eq!(res.status, "success");
    assert_eq!(res.response, "acp-no-usage-ok");

    // Wait for outbox delivery of the model.request event and verify usage is JSON null.
    let wait_deadline = tokio::time::Instant::now() + Duration::from_secs(5);
    let recorded_req_id = loop {
        let evs = core_call(
            &core_state,
            "events.since",
            json!({"after": 0, "limit": 100}),
        )
        .await;
        if let Some(ev) = evs["events"].as_array().unwrap().iter().find(|e| {
            e["kind"] == "model.request"
                && e["payload"]["account"] == "default/agy-1"
                && e["payload"]["job_id"] == run_id
                && e["payload"]["route"] == "cli:agy"
                && e["payload"]["status"] == 200
        }) {
            assert!(
                ev["payload"]["usage"].is_null(),
                "completed attempt with no captured usage must record usage=null, got: {}",
                ev["payload"]["usage"]
            );
            break ev["payload"]["request_id"].as_str().unwrap().to_string();
        }
        assert!(
            tokio::time::Instant::now() < wait_deadline,
            "timed out waiting for no-usage model.request event in real Core"
        );
        tokio::time::sleep(Duration::from_millis(100)).await;
    };

    let report = core_call(
        &core_state,
        "reconcile",
        json!({
            "day": now.format("%Y-%m-%d").to_string(),
            "warden_state": empty_warden
        }),
    )
    .await;
    assert_eq!(
        report["passed"],
        json!(false),
        "reconcile must fail when a completed request has no usage: {report}"
    );
    let without_usage = report["requests"]["without_usage"]
        .as_array()
        .expect("requests.without_usage array");
    assert!(
        without_usage
            .iter()
            .any(|entry| entry["request_id"] == json!(recorded_req_id)),
        "expected {recorded_req_id} in requests.without_usage, got: {report}"
    );

    core_task.abort();
}

/// Verifies [`GW-ACC-3B`](../../../docs/architecture/boundary.md#req-gw-acc-3b): exact `request_id` recovery stops on a
/// pending `outbox.sqlite` match without calling Core, locates delivered attempts on a later
/// `events.since` page, and reaches an empty page when absent from both stores.
#[tokio::test]
async fn gateway_cli_exact_request_id_recovery_checks_pending_outbox_then_pages_core() {
    let dir = tempfile::tempdir().unwrap();
    let gw_state = dir.path().join("gw-state");
    let gw_run = dir.path().join("gw-run");
    let gw_runtime = dir.path().join("gw-runtime");
    let core_state = dir.path().join("core-state");
    for d in [&gw_state, &gw_run, &gw_runtime, &core_state] {
        fs::create_dir_all(d).unwrap();
        fs::set_permissions(d, fs::Permissions::from_mode(0o700)).unwrap();
    }

    let core_task = spawn_real_core(&core_state).await;
    let run_id = "exact-req-recovery-job-1";
    let now = chrono::Utc::now();
    let now_str = now.to_rfc3339_opts(chrono::SecondsFormat::Millis, true);

    core_call(
        &core_state,
        "job.create",
        json!({
            "id": run_id,
            "kind": "harness_run",
            "product": "cli",
            "model_route": "cli:agy"
        }),
    )
    .await;

    // Seed three delivered requests in Core so exact lookup of exact-delivered-3 must page past
    // multiple limit=1 pages before matching.
    for req_id in [
        "exact-delivered-1",
        "exact-delivered-2",
        "exact-delivered-3",
    ] {
        core_call(
            &core_state,
            "request.record",
            json!({
                "request_id": req_id,
                "job_id": run_id,
                "account": "default/agy-1",
                "route": "cli:agy",
                "model": "gemini-4",
                "status": 200,
                "time": now_str,
                "usage": { "normalized": { "input_tokens": 3, "output_tokens": 1 }, "provider": {} },
                "meter": { "readings": [], "provider": {} }
            }),
        )
        .await;
    }

    // Create outbox.sqlite via Gateway::open, then insert one overlap row and one pending-only row.
    let gw_cfg: symbiotic_gateway::GatewayConfig = serde_json::from_value(json!({
        "state_dir": gw_state,
        "core_socket_path": core_state.join("core.sock"),
        "max_secret_bytes": 65536,
        "max_header_bytes": 65536,
        "io_timeout_seconds": 5,
        "passthrough": {
            "socket_path": gw_run.join("passthrough.sock"),
            "max_connections": 16,
            "routes": []
        },
        "cli": {
            "socket_path": gw_run.join("harness.sock"),
            "group_readable": false,
            "max_connections": 16,
            "runtime_root": gw_runtime,
            "accounts": [{
                "tenant": "default",
                "id": "agy-1",
                "family": "agy",
                "driver": "agy-print"
            }]
        }
    }))
    .unwrap();
    let gw = symbiotic_gateway::Gateway::open(gw_cfg).unwrap();
    drop(gw);

    let outbox_conn =
        rusqlite::Connection::open(dir.path().join("gw-state/outbox.sqlite")).unwrap();
    for (req_id, status) in [("exact-delivered-2", 200u16), ("exact-pending-4", 504u16)] {
        let rec = json!({
            "request_id": req_id,
            "job_id": run_id,
            "account": "default/agy-1",
            "route": "cli:agy",
            "model": "gemini-4",
            "status": status,
            "time": now_str,
            "usage": null,
            "meter": { "readings": [], "provider": {} }
        });
        outbox_conn
            .execute(
                "INSERT INTO outbox(request_id, record) VALUES (?1, ?2)",
                rusqlite::params![req_id, rec.to_string()],
            )
            .unwrap();
    }

    async fn lookup_exact_request_id(
        outbox_conn: &rusqlite::Connection,
        core_state: &Path,
        req_id: &str,
    ) -> (Option<(&'static str, Value)>, usize) {
        let mut stmt = outbox_conn
            .prepare("SELECT record FROM outbox WHERE request_id = ?1")
            .unwrap();
        let pending: Option<String> = stmt.query_row([req_id], |r| r.get(0)).ok();
        if let Some(raw) = pending {
            return (Some(("pending", serde_json::from_str(&raw).unwrap())), 0);
        }
        let mut after = 0i64;
        let mut pages = 0usize;
        loop {
            let page = core_call(
                core_state,
                "events.since",
                json!({"after": after, "limit": 1}),
            )
            .await;
            pages += 1;
            let events = page["events"].as_array().unwrap();
            if events.is_empty() {
                return (None, pages);
            }
            for ev in events {
                if ev["kind"] == "model.request" && ev["payload"]["request_id"] == req_id {
                    return (Some(("delivered", ev["payload"].clone())), pages);
                }
            }
            after = page["last_seq"].as_i64().unwrap();
        }
    }

    // 1. Pending match in outbox.sqlite stops immediately with zero Core calls.
    let (pending_hit, pending_pages) =
        lookup_exact_request_id(&outbox_conn, &core_state, "exact-pending-4").await;
    assert_eq!(pending_pages, 0);
    let (pending_store, pending_rec) = pending_hit.expect("pending record must be found in outbox");
    assert_eq!(pending_store, "pending");
    assert_eq!(pending_rec["status"], 504);

    // 2. Delivered match absent from outbox is found on a later events.since page without reading to EOF.
    let (delivered_hit, delivered_pages) =
        lookup_exact_request_id(&outbox_conn, &core_state, "exact-delivered-3").await;
    assert!(
        delivered_pages >= 3,
        "expected exact-delivered-3 on page >= 3 with limit=1, got {delivered_pages}"
    );
    let (delivered_store, delivered_rec) =
        delivered_hit.expect("delivered record must be found in Core events.since");
    assert_eq!(delivered_store, "delivered");
    assert_eq!(delivered_rec["status"], 200);
    assert_eq!(delivered_rec["request_id"], "exact-delivered-3");

    // 3. Absent request_id pages through the empty page and returns None.
    let (missing_hit, missing_pages) =
        lookup_exact_request_id(&outbox_conn, &core_state, "exact-missing-999").await;
    assert!(missing_hit.is_none());
    assert!(
        missing_pages > delivered_pages,
        "absent request_id must read through empty page after delivered rows"
    );

    core_task.abort();
}

/// Verifies [`GW-ACC-3C`](../../../docs/architecture/boundary.md#req-gw-acc-3c): documented Procedures A and B scripts retain the initial pending count across later-page Core failures (exit `2` `INCOMPLETE:`), deduplicate complete multi-page scans, handle empty `job_id` (`RUN_ID=""`) while rejecting unset `RUN_ID`, and report exact `not_found` (exit `1`).
#[test]
fn gateway_cli_documented_recovery_scripts_handle_dedup_and_later_page_failure() {
    use std::os::unix::fs::PermissionsExt;

    fn extract_marked_sh_script(readme: &str, marker_id: &str) -> String {
        let start_tag = format!("<!-- recovery-script:{marker_id} -->");
        let end_tag = format!("<!-- /recovery-script:{marker_id} -->");
        let start = readme
            .find(&start_tag)
            .unwrap_or_else(|| panic!("missing start marker {start_tag} in README.md"));
        let rest = &readme[start + start_tag.len()..];
        let end = rest
            .find(&end_tag)
            .unwrap_or_else(|| panic!("missing end marker {end_tag} in README.md"));
        let block = &rest[..end];
        let open = block
            .find("```sh\n")
            .unwrap_or_else(|| panic!("missing ```sh fence inside {marker_id}"));
        let after_open = &block[open + 6..];
        let close = after_open
            .find("\n```")
            .unwrap_or_else(|| panic!("unclosed ```sh fence inside {marker_id}"));
        assert!(
            !after_open[close + 4..].contains("```sh\n"),
            "expected exactly one ```sh block inside {marker_id}"
        );
        after_open[..close].to_string()
    }

    let readme_path = std::path::Path::new(env!("CARGO_MANIFEST_DIR")).join("README.md");
    let readme = std::fs::read_to_string(&readme_path).unwrap();
    let scripts = [
        extract_marked_sh_script(&readme, "procedure-a-step-1"),
        extract_marked_sh_script(&readme, "procedure-a-step-2"),
        extract_marked_sh_script(&readme, "procedure-b-step-1"),
        extract_marked_sh_script(&readme, "procedure-b-step-2"),
    ];

    let dir = tempfile::tempdir().unwrap();
    let gw_state = dir.path().join("gw-state");
    let core_state = dir.path().join("core-state");
    let bin_dir = dir.path().join("bin");
    std::fs::create_dir_all(&gw_state).unwrap();
    std::fs::create_dir_all(&core_state).unwrap();
    std::fs::create_dir_all(&bin_dir).unwrap();

    let rec_cli_111_core = serde_json::json!({
        "request_id": "cli-111",
        "job_id": "run-1",
        "account": "default/codex-1",
        "status": 200,
        "usage": {
            "normalized": { "input_tokens": 12, "output_tokens": 4 },
            "provider": { "total_tokens": 16 }
        }
    });
    let rec_cli_111_pending = serde_json::json!({
        "request_id": "cli-111",
        "job_id": "run-1",
        "account": "default/codex-1",
        "status": 200,
        "usage": {
            "normalized": { "input_tokens": 11, "output_tokens": 3 },
            "provider": { "total_tokens": 14 }
        }
    });
    let rec_cli_222_core = serde_json::json!({
        "request_id": "cli-222",
        "job_id": "run-1",
        "account": "default/codex-1",
        "status": 504,
        "usage": {
            "normalized": { "input_tokens": 22, "output_tokens": 5 },
            "provider": { "total_tokens": 27 }
        }
    });
    let rec_cli_333_pending = serde_json::json!({
        "request_id": "cli-333",
        "job_id": "run-1",
        "account": "default/codex-1",
        "status": 402,
        "refused": "quota_exhausted",
        "usage": null
    });
    let rec_retry_core = serde_json::json!({
        "request_id": "-retry",
        "job_id": "",
        "account": "default/codex-1",
        "status": 502,
        "usage": {
            "normalized": { "input_tokens": 31, "output_tokens": 0 },
            "provider": { "total_tokens": 31 }
        }
    });
    let rec_retry2_pending = serde_json::json!({
        "request_id": "-retry.2",
        "job_id": "",
        "account": "default/codex-1",
        "status": 502,
        "usage": {
            "normalized": { "input_tokens": 41, "output_tokens": 0 },
            "provider": { "total_tokens": 41 }
        }
    });
    let rec_cli_444_core = serde_json::json!({
        "request_id": "cli-444",
        "job_id": "run-1",
        "account": "default/codex-1",
        "status": 200,
        "usage": {
            "normalized": { "input_tokens": 52, "output_tokens": 9 },
            "provider": { "total_tokens": 61 }
        }
    });

    let fake_core = bin_dir.join("symbiotic-core");
    std::fs::write(
        &fake_core,
        format!(
            r#"#!/usr/bin/env python3
import json, os, sys
mode = os.environ.get("FAKE_CORE_MODE", "ok")
req = json.loads(sys.argv[4])
after = req["after"]
if mode == "fail_page2" and after > 0:
    print("mock page 2 failure", file=sys.stderr)
    sys.exit(1)
if after == 0:
    print(json.dumps({{
        "events": [
            {{"seq": 1, "kind": "model.request", "payload": {c111}}},
            {{"seq": 2, "kind": "model.request", "payload": {c222}}},
        ],
        "last_seq": 2,
    }}))
elif after == 2:
    print(json.dumps({{
        "events": [
            {{"seq": 3, "kind": "model.request", "payload": {retry}}},
            {{"seq": 4, "kind": "model.request", "payload": {c444}}},
        ],
        "last_seq": 4,
    }}))
else:
    print(json.dumps({{"events": [], "last_seq": 4}}))
"#,
            c111 = rec_cli_111_core,
            c222 = rec_cli_222_core,
            retry = rec_retry_core,
            c444 = rec_cli_444_core,
        ),
    )
    .unwrap();
    std::fs::set_permissions(&fake_core, std::fs::Permissions::from_mode(0o755)).unwrap();

    let outbox_path = gw_state.join("outbox.sqlite");
    let conn = rusqlite::Connection::open(&outbox_path).unwrap();
    conn.execute(
        "CREATE TABLE outbox (seq INTEGER PRIMARY KEY, request_id TEXT NOT NULL, record TEXT NOT NULL)",
        [],
    )
    .unwrap();
    conn.execute(
        "INSERT INTO outbox (seq, request_id, record) VALUES (?1, ?2, ?3)",
        (1i64, "cli-111", rec_cli_111_pending.to_string()),
    )
    .unwrap();
    conn.execute(
        "INSERT INTO outbox (seq, request_id, record) VALUES (?1, ?2, ?3)",
        (2i64, "cli-333", rec_cli_333_pending.to_string()),
    )
    .unwrap();
    conn.execute(
        "INSERT INTO outbox (seq, request_id, record) VALUES (?1, ?2, ?3)",
        (3i64, "-retry.2", rec_retry2_pending.to_string()),
    )
    .unwrap();
    drop(conn);

    let snap_path = dir.path().join("snap.json");
    let path_env = format!(
        "{}:{}",
        bin_dir.display(),
        std::env::var("PATH").unwrap_or_default()
    );

    let run_script = |script: &str, req_id: &str, fake_mode: &str| {
        std::process::Command::new("sh")
            .args(["-c", script])
            .env("PATH", &path_env)
            .env("RUN_ID", "run-1")
            .env("REQUEST_ID", req_id)
            .env("GATEWAY_STATE_DIR", &gw_state)
            .env("CORE_STATE_DIR", &core_state)
            .env("OUTBOX_SNAPSHOT", &snap_path)
            .env("FAKE_CORE_MODE", fake_mode)
            .output()
            .unwrap()
    };

    // Procedure A Step 1 saves 2 complete pending receipts (including usage) to OUTBOX_SNAPSHOT.
    let out_a1 = run_script(&scripts[0], "", "ok");
    assert!(
        out_a1.status.success(),
        "A1 failed: {}",
        String::from_utf8_lossy(&out_a1.stderr)
    );
    let snap_raw = std::fs::read_to_string(&snap_path).unwrap();
    let snap_json: Value = serde_json::from_str(&snap_raw).unwrap();
    assert_eq!(
        snap_json,
        serde_json::json!({
            "cli-111": { "source": "pending:seq=1", "record": rec_cli_111_pending },
            "cli-333": { "source": "pending:seq=2", "record": rec_cli_333_pending },
        })
    );

    // Procedure A Step 2 failing on page 2 after page 1 added cli-222 must still exit 2 and report 2 pending receipts.
    let out_a2_p2 = run_script(&scripts[1], "", "fail_page2");
    assert_eq!(out_a2_p2.status.code(), Some(2));
    let err_a2_p2 = String::from_utf8_lossy(&out_a2_p2.stderr);
    assert!(
        err_a2_p2.contains("INCOMPLETE:") && err_a2_p2.contains("2 pending outbox receipt(s)"),
        "expected INCOMPLETE with 2 pending outbox receipt(s), got: {err_a2_p2}"
    );
    let snap_after_fail: Value =
        serde_json::from_str(&std::fs::read_to_string(&snap_path).unwrap()).unwrap();
    assert_eq!(snap_after_fail, snap_json);

    // Procedure A Step 2 completing cleanly across multiple nonempty pages deduplicates cli-111 and retains cli-222, cli-333, and cli-444.
    let out_a2_ok = run_script(&scripts[1], "", "ok");
    assert!(
        out_a2_ok.status.success(),
        "A2 ok failed: {}",
        String::from_utf8_lossy(&out_a2_ok.stderr)
    );
    let std_a2_ok = String::from_utf8_lossy(&out_a2_ok.stdout);
    let parsed_rows: Vec<(String, Value)> = std_a2_ok
        .lines()
        .map(|line| {
            let (req_id, json_str) = line
                .split_once(' ')
                .unwrap_or_else(|| panic!("expected '<request_id> <json>' line, got: {line}"));
            let row: Value = serde_json::from_str(json_str)
                .unwrap_or_else(|e| panic!("invalid JSON in row '{line}': {e}"));
            (req_id.to_string(), row)
        })
        .collect();
    assert_eq!(
        parsed_rows,
        vec![
            (
                "cli-111".to_string(),
                serde_json::json!({ "source": "core", "record": rec_cli_111_core })
            ),
            (
                "cli-222".to_string(),
                serde_json::json!({ "source": "core", "record": rec_cli_222_core })
            ),
            (
                "cli-333".to_string(),
                serde_json::json!({ "source": "pending:seq=2", "record": rec_cli_333_pending })
            ),
            (
                "cli-444".to_string(),
                serde_json::json!({ "source": "core", "record": rec_cli_444_core })
            ),
        ],
        "expected exact deduplicated 4-row output across multi-page Core scan, got: {std_a2_ok}"
    );

    // Procedure B Step 1 pending hit, Step 2 page-1 & page-2 delivered hits (0), miss (1), and page-2 failure (2).
    let out_b1 = run_script(&scripts[2], "cli-333", "ok");
    assert!(out_b1.status.success());
    let b1_line = String::from_utf8_lossy(&out_b1.stdout);
    let b1_json_str = b1_line
        .trim_end()
        .strip_prefix("pending: 2 cli-333 ")
        .unwrap_or_else(|| panic!("expected 'pending: 2 cli-333 <json>', got: {b1_line}"));
    let b1_record: Value = serde_json::from_str(b1_json_str).unwrap();
    assert_eq!(b1_record, rec_cli_333_pending);

    let out_b2_hit = run_script(&scripts[3], "cli-222", "ok");
    assert!(out_b2_hit.status.success());
    let b2_line = String::from_utf8_lossy(&out_b2_hit.stdout);
    let b2_json_str = b2_line
        .trim_end()
        .strip_prefix("delivered: ")
        .unwrap_or_else(|| panic!("expected 'delivered: <json>', got: {b2_line}"));
    let b2_record: Value = serde_json::from_str(b2_json_str).unwrap();
    assert_eq!(b2_record, rec_cli_222_core);

    let out_b2_page2_hit = run_script(&scripts[3], "cli-444", "ok");
    assert!(out_b2_page2_hit.status.success());
    let b2_p2_line = String::from_utf8_lossy(&out_b2_page2_hit.stdout);
    let b2_p2_json_str = b2_p2_line
        .trim_end()
        .strip_prefix("delivered: ")
        .unwrap_or_else(|| panic!("expected 'delivered: <json>', got: {b2_p2_line}"));
    let b2_p2_record: Value = serde_json::from_str(b2_p2_json_str).unwrap();
    assert_eq!(b2_p2_record, rec_cli_444_core);

    let out_b2_miss = run_script(&scripts[3], "cli-999", "ok");
    assert_eq!(out_b2_miss.status.code(), Some(1));
    assert!(String::from_utf8_lossy(&out_b2_miss.stdout).contains("not_found: cli-999"));

    let out_b2_p2 = run_script(&scripts[3], "cli-999", "fail_page2");
    assert_eq!(out_b2_p2.status.code(), Some(2));
    assert!(String::from_utf8_lossy(&out_b2_p2.stderr).contains("INCOMPLETE:"));

    // Procedure A must also accept an empty RUN_ID="" (for leading-hyphen caller IDs) and reject unset RUN_ID.
    let empty_snap = dir.path().join("snap-empty.json");
    let out_empty_a1 = std::process::Command::new("sh")
        .args(["-c", &scripts[0]])
        .env("PATH", &path_env)
        .env("RUN_ID", "")
        .env("GATEWAY_STATE_DIR", &gw_state)
        .env("OUTBOX_SNAPSHOT", &empty_snap)
        .output()
        .unwrap();
    assert!(
        out_empty_a1.status.success(),
        "A1 empty RUN_ID failed: {}",
        String::from_utf8_lossy(&out_empty_a1.stderr)
    );
    let out_empty_a2 = std::process::Command::new("sh")
        .args(["-c", &scripts[1]])
        .env("PATH", &path_env)
        .env("RUN_ID", "")
        .env("CORE_STATE_DIR", &core_state)
        .env("OUTBOX_SNAPSHOT", &empty_snap)
        .env("FAKE_CORE_MODE", "ok")
        .output()
        .unwrap();
    assert!(
        out_empty_a2.status.success(),
        "A2 empty RUN_ID failed: {}",
        String::from_utf8_lossy(&out_empty_a2.stderr)
    );
    let empty_stdout = String::from_utf8_lossy(&out_empty_a2.stdout);
    let empty_rows: Vec<(String, Value)> = empty_stdout
        .lines()
        .map(|line| {
            let (req_id, json_str) = line
                .split_once(' ')
                .unwrap_or_else(|| panic!("expected '<request_id> <json>' line, got: {line}"));
            let row: Value = serde_json::from_str(json_str).unwrap();
            (req_id.to_string(), row)
        })
        .collect();
    assert_eq!(
        empty_rows,
        vec![
            (
                "-retry".to_string(),
                serde_json::json!({ "source": "core", "record": rec_retry_core })
            ),
            (
                "-retry.2".to_string(),
                serde_json::json!({ "source": "pending:seq=3", "record": rec_retry2_pending })
            ),
        ]
    );

    for unset_script in [&scripts[0], &scripts[1]] {
        let out_unset = std::process::Command::new("sh")
            .args(["-c", unset_script])
            .env("PATH", &path_env)
            .env_remove("RUN_ID")
            .env("GATEWAY_STATE_DIR", &gw_state)
            .env("CORE_STATE_DIR", &core_state)
            .env("OUTBOX_SNAPSHOT", &empty_snap)
            .output()
            .unwrap();
        assert!(!out_unset.status.success(), "unset RUN_ID must fail guard");
    }
}
