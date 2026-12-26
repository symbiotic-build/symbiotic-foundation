#![cfg(unix)]

use serde_json::{Value, json};
use sha2::{Digest, Sha256};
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

/// Core weekly quota exhaustion refusal, `allow_over_limit` decision reopening, and clean daily `reconcile`.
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

/// Outbox-first lookup plus paginated Core `events.since` deduplication by `request_id`.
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
                "driver": "agy-print",
                "binary": "/unused/agy"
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

/// Completed native turns without provider usage record `usage: null` and fail Core `reconcile` in `requests.without_usage`.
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
                "tested_binary_sha256": hex::encode(Sha256::digest(fs::read(&fake_agy).unwrap())),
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

/// Exact `request_id` recovery stops on a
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
                "driver": "agy-print",
                "binary": "/unused/agy"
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
