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

#[tokio::test]
async fn gateway_cli_codex_real_core_refusal_allowance_and_reconcile() {
    let dir = tempfile::tempdir().unwrap();
    let core_state = dir.path().join("core-state");
    let gw_state = dir.path().join("gw-state");
    let gw_run = dir.path().join("gw-run");
    let gw_runtime = dir.path().join("gw-runtime");
    let codex_home = dir.path().join("codex-home");
    let ws = dir.path().join("workspace");
    let empty_warden = dir.path().join("warden-state");
    for d in [
        &core_state,
        &gw_state,
        &gw_run,
        &gw_runtime,
        &codex_home,
        &ws,
        &empty_warden,
    ] {
        fs::create_dir_all(d).unwrap();
        fs::set_permissions(d, fs::Permissions::from_mode(0o700)).unwrap();
    }

    let core_dir_task = core_state.clone();
    let core_task = tokio::spawn(async move {
        let _ = symbiotic_core_service::server::serve(&core_dir_task).await;
    });

    // Wait for real Core readiness via bounded events.since.
    let core_ready_deadline = tokio::time::Instant::now() + Duration::from_secs(5);
    loop {
        if let Ok(Ok(rep)) = tokio::time::timeout(
            Duration::from_millis(500),
            symbiotic_core_service::server::request(
                &core_state,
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
            "accounts": [{
                "tenant": "research",
                "id": "codex-1",
                "family": "codex",
                "driver": "codex-exec",
                "binary": fake_codex,
                "home_dir": codex_home,
                "default_model": "gpt-5.4"
            }]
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
            e["kind"] == "model.request"
                && e["payload"]["account"] == "research/codex-1"
                && e["payload"]["job_id"] == run_id
                && e["payload"]["status"] == 402
                && e["payload"]["refused"] == "quota_exhausted"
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

    core_task.abort();
}
