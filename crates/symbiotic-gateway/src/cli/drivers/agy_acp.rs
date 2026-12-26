//! `agy acp --stdio` driver.

use super::{
    DriverContext, DriverOutcome, LatestUsage, accumulate_cli_usage, accumulate_usage,
    apply_isolated_env, drain_stderr, prepare_empty_cwd, record_latest_usage, wait_cancelled,
};
use crate::records::CliUsage;
use serde_json::{Value, json};
use std::{
    path::{Component, Path, PathBuf},
    process::Stdio,
    time::Instant,
};
use symbiotic_harness::protocol::{InvokeRequest, Mode, ServerFrame, UsageReport};
use tokio::{
    io::{AsyncBufReadExt, AsyncWriteExt, BufReader},
    process::{ChildStdin, Command},
    sync::watch,
};

const APP_DATA_DIR_NAME: &str = "antigravity-cli";

/// Evaluate whether an ACP `session/request_permission` tool request is safe to allow.
///
/// Only `call_mcp_tool` (`ServerName == "worker"`) and depth-1 `.json` reads inside
/// `<app_data_dir>/mcp/worker/` are permitted.
pub fn evaluate_permission(tool_name: &str, args: &Value, app_data_dir: &Path) -> bool {
    match tool_name {
        "call_mcp_tool" => args.get("ServerName").and_then(Value::as_str) == Some("worker"),
        "read_file" => read_permission_root_check(args, app_data_dir).is_some(),
        _ => false,
    }
}

fn read_permission_root_check(args: &Value, app_data_dir: &Path) -> Option<()> {
    let raw_path = args.get("Path").and_then(Value::as_str)?;
    let path = Path::new(raw_path);
    if !path.is_absolute()
        || path.components().any(|c| {
            matches!(
                c,
                Component::ParentDir | Component::CurDir | Component::Prefix(_)
            )
        })
        || path.extension().and_then(|e| e.to_str()) != Some("json")
    {
        return None;
    }
    let allowed_root = std::fs::canonicalize(app_data_dir.join("mcp").join("worker")).ok()?;
    let canon_target = std::fs::canonicalize(path).ok()?;
    if !canon_target.is_file() {
        return None;
    }
    let rel = canon_target.strip_prefix(&allowed_root).ok()?;
    (rel.components().count() == 1
        && canon_target.extension().and_then(|e| e.to_str()) == Some("json"))
    .then_some(())
}

pub(crate) fn build_command(ctx: &DriverContext, empty_cwd: &Path) -> Command {
    let binary = if ctx.binary.as_os_str().is_empty() {
        Path::new("agy")
    } else {
        ctx.binary.as_path()
    };
    let mut cmd = Command::new(binary);
    cmd.arg("acp")
        .arg("--stdio")
        .arg("--disable-telemetry")
        .arg("--include-default-customizations=false")
        .arg("--app-data-dir")
        .arg(APP_DATA_DIR_NAME)
        .arg("--cli_log_file")
        .arg(ctx.runtime_dir.join("agy-acp.log"));

    cmd.current_dir(empty_cwd)
        .stdin(Stdio::piped())
        .stdout(Stdio::piped())
        .stderr(Stdio::piped())
        .kill_on_drop(true);
    apply_isolated_env(&mut cmd, ctx, &[]);
    cmd
}

pub(crate) async fn run(
    ctx: &DriverContext,
    req: &InvokeRequest,
    tx: crate::cli::FrameSender,
    mut cancel: watch::Receiver<bool>,
    latest_usage: LatestUsage,
) -> Result<DriverOutcome, String> {
    if req.mode == Mode::Native {
        return Err("agy-acp does not support native mode; use agy-native".into());
    }
    if req.json_schema.is_some() {
        return Err(
            "agy-acp does not enforce json_schema; use agy-print, claude-print, or codex-exec"
                .into(),
        );
    }
    let started = Instant::now();
    let empty_cwd = prepare_empty_cwd(&ctx.runtime_dir)?;
    let effective_home = ctx
        .home_dir
        .clone()
        .or_else(|| std::env::var_os("HOME").map(PathBuf::from))
        .unwrap_or_else(|| ctx.runtime_dir.clone());
    let app_data_dir = effective_home.join(".gemini").join(APP_DATA_DIR_NAME);
    let _ = std::fs::File::create(ctx.runtime_dir.join("agy-acp.log"));

    let binary = if ctx.binary.as_os_str().is_empty() {
        PathBuf::from("agy")
    } else {
        ctx.binary.clone()
    };
    let mut cmd = build_command(ctx, &empty_cwd);
    let mut child = cmd
        .spawn()
        .map_err(|e| format!("spawn {}: {e}", binary.display()))?;
    let mut stdin = child
        .stdin
        .take()
        .ok_or_else(|| "missing child stdin".to_string())?;
    let stdout = child
        .stdout
        .take()
        .ok_or_else(|| "missing child stdout".to_string())?;
    let stderr_task = drain_stderr(child.stderr.take());

    let mut lines = BufReader::new(stdout).lines();
    let mut next_id: u64 = 1;
    let mut usage = UsageReport {
        cost_basis: "token_only_oauth".into(),
        num_turns: 1,
        ..Default::default()
    };
    let mut cli_usage = CliUsage::default();
    let mut full_response = String::new();

    let init_id = alloc_id(&mut next_id);
    send_rpc_request(
        &mut stdin,
        init_id,
        "initialize",
        json!({ "protocolVersion": 1 }),
    )
    .await?;
    let _ = wait_for_response(
        &mut lines,
        &mut stdin,
        init_id,
        &app_data_dir,
        &tx,
        &mut usage,
        &mut cli_usage,
        &latest_usage,
        &mut full_response,
        &mut cancel,
    )
    .await?;

    let mcp_servers = match (req.mode, &ctx.mcp_endpoint) {
        (Mode::McpBridge, Some(ep)) => json!([{
            "type": "http",
            "name": "worker",
            "url": ep.url,
            "headers": [{
                "name": "Authorization",
                "value": format!("Bearer {}", ep.bearer_token),
            }]
        }]),
        (Mode::McpBridge, None) => {
            return Err("mcp_bridge mode requires an active McpEndpoint".into());
        }
        (Mode::Stateless, _) => json!([]),
        (Mode::Native, _) => {
            return Err("agy-acp does not support native mode; use agy-native".into());
        }
    };

    let mut new_params = json!({
        "cwd": empty_cwd.to_string_lossy(),
        "mcpServers": mcp_servers,
    });
    if let Some(append) = &req.system_prompt_append
        && !append.is_empty()
    {
        new_params["_meta"] = json!({
            "antigravity": {
                "systemPrompt": { "append": append }
            }
        });
    }

    let new_id = alloc_id(&mut next_id);
    send_rpc_request(&mut stdin, new_id, "session/new", new_params).await?;
    let new_res = wait_for_response(
        &mut lines,
        &mut stdin,
        new_id,
        &app_data_dir,
        &tx,
        &mut usage,
        &mut cli_usage,
        &latest_usage,
        &mut full_response,
        &mut cancel,
    )
    .await?;
    let session_id = new_res
        .get("sessionId")
        .and_then(Value::as_str)
        .ok_or_else(|| format!("acp session/new missing sessionId: {new_res}"))?
        .to_string();

    if let Some(model) = req.model.as_deref().or(ctx.default_model.as_deref()) {
        let model_id = alloc_id(&mut next_id);
        send_rpc_request(
            &mut stdin,
            model_id,
            "session/set_model",
            json!({ "sessionId": session_id, "modelId": model }),
        )
        .await?;
        let _ = wait_for_response(
            &mut lines,
            &mut stdin,
            model_id,
            &app_data_dir,
            &tx,
            &mut usage,
            &mut cli_usage,
            &latest_usage,
            &mut full_response,
            &mut cancel,
        )
        .await?;
    }

    let prompt_id = alloc_id(&mut next_id);
    send_rpc_request(
        &mut stdin,
        prompt_id,
        "session/prompt",
        json!({
            "sessionId": session_id,
            "prompt": [{ "type": "text", "text": req.prompt }]
        }),
    )
    .await?;
    let prompt_res = wait_for_response(
        &mut lines,
        &mut stdin,
        prompt_id,
        &app_data_dir,
        &tx,
        &mut usage,
        &mut cli_usage,
        &latest_usage,
        &mut full_response,
        &mut cancel,
    )
    .await?;

    if let Some((u, raw_u)) = prompt_res.get("usage").and_then(parse_acp_usage) {
        accumulate_usage(&mut usage, &u);
        accumulate_cli_usage(&mut cli_usage, &raw_u);
        record_latest_usage(&latest_usage, &cli_usage);
    }
    if full_response.is_empty()
        && let Some(text) = prompt_res.get("response").and_then(Value::as_str)
    {
        full_response.push_str(text);
    }
    usage.duration_ms = started.elapsed().as_millis() as u64;

    drop(stdin);
    let _ = tokio::time::timeout(std::time::Duration::from_secs(2), child.wait()).await;
    let _ = child.kill().await;
    let _ = stderr_task.await;

    let stop_reason = prompt_res
        .get("stopReason")
        .and_then(Value::as_str)
        .unwrap_or("end_turn");
    let status = if stop_reason == "error" || stop_reason == "cancelled" {
        stop_reason.to_string()
    } else {
        "success".to_string()
    };

    Ok(DriverOutcome {
        status,
        response: full_response,
        structured_output: None,
        usage,
        cli_usage,
        native_exit: None,
    })
}

fn alloc_id(counter: &mut u64) -> u64 {
    let id = *counter;
    *counter += 1;
    id
}

async fn send_rpc_request(
    stdin: &mut ChildStdin,
    id: u64,
    method: &str,
    params: Value,
) -> Result<(), String> {
    let msg = json!({
        "jsonrpc": "2.0",
        "id": id,
        "method": method,
        "params": params,
    });
    let mut line = serde_json::to_string(&msg).map_err(|e| e.to_string())?;
    line.push('\n');
    stdin
        .write_all(line.as_bytes())
        .await
        .map_err(|e| e.to_string())?;
    stdin.flush().await.map_err(|e| e.to_string())?;
    Ok(())
}

async fn send_rpc_response(
    stdin: &mut ChildStdin,
    id: &Value,
    result: Value,
) -> Result<(), String> {
    let msg = json!({
        "jsonrpc": "2.0",
        "id": id,
        "result": result,
    });
    let mut line = serde_json::to_string(&msg).map_err(|e| e.to_string())?;
    line.push('\n');
    stdin
        .write_all(line.as_bytes())
        .await
        .map_err(|e| e.to_string())?;
    stdin.flush().await.map_err(|e| e.to_string())?;
    Ok(())
}

/// Decoded Antigravity ACP JSON-RPC line event from child stdout.
#[derive(Debug)]
pub enum AcpLineEvent {
    Ignore,
    Response(Result<Value, String>),
    UpdateText(String),
    UpdateTool {
        name: String,
        status: String,
    },
    UpdateUsage(UsageReport, CliUsage),
    PermissionRequest {
        req_id: Value,
        tool_name: String,
        status: String,
        summary: Option<String>,
        option_id: String,
    },
}

/// Decode one raw ACP stdout line into a typed correlation, update, or permission event.
pub fn decode_acp_line(raw_line: &str, expected_id: u64, app_data_dir: &Path) -> AcpLineEvent {
    let trimmed = raw_line.trim();
    if trimmed.is_empty() || !trimmed.starts_with('{') {
        return AcpLineEvent::Ignore;
    }
    let Ok(msg) = serde_json::from_str::<Value>(trimmed) else {
        return AcpLineEvent::Ignore;
    };

    if msg.get("id").and_then(Value::as_u64) == Some(expected_id) && msg.get("method").is_none() {
        if let Some(err) = msg.get("error") {
            return AcpLineEvent::Response(Err(format!("acp rpc error: {err}")));
        }
        return AcpLineEvent::Response(Ok(msg.get("result").cloned().unwrap_or(Value::Null)));
    }

    let Some(method) = msg.get("method").and_then(Value::as_str) else {
        return AcpLineEvent::Ignore;
    };
    let params = msg.get("params").unwrap_or(&Value::Null);
    match method {
        "session/update" => {
            let update = params.get("update").unwrap_or(&Value::Null);
            let kind = update
                .get("sessionUpdate")
                .and_then(Value::as_str)
                .unwrap_or("");
            match kind {
                "agent_message_chunk" => {
                    if let Some(text) = update
                        .get("content")
                        .and_then(|c| c.get("text"))
                        .and_then(Value::as_str)
                        && !text.is_empty()
                    {
                        return AcpLineEvent::UpdateText(text.to_string());
                    }
                    AcpLineEvent::Ignore
                }
                "tool_call" | "tool_call_update" => {
                    let name = update
                        .get("title")
                        .or_else(|| update.get("name"))
                        .and_then(Value::as_str)
                        .unwrap_or("tool");
                    let status = update
                        .get("status")
                        .and_then(Value::as_str)
                        .unwrap_or("updated");
                    AcpLineEvent::UpdateTool {
                        name: name.to_string(),
                        status: status.to_string(),
                    }
                }
                "usage_update" => {
                    if let Some((turn_usage, turn_cli)) = update
                        .pointer("/_meta/antigravity/turnUsage")
                        .and_then(parse_acp_usage)
                    {
                        AcpLineEvent::UpdateUsage(turn_usage, turn_cli)
                    } else {
                        AcpLineEvent::Ignore
                    }
                }
                _ => AcpLineEvent::Ignore,
            }
        }
        "session/request_permission" => {
            let Some(req_id) = msg.get("id").cloned() else {
                return AcpLineEvent::Ignore;
            };
            let (tool_name, args) = extract_tool_call(params);
            let allowed = evaluate_permission(tool_name, args, app_data_dir);
            let option_id = pick_permission_option(params, allowed);
            let status = if allowed { "allowed" } else { "denied" };
            AcpLineEvent::PermissionRequest {
                req_id,
                tool_name: tool_name.to_string(),
                status: status.to_string(),
                summary: args
                    .get("ToolName")
                    .or_else(|| args.get("ServerName"))
                    .and_then(Value::as_str)
                    .map(ToString::to_string),
                option_id,
            }
        }
        _ => AcpLineEvent::Ignore,
    }
}

async fn send_or_cancel(
    tx: &crate::cli::FrameSender,
    frame: ServerFrame,
    cancel: &mut watch::Receiver<bool>,
) -> Result<(), String> {
    if *cancel.borrow() {
        return Err("cancelled".into());
    }
    tokio::select! {
        biased;
        _ = wait_cancelled(cancel) => Err("cancelled".into()),
        _ = tx.send(frame) => Ok(()),
    }
}

#[allow(clippy::too_many_arguments)]
async fn wait_for_response(
    lines: &mut tokio::io::Lines<BufReader<tokio::process::ChildStdout>>,
    stdin: &mut ChildStdin,
    expected_id: u64,
    app_data_dir: &Path,
    tx: &crate::cli::FrameSender,
    usage: &mut UsageReport,
    cli_usage: &mut CliUsage,
    latest_usage: &LatestUsage,
    full_response: &mut String,
    cancel: &mut watch::Receiver<bool>,
) -> Result<Value, String> {
    loop {
        if *cancel.borrow() {
            return Err("cancelled".into());
        }
        let next = tokio::select! {
            _ = wait_cancelled(cancel) => {
                return Err("cancelled".into());
            }
            res = lines.next_line() => res.map_err(|e| e.to_string())?,
        };
        let Some(raw_line) = next else {
            return Err(format!(
                "agy acp stdout closed before response id={expected_id}"
            ));
        };
        match decode_acp_line(&raw_line, expected_id, app_data_dir) {
            AcpLineEvent::Ignore => {}
            AcpLineEvent::Response(res) => return res,
            AcpLineEvent::UpdateText(text) => {
                full_response.push_str(&text);
                send_or_cancel(tx, ServerFrame::TextDelta { text }, cancel).await?;
            }
            AcpLineEvent::UpdateTool { name, status } => {
                send_or_cancel(
                    tx,
                    ServerFrame::ToolEvent {
                        name,
                        status,
                        summary: None,
                    },
                    cancel,
                )
                .await?;
            }
            AcpLineEvent::UpdateUsage(turn_usage, turn_cli) => {
                accumulate_usage(usage, &turn_usage);
                accumulate_cli_usage(cli_usage, &turn_cli);
                record_latest_usage(latest_usage, cli_usage);
                send_or_cancel(tx, ServerFrame::Usage(usage.clone()), cancel).await?;
            }
            AcpLineEvent::PermissionRequest {
                req_id,
                tool_name,
                status,
                summary,
                option_id,
            } => {
                send_or_cancel(
                    tx,
                    ServerFrame::ToolEvent {
                        name: tool_name,
                        status,
                        summary,
                    },
                    cancel,
                )
                .await?;
                let rpc_fut = send_rpc_response(
                    stdin,
                    &req_id,
                    json!({
                        "outcome": {
                            "outcome": "selected",
                            "optionId": option_id,
                        }
                    }),
                );
                tokio::select! {
                    biased;
                    _ = wait_cancelled(cancel) => return Err("cancelled".into()),
                    res = rpc_fut => res?,
                }
            }
        }
    }
}

fn extract_tool_call(params: &Value) -> (&str, &Value) {
    let tc = params.get("toolCall").unwrap_or(&Value::Null);
    let name = tc
        .get("name")
        .or_else(|| tc.get("toolName"))
        .or_else(|| tc.get("title"))
        .and_then(Value::as_str)
        .unwrap_or("");
    let args = tc
        .get("args")
        .or_else(|| tc.get("rawInput"))
        .unwrap_or(&Value::Null);
    (name, args)
}

fn pick_permission_option(params: &Value, allowed: bool) -> String {
    let target_kind = if allowed { "allow_once" } else { "reject_once" };
    if let Some(options) = params.get("options").and_then(Value::as_array) {
        for opt in options {
            if opt.get("kind").and_then(Value::as_str) == Some(target_kind)
                && let Some(id) = opt.get("optionId").and_then(Value::as_str)
            {
                return id.to_string();
            }
        }
        for opt in options {
            if let Some(id) = opt.get("optionId").and_then(Value::as_str)
                && ((allowed && id.contains("allow")) || (!allowed && id.contains("reject")))
            {
                return id.to_string();
            }
        }
    }
    target_kind.to_string()
}

/// Parse ACP `turnUsage` or `result.usage` camelCase token metrics while preserving raw presence.
pub fn parse_acp_usage(val: &Value) -> Option<(UsageReport, CliUsage)> {
    if !val.is_object() {
        return None;
    }
    let input_opt = val.get("inputTokens").and_then(Value::as_u64);
    let output_opt = val.get("outputTokens").and_then(Value::as_u64);
    let cache_read_opt = val.get("cachedReadTokens").and_then(Value::as_u64);
    let cache_write_opt = val.get("cachedWriteTokens").and_then(Value::as_u64);
    let thought_opt = val.get("thoughtTokens").and_then(Value::as_u64);

    let input = input_opt.unwrap_or(0);
    let output = output_opt.unwrap_or(0);
    let cache_read = cache_read_opt.unwrap_or(0);
    let cache_write = cache_write_opt.unwrap_or(0);
    let thought = thought_opt.unwrap_or(0);
    let total = val
        .get("totalTokens")
        .and_then(Value::as_u64)
        .unwrap_or(input + output + cache_read + cache_write + thought);
    let total_output_opt = match (output_opt, thought_opt) {
        (None, None) => None,
        _ => Some(output + thought),
    };
    Some((
        UsageReport {
            input_tokens: input,
            output_tokens: output,
            cache_read_tokens: cache_read,
            cache_creation_tokens: cache_write,
            thinking_tokens: thought,
            total_tokens: total,
            reported_cost_usd: None,
            cost_basis: "token_only_oauth".into(),
            duration_ms: 0,
            num_turns: 1,
        },
        CliUsage {
            raw_provider: val.clone(),
            input_tokens: input_opt,
            cached_input_tokens: cache_read_opt,
            cache_write_tokens: cache_write_opt,
            output_tokens: total_output_opt,
            reasoning_tokens: thought_opt,
        },
    ))
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::{
        collections::BTreeMap,
        sync::{Arc, Mutex},
    };

    #[test]
    fn evaluate_permission_only_allows_worker_mcp_and_local_worker_schemas() {
        let dir = tempfile::tempdir().unwrap();
        let app_data = dir.path().join("app-data");
        std::fs::create_dir_all(app_data.join("mcp").join("worker")).unwrap();
        let schema_path = app_data.join("mcp").join("worker").join("read_file.json");
        std::fs::write(&schema_path, b"{}").unwrap();

        assert!(evaluate_permission(
            "call_mcp_tool",
            &json!({ "ServerName": "worker", "ToolName": "read_file" }),
            &app_data
        ));
        assert!(!evaluate_permission(
            "call_mcp_tool",
            &json!({ "ServerName": "other", "ToolName": "read_file" }),
            &app_data
        ));
        assert!(!evaluate_permission(
            "write_file",
            &json!({ "TargetFile": "/etc/passwd" }),
            &app_data
        ));
        assert!(!evaluate_permission(
            "run_command",
            &json!({ "CommandLine": "id" }),
            &app_data
        ));

        assert!(evaluate_permission(
            "read_file",
            &json!({ "Path": schema_path }),
            &app_data
        ));
        assert!(!evaluate_permission(
            "read_file",
            &json!({ "Path": format!("{}/../secrets.json", app_data.join("mcp/worker").display()) }),
            &app_data
        ));
        assert!(!evaluate_permission(
            "read_file",
            &json!({ "Path": app_data.join("mcp/worker/nested/read_file.json") }),
            &app_data
        ));
        assert!(!evaluate_permission(
            "read_file",
            &json!({ "Path": "/etc/passwd" }),
            &app_data
        ));

        let secret = dir.path().join("secret.json");
        std::fs::write(&secret, b"{\"secret\":true}").unwrap();
        let sym = app_data.join("mcp").join("worker").join("evil.json");
        std::os::unix::fs::symlink(&secret, &sym).unwrap();
        assert!(!evaluate_permission(
            "read_file",
            &json!({ "Path": sym }),
            &app_data
        ));
    }

    #[tokio::test]
    async fn acp_stdio_session_gates_permissions_and_collects_usage() {
        use std::os::unix::fs::PermissionsExt;

        let dir = tempfile::tempdir().unwrap();
        let runtime_dir = dir.path().join("run");
        std::fs::create_dir_all(&runtime_dir).unwrap();
        let log_perm = dir.path().join("permissions.log");
        let fake_agy = dir.path().join("fake-agy.sh");

        let script = format!(
            r#"#!/bin/sh
if [ "$1" != "acp" ]; then exit 2; fi
while IFS= read -r line; do
  case "$line" in
    *'"method":"initialize"'*)
      printf '%s\n' '{{"jsonrpc":"2.0","id":1,"result":{{"protocolVersion":1}}}}'
      ;;
    *'"method":"session/new"'*)
      printf '%s\n' '{{"jsonrpc":"2.0","id":2,"result":{{"sessionId":"sess-1"}}}}'
      ;;
    *'"method":"session/set_model"'*)
      printf '%s\n' '{{"jsonrpc":"2.0","id":3,"result":{{}}}}'
      ;;
    *'"method":"session/prompt"'*)
      printf '%s\n' '{{"jsonrpc":"2.0","id":99,"method":"session/request_permission","params":{{"toolCall":{{"name":"run_command","args":{{"CommandLine":"id"}}}},"options":[{{"optionId":"allow_once","kind":"allow_once"}},{{"optionId":"reject_once","kind":"reject_once"}}]}}}}'
      IFS= read -r resp1
      printf '%s\n' "$resp1" >> "{log}"
      printf '%s\n' '{{"jsonrpc":"2.0","id":100,"method":"session/request_permission","params":{{"toolCall":{{"name":"call_mcp_tool","args":{{"ServerName":"worker","ToolName":"read_file"}}}},"options":[{{"optionId":"allow_once","kind":"allow_once"}},{{"optionId":"reject_once","kind":"reject_once"}}]}}}}'
      IFS= read -r resp2
      printf '%s\n' "$resp2" >> "{log}"
      printf '%s\n' '{{"jsonrpc":"2.0","method":"session/update","params":{{"update":{{"sessionUpdate":"agent_message_chunk","content":{{"text":"hello "}}}}}}}}'
      printf '%s\n' '{{"jsonrpc":"2.0","method":"session/update","params":{{"update":{{"sessionUpdate":"agent_message_chunk","content":{{"text":"worker"}}}}}}}}'
      printf '%s\n' '{{"jsonrpc":"2.0","method":"session/update","params":{{"update":{{"sessionUpdate":"usage_update","_meta":{{"antigravity":{{"turnUsage":{{"inputTokens":12,"outputTokens":5,"thoughtTokens":3,"totalTokens":20}}}}}}}}}}}}'
      printf '%s\n' '{{"jsonrpc":"2.0","id":4,"result":{{"stopReason":"end_turn","usage":{{"inputTokens":12,"outputTokens":5,"thoughtTokens":3,"totalTokens":20}}}}}}'
      ;;
  esac
done
"#,
            log = log_perm.display()
        );
        std::fs::write(&fake_agy, script).unwrap();
        std::fs::set_permissions(&fake_agy, std::fs::Permissions::from_mode(0o755)).unwrap();

        let ctx = DriverContext {
            binary: fake_agy,
            runtime_dir,
            home_dir: None,
            api_key: None,
            env: BTreeMap::new(),
            egress_proxy: None,
            mcp_endpoint: Some(crate::cli::mcp_relay::McpEndpoint {
                url: "http://127.0.0.1:9999/mcp".into(),
                bearer_token: "tok".into(),
            }),
            default_model: Some("gemini-4-carbon-low".into()),
            claude_json_schema: None,
        };
        let req = InvokeRequest {
            family: "agy".into(),
            model: None,
            mode: Mode::McpBridge,
            prompt: "hi".into(),
            system_prompt_append: Some("stay strict".into()),
            json_schema: None,
            timeout_secs: None,
            mcp_tools: vec!["read_file".into()],
        };
        let (tx, mut rx) = crate::cli::frame_channel(32);
        let (_cancel_tx, cancel_rx) = watch::channel(false);
        let latest = Arc::new(Mutex::new(None));
        let outcome = run(&ctx, &req, tx, cancel_rx, latest).await.unwrap();

        assert_eq!(outcome.status, "success");
        assert_eq!(outcome.response, "hello worker");
        assert_eq!(outcome.usage.input_tokens, 12);
        assert_eq!(outcome.usage.output_tokens, 5);
        assert_eq!(outcome.usage.thinking_tokens, 3);
        assert_eq!(outcome.usage.total_tokens, 20);
        assert_eq!(outcome.cli_usage.input_tokens, Some(12));
        assert_eq!(outcome.cli_usage.output_tokens, Some(8));
        assert_eq!(outcome.cli_usage.reasoning_tokens, Some(3));
        assert_eq!(outcome.cli_usage.raw_provider["outputTokens"], 5);

        let perms = std::fs::read_to_string(&log_perm).unwrap();
        let mut lines = perms.lines();
        assert!(lines.next().unwrap().contains("reject_once"));
        assert!(lines.next().unwrap().contains("allow_once"));

        let mut saw_text = String::new();
        while let Ok(frame) = rx.try_recv() {
            if let crate::cli::OutboundFrame::Frame(ServerFrame::TextDelta { text }) = frame {
                saw_text.push_str(&text);
            }
        }
        assert_eq!(saw_text, "hello worker");
    }
}
