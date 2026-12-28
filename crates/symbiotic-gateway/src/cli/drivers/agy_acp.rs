//! `agy acp --stdio` driver.

use super::{
    DriverContext, DriverOutcome, LatestUsage, accumulate_cli_usage, accumulate_usage,
    apply_isolated_env, drain_stderr, prepare_agy_cwd, record_latest_usage, wait_cancelled,
};
use crate::records::CliUsage;
use serde_json::{Value, json};
use std::{
    path::{Path, PathBuf},
    process::Stdio,
    time::Instant,
};
use symbiotic_harness::protocol::{InvokeRequest, Mode, ServerFrame, UsageReport};
use tokio::{
    io::{AsyncBufReadExt, AsyncWriteExt, BufReader},
    process::{ChildStdin, Command},
    sync::watch,
};

/// The switches of every session, one per line. The marker test reads the same file.
const ARGS: &str = include_str!("agy_acp.args");

/// Decide an ACP `session/request_permission` request. Only tools of the worker are allowed: `mcp_worker_<tool>`, or
/// `call_mcp_tool` when `agy` did not give the tools to the model directly.
///
/// `agy` must have no other tool ([`super::prepare_agy_cwd`]). This refusal is the second line for the case that an
/// update brings one back; some of its own tools never asked.
pub fn evaluate_permission(tool_name: &str, args: &Value) -> bool {
    tool_name.starts_with("mcp_worker_")
        || (tool_name == "call_mcp_tool"
            && args.get("ServerName").and_then(Value::as_str) == Some("worker"))
}

/// `agy` 1.6.4 puts a tool answer of more than 10 240 bytes into a file and gives the model only the path. Its
/// agent here cannot open files, so the model would go on without the answer.
pub(crate) const MAX_ANSWER_BYTES: usize = 10_000;

/// Make `agy` give the description of every worker tool to the model directly. By default it writes them to files
/// that the model must open. The agent here cannot open files, so the model would guess the parameters. `agy` gives
/// them directly when it cannot write the files (<https://antigravity.google/docs/mcp#tool-loading-lazy-vs-eager>),
/// so an empty file takes the place of their folder.
fn give_tools_directly(home: &Path) -> std::io::Result<()> {
    let descriptions = home.join(".gemini/antigravity-cli/mcp");
    std::fs::create_dir_all(&descriptions)?;
    let worker = descriptions.join("worker");
    if worker.is_dir() {
        // Another call may do the same now. If a folder is still there, the next line reports it.
        let _ = std::fs::remove_dir_all(&worker);
    }
    std::fs::File::create(worker).map(drop)
}

/// Delete what `agy` stored about one session: the task, every tool answer and the model's text. Its login lies in
/// the same folder. `agy` has no switch that turns this off, and `agy conversations clean` leaves the folder
/// `brain/<id>` with every tool answer (1.6.4). The first 80 characters of the task stay in `agy`'s overview.
async fn forget_session(home: &Path, session_id: &str) -> std::io::Result<()> {
    if uuid::Uuid::parse_str(session_id).is_err() {
        return Err(std::io::Error::other("the session id is not a UUID"));
    }
    let data = home.join(".gemini/antigravity-cli");
    let gone = |result: std::io::Result<()>| match result {
        Err(error) if error.kind() != std::io::ErrorKind::NotFound => Err(error),
        _ => Ok(()),
    };
    gone(tokio::fs::remove_dir_all(data.join("brain").join(session_id)).await)?;
    for file in [
        format!("annotations/{session_id}.pbtxt"),
        format!("presence/{session_id}.lock"),
        format!("conversations/{session_id}.db"),
        format!("conversations/{session_id}.db-wal"),
        format!("conversations/{session_id}.db-shm"),
    ] {
        gone(tokio::fs::remove_file(data.join(file)).await)?;
    }
    Ok(())
}

/// Deletes the stored session when the call ends, also when a time limit drops the call. Keep it before the child
/// process: the child is then dropped, and so killed, first.
pub(crate) struct StoredSession {
    home: Option<PathBuf>,
    pub(crate) id: Option<String>,
}

impl StoredSession {
    /// The session has no name yet. Set `id` when `agy` tells it.
    pub(crate) fn of(ctx: &DriverContext) -> Self {
        Self {
            home: ctx.home_dir.clone(),
            id: None,
        }
    }
}

impl Drop for StoredSession {
    fn drop(&mut self) {
        let (Some(home), Some(id)) = (self.home.take(), self.id.take()) else {
            return;
        };
        tokio::spawn(async move {
            // The second pass catches what the dying process still wrote during the first.
            let _ = forget_session(&home, &id).await;
            tokio::time::sleep(std::time::Duration::from_secs(1)).await;
            if let Err(error) = forget_session(&home, &id).await {
                tracing::warn!(code = "agy_session_not_deleted", session = %id, %error, "agy's stored session stays on disk");
            }
        });
    }
}

pub(crate) fn build_command(ctx: &DriverContext, empty_cwd: &Path) -> Command {
    let mut cmd = Command::new(&ctx.binary);
    cmd.args(ARGS.lines())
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
    let empty_cwd = prepare_agy_cwd(&ctx.runtime_dir)?;
    let _ = std::fs::File::create(ctx.runtime_dir.join("agy-acp.log"));

    if let Some(home) = &ctx.home_dir {
        give_tools_directly(home).map_err(|e| format!("prepare the worker's tools: {e}"))?;
    }
    let mut stored = StoredSession::of(ctx);
    let mut cmd = build_command(ctx, &empty_cwd);
    let mut child = cmd
        .spawn()
        .map_err(|e| format!("spawn {}: {e}", ctx.binary.display()))?;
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
    stored.id = Some(session_id.clone());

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
pub fn decode_acp_line(raw_line: &str, expected_id: u64) -> AcpLineEvent {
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
            let allowed = evaluate_permission(tool_name, args);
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
        match decode_acp_line(&raw_line, expected_id) {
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
///
/// In Antigravity ACP, `turnUsage` and `result.usage` are cumulative across turns, `outputTokens`
/// already includes `thoughtTokens`, and `inputTokens` excludes `cachedReadTokens` and
/// `cachedWriteTokens`. Normalized [`CliUsage`] follows `symbiotic-core-service`'s contract where
/// `input_tokens` includes cached/cache-write tokens and `output_tokens` includes reasoning tokens.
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
    let total_input_opt = match (input_opt, cache_read_opt, cache_write_opt) {
        (None, None, None) => None,
        _ => Some(input.saturating_add(cache_read).saturating_add(cache_write)),
    };
    let total_output_opt = match (output_opt, thought_opt) {
        (None, None) => None,
        (Some(out), Some(th)) => Some(out.max(th)),
        (Some(out), None) => Some(out),
        (None, Some(th)) => Some(th),
    };
    let total = val
        .get("totalTokens")
        .and_then(Value::as_u64)
        .unwrap_or_else(|| {
            input
                .saturating_add(cache_read)
                .saturating_add(cache_write)
                .saturating_add(output.max(thought))
        });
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
            input_tokens: total_input_opt,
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
    fn only_tools_of_the_worker_are_allowed() {
        let call = |server: &str| json!({ "ServerName": server, "ToolName": "read_file" });
        assert!(evaluate_permission("call_mcp_tool", &call("worker")));
        assert!(!evaluate_permission("call_mcp_tool", &call("other")));
        assert!(!evaluate_permission("call_mcp_tool", &json!({})));
        assert!(evaluate_permission(
            "mcp_worker_read_file",
            &json!({ "path": "a.rs" })
        ));
        for own in [
            "read_file",
            "write_file",
            "run_command",
            "invoke_subagent",
            "mcp_other_read_file",
            "mcp_worker",
        ] {
            assert!(!evaluate_permission(own, &call("worker")), "{own}");
        }
    }

    #[test]
    fn the_session_starts_as_the_agent_without_own_tools() {
        let args: Vec<&str> = ARGS.lines().collect();
        assert!(
            args.windows(2)
                .any(|pair| pair == ["--agent", super::super::AGY_AGENT])
        );
        assert!(args.contains(&"--include-default-customizations=false"));
        assert!(!args.contains(&"--dangerously-skip-permissions"));
    }

    #[tokio::test]
    async fn acp_stdio_session_gates_permissions_and_collects_usage() {
        use crate::cli::make_program::make_program;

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
      printf '%s\n' '{{"jsonrpc":"2.0","method":"session/update","params":{{"update":{{"sessionUpdate":"usage_update","_meta":{{"antigravity":{{"turnUsage":{{"inputTokens":12,"cachedReadTokens":3,"outputTokens":5,"thoughtTokens":3,"totalTokens":20}}}}}}}}}}}}'
      printf '%s\n' '{{"jsonrpc":"2.0","id":4,"result":{{"stopReason":"end_turn","usage":{{"inputTokens":12,"cachedReadTokens":3,"outputTokens":5,"thoughtTokens":3,"totalTokens":20}}}}}}'
      ;;
  esac
done
"#,
            log = log_perm.display()
        );
        std::fs::write(&fake_agy, script).unwrap();
        make_program(&fake_agy);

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
        assert_eq!(outcome.usage.cache_read_tokens, 3);
        assert_eq!(outcome.usage.output_tokens, 5);
        assert_eq!(outcome.usage.thinking_tokens, 3);
        assert_eq!(outcome.usage.total_tokens, 20);
        assert_eq!(outcome.cli_usage.input_tokens, Some(15));
        assert_eq!(outcome.cli_usage.cached_input_tokens, Some(3));
        assert_eq!(outcome.cli_usage.output_tokens, Some(5));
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

    #[test]
    fn parse_acp_usage_does_not_double_count_thought_tokens_and_includes_cached_input() {
        // ACP `outputTokens` already includes `thoughtTokens`, and `inputTokens` excludes cached
        // reads/writes. Neither `CliUsage.output_tokens` nor the fallback `total_tokens` may add
        // `thoughtTokens` on top of `outputTokens`.
        let (usage, cli) = parse_acp_usage(&json!({
            "inputTokens": 100,
            "cachedReadTokens": 40,
            "cachedWriteTokens": 10,
            "outputTokens": 50,
            "thoughtTokens": 30
        }))
        .unwrap();
        assert_eq!(usage.input_tokens, 100);
        assert_eq!(usage.cache_read_tokens, 40);
        assert_eq!(usage.cache_creation_tokens, 10);
        assert_eq!(usage.output_tokens, 50);
        assert_eq!(usage.thinking_tokens, 30);
        assert_eq!(usage.total_tokens, 200);
        assert_eq!(cli.input_tokens, Some(150));
        assert_eq!(cli.cached_input_tokens, Some(40));
        assert_eq!(cli.cache_write_tokens, Some(10));
        assert_eq!(cli.output_tokens, Some(50));
        assert_eq!(cli.reasoning_tokens, Some(30));

        // Partial update with only `thoughtTokens` still populates output/reasoning without panic.
        let (thought_only, thought_cli) = parse_acp_usage(&json!({ "thoughtTokens": 12 })).unwrap();
        assert_eq!(thought_only.total_tokens, 12);
        assert_eq!(thought_cli.output_tokens, Some(12));
        assert_eq!(thought_cli.reasoning_tokens, Some(12));
        assert_eq!(thought_cli.input_tokens, None);
    }

    #[tokio::test]
    async fn acp_multi_turn_cumulative_turn_usage_overwrites_without_double_counting() {
        use crate::cli::make_program::make_program;

        let dir = tempfile::tempdir().unwrap();
        let runtime_dir = dir.path().join("run");
        std::fs::create_dir_all(&runtime_dir).unwrap();
        let fake_agy = dir.path().join("fake-agy-multiturn.sh");
        let script = r#"#!/bin/sh
if [ "$1" != "acp" ]; then exit 2; fi
while IFS= read -r line; do
  case "$line" in
    *'"method":"initialize"'*)
      printf '%s\n' '{"jsonrpc":"2.0","id":1,"result":{"protocolVersion":1}}'
      ;;
    *'"method":"session/new"'*)
      printf '%s\n' '{"jsonrpc":"2.0","id":2,"result":{"sessionId":"sess-mt"}}'
      ;;
    *'"method":"session/set_model"'*)
      printf '%s\n' '{"jsonrpc":"2.0","id":3,"result":{}}'
      ;;
    *'"method":"session/prompt"'*)
      printf '%s\n' '{"jsonrpc":"2.0","method":"session/update","params":{"update":{"sessionUpdate":"usage_update","_meta":{"antigravity":{"turnUsage":{"inputTokens":100,"cachedReadTokens":40,"outputTokens":25,"thoughtTokens":10}}}}}}'
      printf '%s\n' '{"jsonrpc":"2.0","method":"session/update","params":{"update":{"sessionUpdate":"agent_message_chunk","content":{"text":"done"}}}}'
      printf '%s\n' '{"jsonrpc":"2.0","method":"session/update","params":{"update":{"sessionUpdate":"usage_update","_meta":{"antigravity":{"turnUsage":{"inputTokens":180,"cachedReadTokens":120,"outputTokens":60,"thoughtTokens":25}}}}}}'
      printf '%s\n' '{"jsonrpc":"2.0","id":4,"result":{"stopReason":"end_turn","usage":{"inputTokens":180,"cachedReadTokens":120,"outputTokens":60,"thoughtTokens":25}}}'
      ;;
  esac
done
"#;
        std::fs::write(&fake_agy, script).unwrap();
        make_program(&fake_agy);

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
            system_prompt_append: None,
            json_schema: None,
            timeout_secs: None,
            mcp_tools: vec!["read_file".into()],
        };
        let (tx, _rx) = crate::cli::frame_channel(32);
        let (_cancel_tx, cancel_rx) = watch::channel(false);
        let latest = Arc::new(Mutex::new(None));
        let outcome = run(&ctx, &req, tx, cancel_rx, latest).await.unwrap();

        assert_eq!(outcome.usage.input_tokens, 180);
        assert_eq!(outcome.usage.cache_read_tokens, 120);
        assert_eq!(outcome.usage.output_tokens, 60);
        assert_eq!(outcome.usage.thinking_tokens, 25);
        assert_eq!(outcome.usage.total_tokens, 360);
        assert_eq!(outcome.cli_usage.input_tokens, Some(300));
        assert_eq!(outcome.cli_usage.cached_input_tokens, Some(120));
        assert_eq!(outcome.cli_usage.output_tokens, Some(60));
        assert_eq!(outcome.cli_usage.reasoning_tokens, Some(25));
    }

    #[tokio::test]
    async fn a_finished_and_a_dropped_call_leave_no_session_behind() {
        use crate::cli::make_program::make_program;

        const ID: &str = "0a1088e4-711e-421f-9f26-ca8b2c2c0283";
        const OTHER: &str = "4cfc6d8b-6cca-460b-ab35-78fb8a0dbfd2";
        for (prompt, finishes) in [("answer", true), ("hang", false)] {
            let dir = tempfile::tempdir().unwrap();
            let runtime_dir = dir.path().join("run");
            let home = dir.path().join("home");
            let data = home.join(".gemini/antigravity-cli");
            std::fs::create_dir_all(&runtime_dir).unwrap();
            for folder in ["annotations", "brain", "conversations"] {
                std::fs::create_dir_all(data.join(folder)).unwrap();
            }
            let files = |id: &str| {
                [
                    data.join(format!("annotations/{id}.pbtxt")),
                    data.join(format!("brain/{id}/steps/output.txt")),
                    data.join(format!("conversations/{id}.db")),
                    data.join(format!("conversations/{id}.db-wal")),
                ]
            };
            std::fs::create_dir_all(data.join("mcp/worker")).unwrap();
            std::fs::write(data.join("mcp/worker/read_file.json"), "{}").unwrap();
            let login = data.join("login");
            std::fs::write(&login, "synthetic").unwrap();
            for file in files(OTHER) {
                std::fs::create_dir_all(file.parent().unwrap()).unwrap();
                std::fs::write(file, "another call").unwrap();
            }
            let fake_agy = dir.path().join("fake-agy.sh");
            let script = format!(
                r#"#!/bin/sh
D="$HOME/.gemini/antigravity-cli"
while IFS= read -r line; do
  case "$line" in
    *'"method":"initialize"'*) printf '%s\n' '{{"jsonrpc":"2.0","id":1,"result":{{}}}}' ;;
    *'"method":"session/new"'*) printf '%s\n' '{{"jsonrpc":"2.0","id":2,"result":{{"sessionId":"{ID}"}}}}' ;;
    *'"method":"session/prompt"'*)
      mkdir -p "$D/brain/{ID}/steps"
      for f in annotations/{ID}.pbtxt brain/{ID}/steps/output.txt conversations/{ID}.db conversations/{ID}.db-wal; do echo code > "$D/$f"; done
      case "$line" in *hang*) sleep 30 ;; esac
      printf '%s\n' '{{"jsonrpc":"2.0","id":3,"result":{{"stopReason":"end_turn"}}}}' ;;
  esac
done
"#
            );
            std::fs::write(&fake_agy, script).unwrap();
            make_program(&fake_agy);
            let ctx = DriverContext {
                binary: fake_agy,
                runtime_dir,
                home_dir: Some(home),
                api_key: None,
                env: BTreeMap::new(),
                egress_proxy: None,
                mcp_endpoint: None,
                default_model: None,
                claude_json_schema: None,
            };
            let request = InvokeRequest {
                family: "agy".into(),
                model: None,
                mode: Mode::Stateless,
                prompt: prompt.into(),
                system_prompt_append: None,
                json_schema: None,
                timeout_secs: None,
                mcp_tools: vec![],
            };
            let (tx, _rx) = crate::cli::frame_channel(32);
            let (_cancel_tx, cancel_rx) = watch::channel(false);
            let call = run(&ctx, &request, tx, cancel_rx, Arc::new(Mutex::new(None)));
            let written = async {
                while !files(ID)[3].exists() {
                    tokio::time::sleep(std::time::Duration::from_millis(5)).await;
                }
                if !finishes {
                    return;
                }
                std::future::pending::<()>().await;
            };
            let finished = tokio::select! {
                outcome = call => outcome.unwrap().status == "success",
                () = written => false,
            };
            assert_eq!(finished, finishes);
            tokio::time::sleep(std::time::Duration::from_millis(1500)).await;
            for file in files(ID) {
                assert!(!file.exists(), "{prompt}: {}", file.display());
            }
            assert!(!data.join("brain").join(ID).exists());
            for file in files(OTHER) {
                assert!(file.exists(), "{prompt}: {}", file.display());
            }
            assert!(login.exists());
            assert!(data.join("mcp/worker").is_file());
        }
    }

    #[tokio::test]
    async fn only_a_uuid_names_a_session_to_delete() {
        let home = tempfile::tempdir().unwrap();
        let data = home.path().join(".gemini/antigravity-cli");
        std::fs::create_dir_all(data.join("brain/keep")).unwrap();
        for id in ["", ".", "..", "../brain", "keep", "/"] {
            assert!(forget_session(home.path(), id).await.is_err(), "{id}");
        }
        assert!(data.join("brain/keep").exists());
    }
}
