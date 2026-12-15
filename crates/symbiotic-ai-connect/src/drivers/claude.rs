//! `claude --print --output-format stream-json --verbose` driver.
//!
//! Disables all host built-in tools (`--tools ""`), isolates MCP config via
//! `--strict-mcp-config`, disables session persistence, separates positional prompt
//! with `--` so prompts starting with `-` cannot inject CLI flags, and drains stderr.

use super::{
    DriverContext, DriverOutcome, accumulate_usage, apply_isolated_env, drain_stderr,
    prepare_empty_cwd, spawn_error, try_extract_structured_output, write_private_file,
};
use crate::{
    AiError, Result,
    protocol::{InvokeRequest, Mode, ServerFrame, UsageReport},
};
use serde_json::{Value, json};
use std::{path::Path, process::Stdio, time::Instant};
use tokio::{
    io::{AsyncBufReadExt, BufReader},
    process::Command,
    sync::{mpsc, watch},
};

/// Build a `claude` CLI command with zero host tools, strict MCP config, and `--` separator.
pub(crate) fn build_command(
    ctx: &DriverContext,
    req: &InvokeRequest,
    empty_cwd: &Path,
    mcp_config_path: &Path,
) -> Command {
    let binary = if ctx.binary.as_os_str().is_empty() {
        Path::new("claude")
    } else {
        ctx.binary.as_path()
    };
    let mut cmd = Command::new(binary);
    cmd.arg("--print")
        .arg("--output-format")
        .arg("stream-json")
        .arg("--verbose")
        .arg("--tools")
        .arg("")
        .arg("--strict-mcp-config")
        .arg("--mcp-config")
        .arg(mcp_config_path)
        .arg("--no-session-persistence")
        .arg("--disable-slash-commands");

    if req.mode == Mode::McpBridge {
        cmd.arg("--permission-mode").arg("bypassPermissions");
    } else {
        cmd.arg("--permission-mode").arg("dontAsk");
    }

    if let Some(model) = req.model.as_deref().or(ctx.default_model.as_deref()) {
        cmd.arg("--model").arg(model);
    }
    if let Some(sys) = &req.system_prompt_append
        && !sys.is_empty()
    {
        cmd.arg("--append-system-prompt").arg(sys);
    }
    if let Some(schema) = &req.json_schema {
        cmd.arg("--json-schema").arg(schema.to_string());
    }
    cmd.arg("--").arg(&req.prompt);

    cmd.current_dir(empty_cwd)
        .stdin(Stdio::null())
        .stdout(Stdio::piped())
        .stderr(Stdio::piped())
        .kill_on_drop(true);
    apply_isolated_env(&mut cmd, ctx, &[]);
    if let Some(api_key) = &ctx.api_key {
        cmd.env("ANTHROPIC_API_KEY", api_key.as_str());
    }
    cmd
}

/// Parsed event from `claude -p --output-format stream-json --verbose`.
#[derive(Debug)]
pub enum ClaudeEvent {
    TextDelta(String),
    ToolEvent {
        name: String,
        status: String,
    },
    Result {
        status: String,
        response: String,
        structured_output: Option<Value>,
        usage: UsageReport,
    },
}

/// Parse a single NDJSON line from Claude stream-json output.
pub fn parse_stream_line(line: &str) -> Option<ClaudeEvent> {
    let v: Value = serde_json::from_str(line.trim()).ok()?;
    let kind = v.get("type").and_then(Value::as_str)?;
    match kind {
        "assistant" => {
            let content = v.pointer("/message/content")?.as_array()?;
            let mut text = String::new();
            for block in content {
                match block.get("type").and_then(Value::as_str) {
                    Some("text") => {
                        if let Some(t) = block.get("text").and_then(Value::as_str) {
                            text.push_str(t);
                        }
                    }
                    Some("tool_use") => {
                        let name = block
                            .get("name")
                            .and_then(Value::as_str)
                            .unwrap_or("mcp_tool")
                            .to_string();
                        return Some(ClaudeEvent::ToolEvent {
                            name,
                            status: "started".into(),
                        });
                    }
                    _ => {}
                }
            }
            if text.is_empty() {
                None
            } else {
                Some(ClaudeEvent::TextDelta(text))
            }
        }
        "result" => {
            let is_error = v.get("is_error").and_then(Value::as_bool).unwrap_or(false);
            let status = if is_error {
                "error".to_string()
            } else {
                v.get("subtype")
                    .and_then(Value::as_str)
                    .unwrap_or("success")
                    .to_string()
            };
            let response = v
                .get("result")
                .and_then(Value::as_str)
                .unwrap_or("")
                .to_string();
            let structured_output = v.get("structured_output").cloned().filter(|x| !x.is_null());
            let usage_val = v.get("usage").unwrap_or(&Value::Null);
            let input = usage_val
                .get("input_tokens")
                .and_then(Value::as_u64)
                .unwrap_or(0);
            let output = usage_val
                .get("output_tokens")
                .and_then(Value::as_u64)
                .unwrap_or(0);
            let cache_read = usage_val
                .get("cache_read_input_tokens")
                .and_then(Value::as_u64)
                .unwrap_or(0);
            let cache_create = usage_val
                .get("cache_creation_input_tokens")
                .and_then(Value::as_u64)
                .unwrap_or(0);
            let reported_cost_usd = v.get("total_cost_usd").and_then(Value::as_f64);
            let cost_basis = if reported_cost_usd.is_some() {
                "cli_reported_usd"
            } else {
                "token_only_oauth"
            };
            let duration_ms = v.get("duration_ms").and_then(Value::as_u64).unwrap_or(0);
            let num_turns = v.get("num_turns").and_then(Value::as_u64).unwrap_or(1) as u32;
            Some(ClaudeEvent::Result {
                status,
                response,
                structured_output,
                usage: UsageReport {
                    input_tokens: input,
                    output_tokens: output,
                    cache_read_tokens: cache_read,
                    cache_creation_tokens: cache_create,
                    thinking_tokens: 0,
                    total_tokens: input + output + cache_read + cache_create,
                    reported_cost_usd,
                    cost_basis: cost_basis.into(),
                    duration_ms,
                    num_turns,
                },
            })
        }
        _ => None,
    }
}

pub async fn run(
    ctx: &DriverContext,
    req: &InvokeRequest,
    tx: mpsc::Sender<ServerFrame>,
    mut cancel: watch::Receiver<bool>,
) -> Result<DriverOutcome> {
    let started = Instant::now();
    let empty_cwd = prepare_empty_cwd(&ctx.runtime_dir)?;
    let mcp_config = match (req.mode, &ctx.mcp_endpoint) {
        (Mode::McpBridge, Some(ep)) => json!({
            "mcpServers": {
                "worker": {
                    "type": "http",
                    "url": ep.url,
                    "headers": {
                        "Authorization": format!("Bearer {}", ep.bearer_token),
                    }
                }
            }
        }),
        (Mode::McpBridge, None) => {
            return Err(AiError::Driver(
                "mcp_bridge mode requires an active McpEndpoint".into(),
            ));
        }
        (Mode::Stateless, _) => json!({ "mcpServers": {} }),
    };
    let mcp_config_path = ctx.runtime_dir.join("claude-mcp.json");
    write_private_file(
        &mcp_config_path,
        serde_json::to_vec(&mcp_config)?.as_slice(),
    )?;

    let binary = if ctx.binary.as_os_str().is_empty() {
        std::path::PathBuf::from("claude")
    } else {
        ctx.binary.clone()
    };
    let mut cmd = build_command(ctx, req, &empty_cwd, &mcp_config_path);
    let mut child = cmd.spawn().map_err(|e| spawn_error(&binary, e))?;
    let stdout = child
        .stdout
        .take()
        .ok_or_else(|| AiError::Driver("missing child stdout".into()))?;
    let stderr_task = drain_stderr(child.stderr.take());
    let mut lines = BufReader::new(stdout).lines();

    let mut full_response = String::new();
    let mut final_status = "success".to_string();
    let mut structured_output = None;
    let mut usage = UsageReport::default();

    loop {
        if *cancel.borrow() {
            let _ = child.kill().await;
            return Err(AiError::Driver("cancelled".into()));
        }
        let next = tokio::select! {
            _ = super::wait_cancelled(&mut cancel) => {
                let _ = child.kill().await;
                return Err(AiError::Driver("cancelled".into()));
            }
            res = lines.next_line() => res?,
        };
        let Some(line) = next else {
            break;
        };
        match parse_stream_line(&line) {
            Some(ClaudeEvent::TextDelta(text)) => {
                full_response.push_str(&text);
                let _ = tx.send(ServerFrame::TextDelta { text }).await;
            }
            Some(ClaudeEvent::ToolEvent { name, status }) => {
                let _ = tx
                    .send(ServerFrame::ToolEvent {
                        name,
                        status,
                        summary: None,
                    })
                    .await;
            }
            Some(ClaudeEvent::Result {
                status,
                response,
                structured_output: so,
                usage: res_usage,
            }) => {
                final_status = status;
                if full_response.is_empty() {
                    full_response = response;
                }
                if so.is_some() {
                    structured_output = so;
                }
                accumulate_usage(&mut usage, &res_usage);
            }
            None => {}
        }
    }

    let status = child.wait().await?;
    let _ = stderr_task.await;
    if !status.success() && final_status == "success" {
        return Err(AiError::Driver(format!("claude -p exited with {status}")));
    }
    if usage.duration_ms == 0 {
        usage.duration_ms = started.elapsed().as_millis() as u64;
    }
    if structured_output.is_none() {
        structured_output = try_extract_structured_output(req.json_schema.as_ref(), &full_response);
    }

    Ok(DriverOutcome {
        status: final_status,
        response: full_response,
        structured_output,
        usage,
    })
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::collections::BTreeMap;

    #[test]
    fn claude_command_disables_builtin_tools_enforces_strict_mcp_and_separates_prompt() {
        let dir = tempfile::tempdir().unwrap();
        let ctx = DriverContext {
            run_id: "r1".into(),
            account_id: "c1".into(),
            binary: "claude".into(),
            runtime_dir: dir.path().to_path_buf(),
            home_dir: None,
            api_key: None,
            api_base: None,
            env: BTreeMap::new(),
            egress_proxy: None,
            mcp_endpoint: Some(crate::mcp_bridge::McpEndpoint {
                url: "http://127.0.0.1:4321/mcp".into(),
                bearer_token: "t".into(),
            }),
            default_model: None,
        };
        let req = InvokeRequest {
            family: "claude".into(),
            model: Some("sonnet".into()),
            mode: Mode::McpBridge,
            prompt: "--dangerously-skip-permissions".into(),
            system_prompt_append: None,
            json_schema: None,
            timeout_secs: None,
            mcp_tools: vec![],
        };
        let cmd = build_command(&ctx, &req, dir.path(), &dir.path().join("mcp.json"));
        let args: Vec<String> = cmd
            .as_std()
            .get_args()
            .map(|s| s.to_string_lossy().into_owned())
            .collect();
        assert!(args.windows(2).any(|w| w == ["--tools", ""]));
        assert!(args.contains(&"--strict-mcp-config".to_string()));
        assert!(args.contains(&"--no-session-persistence".to_string()));
        assert!(
            args.windows(2)
                .any(|w| w == ["--", "--dangerously-skip-permissions"])
        );
    }

    #[test]
    fn parses_claude_stream_json_result_with_cost_and_tokens() {
        let line = r#"{"type":"result","subtype":"success","is_error":false,"duration_ms":910,"num_turns":2,"result":"done","total_cost_usd":0.0145,"usage":{"input_tokens":100,"cache_creation_input_tokens":20,"cache_read_input_tokens":50,"output_tokens":30}}"#;
        match parse_stream_line(line).unwrap() {
            ClaudeEvent::Result {
                status,
                response,
                usage,
                ..
            } => {
                assert_eq!(status, "success");
                assert_eq!(response, "done");
                assert_eq!(usage.input_tokens, 100);
                assert_eq!(usage.cache_creation_tokens, 20);
                assert_eq!(usage.cache_read_tokens, 50);
                assert_eq!(usage.output_tokens, 30);
                assert_eq!(usage.reported_cost_usd, Some(0.0145));
                assert_eq!(usage.cost_basis, "cli_reported_usd");
                assert_eq!(usage.num_turns, 2);
            }
            other => panic!("unexpected {other:?}"),
        }
    }
}
