//! `claude --print --output-format stream-json --verbose` driver.

use super::{
    DriverContext, DriverOutcome, LatestUsage, MAX_ARGV_ELEMENT_BYTES, MAX_CLI_LINE_BYTES,
    accumulate_cli_usage, accumulate_usage, apply_isolated_env, drain_stderr_traced,
    prepare_empty_cwd, push_bounded_text, read_bounded_line, record_latest_usage,
    try_extract_structured_output, wait_cancelled, write_private_file,
};
use crate::records::CliUsage;
use serde_json::{Value, json};
use std::{path::Path, process::Stdio, time::Instant};
use symbiotic_harness::protocol::{InvokeRequest, Mode, ServerFrame, UsageReport};
use tokio::{
    io::{AsyncWriteExt, BufReader},
    process::Command,
    sync::watch,
};

pub(crate) fn build_command(
    ctx: &DriverContext,
    req: &InvokeRequest,
    empty_cwd: &Path,
    mcp_config_path: &Path,
    system_append_path: Option<&Path>,
) -> Result<Command, String> {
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
    if let Some(sys_path) = system_append_path {
        cmd.arg("--append-system-prompt-file").arg(sys_path);
    }
    if let Some(schema) = &req.json_schema {
        let encoded = match ctx.claude_json_schema.as_deref() {
            Some(pre) if pre.len() <= MAX_ARGV_ELEMENT_BYTES => pre.to_owned(),
            _ => super::encode_bounded_json_string(schema, MAX_ARGV_ELEMENT_BYTES).ok_or_else(
                || {
                    format!(
                        "claude-print json_schema exceeds {} byte argv limit",
                        MAX_ARGV_ELEMENT_BYTES,
                    )
                },
            )?,
        };
        cmd.arg("--json-schema").arg(encoded);
    }

    cmd.current_dir(empty_cwd)
        .stdin(Stdio::piped())
        .stdout(Stdio::piped())
        .stderr(Stdio::piped())
        .kill_on_drop(true);
    apply_isolated_env(&mut cmd, ctx, &[]);
    if let Some(api_key) = &ctx.api_key {
        cmd.env("ANTHROPIC_API_KEY", api_key.as_str());
    }
    Ok(cmd)
}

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
        cli_usage: Box<CliUsage>,
    },
}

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
            let usage_val = v.get("usage").cloned().unwrap_or(Value::Null);
            let input_opt = usage_val.get("input_tokens").and_then(Value::as_u64);
            let output_opt = usage_val.get("output_tokens").and_then(Value::as_u64);
            let cache_read_opt = usage_val
                .get("cache_read_input_tokens")
                .and_then(Value::as_u64);
            let cache_create_opt = usage_val
                .get("cache_creation_input_tokens")
                .and_then(Value::as_u64);

            let input = input_opt.unwrap_or(0);
            let output = output_opt.unwrap_or(0);
            let cache_read = cache_read_opt.unwrap_or(0);
            let cache_create = cache_create_opt.unwrap_or(0);
            let reported_cost_usd = v.get("total_cost_usd").and_then(Value::as_f64);
            let cost_basis = if reported_cost_usd.is_some() {
                "cli_reported_usd"
            } else {
                "token_only_oauth"
            };
            let duration_ms = v.get("duration_ms").and_then(Value::as_u64).unwrap_or(0);
            let num_turns = v.get("num_turns").and_then(Value::as_u64).unwrap_or(1) as u32;

            // Core accounting follows Anthropic semantics where `normalized.input_tokens` includes
            // both uncached input tokens and cache read/creation tokens.
            let total_input_sum = input
                .checked_add(cache_read)
                .and_then(|s| s.checked_add(cache_create))?;
            let total_tokens = total_input_sum.checked_add(output)?;
            let total_input_opt = match (input_opt, cache_read_opt, cache_create_opt) {
                (None, None, None) => None,
                _ => Some(total_input_sum),
            };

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
                    total_tokens,
                    reported_cost_usd,
                    cost_basis: cost_basis.into(),
                    duration_ms,
                    num_turns,
                },
                cli_usage: Box::new(CliUsage {
                    raw_provider: usage_val,
                    input_tokens: total_input_opt,
                    cached_input_tokens: cache_read_opt,
                    cache_write_tokens: cache_create_opt,
                    output_tokens: output_opt,
                    reasoning_tokens: None,
                }),
            })
        }
        _ => None,
    }
}

pub(crate) async fn run(
    ctx: &DriverContext,
    req: &InvokeRequest,
    tx: crate::cli::FrameSender,
    mut cancel: watch::Receiver<bool>,
    latest_usage: LatestUsage,
) -> Result<DriverOutcome, String> {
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
            return Err("mcp_bridge mode requires an active McpEndpoint".into());
        }
        (Mode::Stateless, _) => json!({ "mcpServers": {} }),
        (Mode::Native, _) => return Err("claude-print does not support native mode".into()),
    };
    let mcp_config_path = ctx.runtime_dir.join("claude-mcp.json");
    let mcp_bytes = serde_json::to_vec(&mcp_config).map_err(|e| e.to_string())?;
    write_private_file(&mcp_config_path, &mcp_bytes)?;

    let sys_path = if let Some(sys) = &req.system_prompt_append
        && !sys.is_empty()
    {
        let p = ctx.runtime_dir.join("claude-system-append.txt");
        write_private_file(&p, sys.as_bytes())?;
        Some(p)
    } else {
        None
    };

    let binary = if ctx.binary.as_os_str().is_empty() {
        std::path::PathBuf::from("claude")
    } else {
        ctx.binary.clone()
    };
    let mut cmd = build_command(ctx, req, &empty_cwd, &mcp_config_path, sys_path.as_deref())?;
    let mut child = cmd
        .spawn()
        .map_err(|e| format!("spawn {}: {e}", binary.display()))?;
    if let Some(mut stdin) = child.stdin.take() {
        stdin
            .write_all(req.prompt.as_bytes())
            .await
            .map_err(|e| format!("write claude stdin: {e}"))?;
        let _ = stdin.shutdown().await;
    }
    let stdout = child
        .stdout
        .take()
        .ok_or_else(|| "missing child stdout".to_string())?;
    let stderr_task = drain_stderr_traced(
        child.stderr.take(),
        &tx,
        ctx.api_key.as_deref().map(String::as_str),
    );
    let mut reader = BufReader::new(stdout);

    let mut full_response = String::new();
    let mut response_truncated = false;
    let mut final_status = "success".to_string();
    let mut structured_output = None;
    let mut usage = UsageReport::default();
    let mut cli_usage = CliUsage::default();

    loop {
        if *cancel.borrow() {
            let _ = child.kill().await;
            return Err("cancelled".into());
        }
        let next = tokio::select! {
            _ = wait_cancelled(&mut cancel) => {
                let _ = child.kill().await;
                return Err("cancelled".into());
            }
            res = read_bounded_line(&mut reader, MAX_CLI_LINE_BYTES) => res?,
        };
        let Some(line) = next else {
            break;
        };
        tx.observe_raw_stdout_line(&line, ctx.api_key.as_deref().map(String::as_str));
        match parse_stream_line(&line) {
            Some(ClaudeEvent::TextDelta(text)) => {
                push_bounded_text(&mut full_response, &text, &mut response_truncated);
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
                cli_usage: res_cli,
            }) => {
                final_status = status;
                if !response.is_empty() {
                    full_response = response;
                    response_truncated = false;
                }
                if so.is_some() {
                    structured_output = so;
                }
                accumulate_usage(&mut usage, &res_usage);
                accumulate_cli_usage(&mut cli_usage, &res_cli);
                record_latest_usage(&latest_usage, &cli_usage);
            }
            None => {}
        }
    }

    let status = child.wait().await.map_err(|e| e.to_string())?;
    let _ = stderr_task.await;
    if !status.success() && final_status == "success" {
        return Err(format!("claude -p exited with {status}"));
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
        cli_usage,
        native_exit: None,
    })
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::cli::make_program::make_program;
    use crate::records::Usage;
    use std::{collections::BTreeMap, sync::Arc};

    #[tokio::test]
    async fn claude_driver_enforces_flags_on_launched_child_and_passes_prompt_via_stdin() {
        let dir = tempfile::tempdir().unwrap();
        let runtime_dir = dir.path().join("run");
        std::fs::create_dir_all(&runtime_dir).unwrap();
        let args_log = dir.path().join("args.log");
        let stdin_log = dir.path().join("stdin.log");
        let fake_claude = dir.path().join("fake-claude.sh");
        let script = format!(
            r#"#!/bin/sh
printf '%s\n' "$@" > "{args}"
cat > "{stdin}"
printf '%s\n' '{{"type":"assistant","message":{{"content":[{{"type":"text","text":"intermediate"}}]}} }}'
printf '%s\n' '{{"type":"result","subtype":"success","is_error":false,"duration_ms":50,"num_turns":1,"result":"final_answer","usage":{{"input_tokens":10,"output_tokens":5}}}}'
"#,
            args = args_log.display(),
            stdin = stdin_log.display()
        );
        std::fs::write(&fake_claude, script).unwrap();
        make_program(&fake_claude);

        let ctx = DriverContext {
            binary: fake_claude,
            runtime_dir,
            home_dir: None,
            api_key: None,
            env: BTreeMap::new(),
            egress_proxy: None,
            mcp_endpoint: Some(crate::cli::mcp_relay::McpEndpoint {
                url: "http://127.0.0.1:4321/mcp".into(),
                bearer_token: "t".into(),
            }),
            default_model: None,
            claude_json_schema: None,
        };
        let req = InvokeRequest {
            family: "claude".into(),
            model: Some("sonnet".into()),
            mode: Mode::McpBridge,
            prompt: "--dangerously-skip-permissions\nmultiline".into(),
            system_prompt_append: Some("Stay strictly within worker tools.".into()),
            json_schema: None,
            timeout_secs: None,
            mcp_tools: vec![],
        };
        let (tx, _rx) = crate::cli::frame_channel(16);
        let (_cancel_tx, cancel_rx) = watch::channel(false);
        let latest = Arc::new(std::sync::Mutex::new(None));
        let outcome = run(&ctx, &req, tx, cancel_rx, latest).await.unwrap();

        assert_eq!(outcome.response, "final_answer");
        let recorded_args = std::fs::read_to_string(&args_log).unwrap();
        let arg_lines: Vec<&str> = recorded_args.lines().collect();
        assert!(arg_lines.windows(2).any(|w| w == ["--tools", ""]));
        assert!(arg_lines.contains(&"--strict-mcp-config"));
        assert!(arg_lines.contains(&"--no-session-persistence"));
        assert!(arg_lines.contains(&"--append-system-prompt-file"));
        assert!(!recorded_args.contains("--dangerously-skip-permissions"));
        let recorded_stdin = std::fs::read_to_string(&stdin_log).unwrap();
        assert_eq!(recorded_stdin, "--dangerously-skip-permissions\nmultiline");
    }

    #[test]
    fn parses_claude_stream_json_result_with_cost_and_tokens() {
        let line = r#"{"type":"result","subtype":"success","is_error":false,"duration_ms":910,"num_turns":2,"result":"done","total_cost_usd":0.0145,"usage":{"input_tokens":100,"cache_creation_input_tokens":20,"cache_read_input_tokens":50,"output_tokens":30}}"#;
        match parse_stream_line(line).unwrap() {
            ClaudeEvent::Result {
                status,
                response,
                usage,
                cli_usage,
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

                let normalized = Usage::from_cli(&cli_usage)
                    .expect("claude result usage must map to Some(Usage)");
                assert_eq!(normalized.normalized.get("input_tokens"), Some(&170));
                assert_eq!(normalized.normalized.get("cached_input_tokens"), Some(&50));
                assert_eq!(normalized.normalized.get("cache_write_tokens"), Some(&20));
                assert_eq!(normalized.normalized.get("output_tokens"), Some(&30));
                assert_eq!(normalized.normalized.get("reasoning_tokens"), None);
                assert_eq!(
                    normalized.provider["cache_creation_input_tokens"],
                    json!(20)
                );
            }
            other => panic!("unexpected {other:?}"),
        }
    }
}
