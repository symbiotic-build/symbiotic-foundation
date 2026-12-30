//! `codex exec --disable shell_tool --disable unified_exec --json --sandbox read-only --ephemeral` driver.

use super::{
    DriverContext, DriverOutcome, LatestUsage, MAX_CLI_LINE_BYTES, accumulate_cli_usage,
    accumulate_usage, apply_isolated_env, drain_stderr_traced, prepare_empty_cwd,
    push_bounded_text, read_bounded_line, record_latest_usage, try_extract_structured_output,
    wait_cancelled, write_private_file,
};
use crate::records::CliUsage;
use serde_json::Value;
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
    schema_path: Option<&Path>,
) -> Command {
    let binary = if ctx.binary.as_os_str().is_empty() {
        Path::new("codex")
    } else {
        ctx.binary.as_path()
    };
    let mut cmd = Command::new(binary);
    cmd.arg("exec")
        .arg("--disable")
        .arg("shell_tool")
        .arg("--disable")
        .arg("unified_exec")
        .arg("--disable")
        .arg("apps")
        .arg("--json")
        .arg("--ephemeral")
        .arg("--skip-git-repo-check")
        .arg("-s")
        .arg("read-only")
        .arg("-C")
        .arg(empty_cwd);

    if let Some(model) = req.model.as_deref().or(ctx.default_model.as_deref()) {
        cmd.arg("-m").arg(model);
    }
    if let Some(schema) = schema_path {
        cmd.arg("--output-schema").arg(schema);
    }
    if req.mode == Mode::McpBridge
        && let Some(ep) = &ctx.mcp_endpoint
    {
        cmd.arg("-c")
            .arg(format!("mcp_servers.worker.url={:?}", ep.url))
            .arg("-c")
            .arg("mcp_servers.worker.bearer_token_env_var=\"SYMBIOTIC_MCP_TOKEN\"")
            .arg("-c")
            .arg("mcp_servers.worker.default_tools_approval_mode=\"approve\"");
    }

    cmd.arg("--")
        .arg("-")
        .current_dir(empty_cwd)
        .stdin(Stdio::piped())
        .stdout(Stdio::piped())
        .stderr(Stdio::piped())
        .kill_on_drop(true);
    apply_isolated_env(&mut cmd, ctx, &[]);
    if req.mode == Mode::McpBridge
        && let Some(ep) = &ctx.mcp_endpoint
    {
        cmd.env("SYMBIOTIC_MCP_TOKEN", &ep.bearer_token);
    }
    if let Some(api_key) = &ctx.api_key {
        cmd.env("OPENAI_API_KEY", api_key.as_str());
    }
    cmd
}

#[derive(Debug)]
pub enum CodexEvent {
    MessageText(String),
    ToolEvent { name: String, status: String },
    Usage(UsageReport, CliUsage),
}

pub fn parse_stream_line(line: &str) -> Option<CodexEvent> {
    let v: Value = serde_json::from_str(line.trim()).ok()?;
    let kind = v.get("type").and_then(Value::as_str)?;
    match kind {
        "item.completed" => {
            let item = v.get("item")?;
            match item.get("type").and_then(Value::as_str) {
                Some("agent_message") => {
                    let text = item.get("text").and_then(Value::as_str)?;
                    Some(CodexEvent::MessageText(text.to_string()))
                }
                Some("mcp_tool_call") | Some("command_execution") => {
                    let name = item
                        .get("tool")
                        .or_else(|| item.get("command"))
                        .and_then(Value::as_str)
                        .unwrap_or("tool")
                        .to_string();
                    let status = item
                        .get("status")
                        .and_then(Value::as_str)
                        .unwrap_or("completed")
                        .to_string();
                    Some(CodexEvent::ToolEvent { name, status })
                }
                _ => None,
            }
        }
        "turn.completed" => {
            let u = v.get("usage")?;
            let input_opt = u.get("input_tokens").and_then(Value::as_u64);
            let cached_opt = u.get("cached_input_tokens").and_then(Value::as_u64);
            let output_opt = u.get("output_tokens").and_then(Value::as_u64);
            let thinking_opt = u.get("reasoning_output_tokens").and_then(Value::as_u64);

            let input = input_opt.unwrap_or(0);
            let cached = cached_opt.unwrap_or(0);
            let output = output_opt.unwrap_or(0);
            let thinking = thinking_opt.unwrap_or(0);
            Some(CodexEvent::Usage(
                UsageReport {
                    input_tokens: input,
                    output_tokens: output,
                    cache_read_tokens: cached,
                    cache_creation_tokens: 0,
                    thinking_tokens: thinking,
                    total_tokens: u
                        .get("total_tokens")
                        .and_then(Value::as_u64)
                        .unwrap_or(input + output),
                    reported_cost_usd: None,
                    cost_basis: "token_only_oauth".into(),
                    duration_ms: 0,
                    num_turns: 1,
                },
                CliUsage {
                    raw_provider: u.clone(),
                    input_tokens: input_opt,
                    cached_input_tokens: cached_opt,
                    cache_write_tokens: None,
                    output_tokens: output_opt,
                    reasoning_tokens: thinking_opt,
                },
            ))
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
    if req.mode == Mode::Native {
        return Err("codex-exec does not support native mode".into());
    }
    let started = Instant::now();
    let empty_cwd = prepare_empty_cwd(&ctx.runtime_dir)?;
    let schema_path = if let Some(schema) = &req.json_schema {
        let p = ctx.runtime_dir.join("codex-output-schema.json");
        let bytes = serde_json::to_vec(schema).map_err(|e| e.to_string())?;
        write_private_file(&p, &bytes)?;
        Some(p)
    } else {
        None
    };

    let binary = if ctx.binary.as_os_str().is_empty() {
        std::path::PathBuf::from("codex")
    } else {
        ctx.binary.clone()
    };
    let mut cmd = build_command(ctx, req, &empty_cwd, schema_path.as_deref());
    let mut child = cmd
        .spawn()
        .map_err(|e| format!("spawn {}: {e}", binary.display()))?;
    let prompt_bytes = match &req.system_prompt_append {
        Some(sys) if !sys.is_empty() => format!("{sys}\n\n{}", req.prompt),
        _ => req.prompt.clone(),
    };
    if let Some(mut stdin) = child.stdin.take() {
        stdin
            .write_all(prompt_bytes.as_bytes())
            .await
            .map_err(|e| format!("write codex stdin: {e}"))?;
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
    let mut usage = UsageReport {
        cost_basis: "token_only_oauth".into(),
        num_turns: 1,
        ..Default::default()
    };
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
            Some(CodexEvent::MessageText(text)) => {
                if !full_response.is_empty() {
                    push_bounded_text(&mut full_response, "\n", &mut response_truncated);
                }
                push_bounded_text(&mut full_response, &text, &mut response_truncated);
                let _ = tx.send(ServerFrame::TextDelta { text }).await;
            }
            Some(CodexEvent::ToolEvent { name, status }) => {
                let _ = tx
                    .send(ServerFrame::ToolEvent {
                        name,
                        status,
                        summary: None,
                    })
                    .await;
            }
            Some(CodexEvent::Usage(u, cu)) => {
                accumulate_usage(&mut usage, &u);
                accumulate_cli_usage(&mut cli_usage, &cu);
                record_latest_usage(&latest_usage, &cli_usage);
                let _ = tx.send(ServerFrame::Usage(usage.clone())).await;
            }
            None => {}
        }
    }

    let status = child.wait().await.map_err(|e| e.to_string())?;
    let _ = stderr_task.await;
    if !status.success() {
        return Err(format!("codex exec exited with {status}"));
    }
    usage.duration_ms = started.elapsed().as_millis() as u64;
    let structured_output = try_extract_structured_output(req.json_schema.as_ref(), &full_response);

    Ok(DriverOutcome {
        status: "success".into(),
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
    use std::{collections::BTreeMap, sync::Arc};

    #[tokio::test]
    async fn codex_driver_disables_shell_reads_stdin_and_uses_read_only_sandbox() {
        let dir = tempfile::tempdir().unwrap();
        let runtime_dir = dir.path().join("run");
        std::fs::create_dir_all(&runtime_dir).unwrap();
        let args_log = dir.path().join("args.log");
        let stdin_log = dir.path().join("stdin.log");
        let fake_codex = dir.path().join("fake-codex.sh");
        let script = format!(
            r#"#!/bin/sh
printf '%s\n' "$@" > "{args}"
cat > "{stdin}"
printf '%s\n' '{{"type":"item.completed","item":{{"id":"i1","type":"agent_message","text":"clean diff"}}}}'
printf '%s\n' '{{"type":"turn.completed","usage":{{"input_tokens":40,"output_tokens":5}}}}'
"#,
            args = args_log.display(),
            stdin = stdin_log.display()
        );
        std::fs::write(&fake_codex, script).unwrap();
        make_program(&fake_codex);

        let ctx = DriverContext {
            binary: fake_codex,
            runtime_dir,
            home_dir: None,
            api_key: None,
            env: BTreeMap::new(),
            egress_proxy: None,
            mcp_endpoint: None,
            default_model: None,
            claude_json_schema: None,
        };
        let req = InvokeRequest {
            family: "codex".into(),
            model: None,
            mode: Mode::Stateless,
            prompt: "-flag-like".into(),
            system_prompt_append: None,
            json_schema: None,
            timeout_secs: None,
            mcp_tools: vec![],
        };
        let (tx, _rx) = crate::cli::frame_channel(16);
        let (_cancel_tx, cancel_rx) = watch::channel(false);
        let latest = Arc::new(std::sync::Mutex::new(None));
        let outcome = run(&ctx, &req, tx, cancel_rx, latest).await.unwrap();

        assert_eq!(outcome.response, "clean diff");
        let recorded_args = std::fs::read_to_string(&args_log).unwrap();
        let arg_lines: Vec<&str> = recorded_args.lines().collect();
        assert!(
            arg_lines
                .windows(2)
                .any(|w| w == ["--disable", "shell_tool"])
        );
        assert!(
            arg_lines
                .windows(2)
                .any(|w| w == ["--disable", "unified_exec"])
        );
        assert!(arg_lines.windows(2).any(|w| w == ["--disable", "apps"]));
        assert!(!recorded_args.contains("mcp_servers.worker.default_tools_approval_mode"));
        assert!(arg_lines.windows(2).any(|w| w == ["-s", "read-only"]));
        assert!(arg_lines.windows(2).any(|w| w == ["--", "-"]));
        assert!(!recorded_args.contains("-flag-like"));
        let recorded_stdin = std::fs::read_to_string(&stdin_log).unwrap();
        assert_eq!(recorded_stdin, "-flag-like");
    }

    #[test]
    fn parses_codex_exec_jsonl_events() {
        let msg = r#"{"type":"item.completed","item":{"id":"i1","type":"agent_message","text":"clean diff"}}"#;
        match parse_stream_line(msg).unwrap() {
            CodexEvent::MessageText(t) => assert_eq!(t, "clean diff"),
            other => panic!("unexpected {other:?}"),
        }
        let turn = r#"{"type":"turn.completed","usage":{"input_tokens":400,"cached_input_tokens":300,"output_tokens":50,"reasoning_output_tokens":12}}"#;
        match parse_stream_line(turn).unwrap() {
            CodexEvent::Usage(u, cu) => {
                assert_eq!(u.input_tokens, 400);
                assert_eq!(u.cache_read_tokens, 300);
                assert_eq!(u.output_tokens, 50);
                assert_eq!(u.thinking_tokens, 12);
                assert_eq!(cu.input_tokens, Some(400));
                assert_eq!(cu.cached_input_tokens, Some(300));
                assert_eq!(cu.cache_write_tokens, None);
            }
            other => panic!("unexpected {other:?}"),
        }
    }

    #[test]
    fn mcp_bridge_passes_worker_approval_mode_and_disables_apps() {
        let dir = tempfile::tempdir().unwrap();
        let ctx = DriverContext {
            binary: std::path::PathBuf::from("codex"),
            runtime_dir: dir.path().to_path_buf(),
            home_dir: None,
            api_key: None,
            env: BTreeMap::new(),
            egress_proxy: None,
            mcp_endpoint: Some(crate::cli::McpEndpoint {
                url: "http://127.0.0.1:4321/mcp".into(),
                bearer_token: "secret-token".into(),
            }),
            default_model: None,
            claude_json_schema: None,
        };
        let bridge_req = InvokeRequest {
            family: "codex".into(),
            model: None,
            mode: Mode::McpBridge,
            prompt: "hi".into(),
            system_prompt_append: None,
            json_schema: None,
            timeout_secs: None,
            mcp_tools: vec![],
        };
        let bridge_cmd = build_command(&ctx, &bridge_req, dir.path(), None);
        let bridge_args: Vec<String> = bridge_cmd
            .as_std()
            .get_args()
            .map(|a| a.to_string_lossy().into_owned())
            .collect();
        assert!(bridge_args.windows(2).any(|w| w == ["--disable", "apps"]));
        assert!(bridge_args.windows(2).any(|w| w
            == [
                "-c",
                "mcp_servers.worker.default_tools_approval_mode=\"approve\""
            ]));

        let stateless_req = InvokeRequest {
            mode: Mode::Stateless,
            ..bridge_req
        };
        let stateless_cmd = build_command(&ctx, &stateless_req, dir.path(), None);
        let stateless_args: Vec<String> = stateless_cmd
            .as_std()
            .get_args()
            .map(|a| a.to_string_lossy().into_owned())
            .collect();
        assert!(
            stateless_args
                .windows(2)
                .any(|w| w == ["--disable", "apps"])
        );
        assert!(
            !stateless_args
                .iter()
                .any(|a| a.contains("mcp_servers.worker"))
        );
    }
}
