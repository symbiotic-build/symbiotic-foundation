//! `codex exec --disable shell_tool --disable unified_exec --json --sandbox read-only --ephemeral` driver.

use super::{
    DriverContext, DriverOutcome, accumulate_usage, apply_isolated_env, drain_stderr,
    prepare_empty_cwd, spawn_error, try_extract_structured_output, write_private_file,
};
use crate::{
    AiError, Result,
    protocol::{InvokeRequest, Mode, ServerFrame, UsageReport},
};
use serde_json::Value;
use std::{path::Path, process::Stdio, time::Instant};
use tokio::{
    io::{AsyncBufReadExt, BufReader},
    process::Command,
    sync::{mpsc, watch},
};

/// Build an isolated `codex exec --json` command with shell tools disabled and `--` separator.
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
            .arg("mcp_servers.worker.bearer_token_env_var=\"SYMBIOTIC_MCP_TOKEN\"");
        cmd.env("SYMBIOTIC_MCP_TOKEN", &ep.bearer_token);
    }

    let prompt = match &req.system_prompt_append {
        Some(sys) if !sys.is_empty() => format!("{sys}\n\n{}", req.prompt),
        _ => req.prompt.clone(),
    };
    cmd.arg("--")
        .arg(prompt)
        .current_dir(empty_cwd)
        .stdin(Stdio::null())
        .stdout(Stdio::piped())
        .stderr(Stdio::piped())
        .kill_on_drop(true);
    apply_isolated_env(&mut cmd, ctx, &[]);
    if let Some(api_key) = &ctx.api_key {
        cmd.env("OPENAI_API_KEY", api_key.as_str());
    }
    cmd
}

/// Parsed event from `codex exec --json`.
#[derive(Debug)]
pub enum CodexEvent {
    MessageText(String),
    ToolEvent { name: String, status: String },
    Usage(UsageReport),
}

/// Parse one JSONL line emitted by `codex exec --json`.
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
            let input = u.get("input_tokens").and_then(Value::as_u64).unwrap_or(0);
            let cached = u
                .get("cached_input_tokens")
                .and_then(Value::as_u64)
                .unwrap_or(0);
            let output = u.get("output_tokens").and_then(Value::as_u64).unwrap_or(0);
            let thinking = u
                .get("reasoning_output_tokens")
                .and_then(Value::as_u64)
                .unwrap_or(0);
            Some(CodexEvent::Usage(UsageReport {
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
            }))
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
    let schema_path = if let Some(schema) = &req.json_schema {
        let p = ctx.runtime_dir.join("codex-output-schema.json");
        write_private_file(&p, serde_json::to_vec(schema)?.as_slice())?;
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
    let mut child = cmd.spawn().map_err(|e| spawn_error(&binary, e))?;
    let stdout = child
        .stdout
        .take()
        .ok_or_else(|| AiError::Driver("missing child stdout".into()))?;
    let stderr_task = drain_stderr(child.stderr.take());
    let mut lines = BufReader::new(stdout).lines();

    let mut full_response = String::new();
    let mut usage = UsageReport {
        cost_basis: "token_only_oauth".into(),
        num_turns: 1,
        ..Default::default()
    };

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
            Some(CodexEvent::MessageText(text)) => {
                if !full_response.is_empty() {
                    full_response.push('\n');
                }
                full_response.push_str(&text);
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
            Some(CodexEvent::Usage(u)) => {
                accumulate_usage(&mut usage, &u);
                let _ = tx.send(ServerFrame::Usage(usage.clone())).await;
            }
            None => {}
        }
    }

    let status = child.wait().await?;
    let _ = stderr_task.await;
    if !status.success() {
        return Err(AiError::Driver(format!("codex exec exited with {status}")));
    }
    usage.duration_ms = started.elapsed().as_millis() as u64;
    let structured_output = try_extract_structured_output(req.json_schema.as_ref(), &full_response);

    Ok(DriverOutcome {
        status: "success".into(),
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
    fn codex_command_disables_shell_and_uses_read_only_sandbox() {
        let dir = tempfile::tempdir().unwrap();
        let ctx = DriverContext {
            run_id: "r1".into(),
            account_id: "cx1".into(),
            binary: "codex".into(),
            runtime_dir: dir.path().to_path_buf(),
            home_dir: None,
            api_key: None,
            api_base: None,
            env: BTreeMap::new(),
            egress_proxy: None,
            mcp_endpoint: None,
            default_model: None,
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
        let cmd = build_command(&ctx, &req, dir.path(), None);
        let args: Vec<String> = cmd
            .as_std()
            .get_args()
            .map(|s| s.to_string_lossy().into_owned())
            .collect();
        assert!(args.windows(2).any(|w| w == ["--disable", "shell_tool"]));
        assert!(args.windows(2).any(|w| w == ["--disable", "unified_exec"]));
        assert!(args.windows(2).any(|w| w == ["-s", "read-only"]));
        assert!(args.windows(2).any(|w| w == ["--", "-flag-like"]));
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
            CodexEvent::Usage(u) => {
                assert_eq!(u.input_tokens, 400);
                assert_eq!(u.cache_read_tokens, 300);
                assert_eq!(u.output_tokens, 50);
                assert_eq!(u.thinking_tokens, 12);
            }
            other => panic!("unexpected {other:?}"),
        }
    }
}
