//! `agy --disable-slash-commands --output-format stream-json -p <prompt>` driver
//! for fast stateless prompt-in / JSON-out tasks (no MCP bridge).

use super::{
    DriverContext, DriverOutcome, accumulate_usage, apply_isolated_env, drain_stderr,
    prepare_empty_cwd, prompt_with_optional_schema, spawn_error, try_extract_structured_output,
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

/// Build `agy` headless print command. Note flags MUST precede `-p <prompt>`.
pub(crate) fn build_command(ctx: &DriverContext, req: &InvokeRequest, empty_cwd: &Path) -> Command {
    let binary = if ctx.binary.as_os_str().is_empty() {
        Path::new("agy")
    } else {
        ctx.binary.as_path()
    };
    let mut cmd = Command::new(binary);
    if let Some(model) = req.model.as_deref().or(ctx.default_model.as_deref()) {
        cmd.arg("--model").arg(model);
    }
    let prompt = prompt_with_optional_schema(&req.prompt, req.json_schema.as_ref());
    let prompt = match &req.system_prompt_append {
        Some(sys) if !sys.is_empty() => format!("{sys}\n\n{prompt}"),
        _ => prompt,
    };
    cmd.arg("--disable-slash-commands")
        .arg("--output-format")
        .arg("stream-json")
        .arg("-p")
        .arg(prompt)
        .current_dir(empty_cwd)
        .stdin(Stdio::null())
        .stdout(Stdio::piped())
        .stderr(Stdio::piped())
        .kill_on_drop(true);
    apply_isolated_env(&mut cmd, ctx, &[]);
    cmd
}

/// Parsed event from `agy -p --output-format stream-json`.
#[derive(Debug)]
pub enum AgyPrintEvent {
    TextDelta(String),
    Usage(UsageReport),
    Result {
        status: String,
        response: String,
        usage: Option<UsageReport>,
    },
}

/// Parse one NDJSON line produced by `agy -p --output-format stream-json`.
pub fn parse_stream_line(line: &str) -> Option<AgyPrintEvent> {
    let v: Value = serde_json::from_str(line.trim()).ok()?;
    let event = v.get("event").and_then(Value::as_str)?;
    match event {
        "step_update" => {
            let su = v.get("step_update")?;
            if let Some(delta) = su.get("text_delta").and_then(Value::as_str)
                && !delta.is_empty()
            {
                return Some(AgyPrintEvent::TextDelta(delta.to_string()));
            }
            if let Some(u) = su.get("usage").and_then(parse_snake_usage) {
                return Some(AgyPrintEvent::Usage(u));
            }
            None
        }
        "result" => {
            let res = v.get("result")?;
            let status = res
                .get("status")
                .and_then(Value::as_str)
                .unwrap_or("SUCCESS")
                .to_ascii_lowercase();
            let response = res
                .get("response")
                .and_then(Value::as_str)
                .unwrap_or("")
                .to_string();
            let mut usage = res.get("usage").and_then(parse_snake_usage);
            if let Some(ref mut u) = usage {
                if let Some(secs) = res.get("duration_seconds").and_then(Value::as_f64) {
                    u.duration_ms = (secs * 1000.0).round() as u64;
                }
                if let Some(turns) = res.get("num_turns").and_then(Value::as_u64) {
                    u.num_turns = turns as u32;
                }
            }
            Some(AgyPrintEvent::Result {
                status,
                response,
                usage,
            })
        }
        _ => None,
    }
}

fn parse_snake_usage(v: &Value) -> Option<UsageReport> {
    if !v.is_object() {
        return None;
    }
    let input = v.get("input_tokens").and_then(Value::as_u64).unwrap_or(0);
    let output = v.get("output_tokens").and_then(Value::as_u64).unwrap_or(0);
    let cache_read = v
        .get("cache_read_tokens")
        .and_then(Value::as_u64)
        .unwrap_or(0);
    let cache_write = v
        .get("cache_creation_tokens")
        .and_then(Value::as_u64)
        .unwrap_or(0);
    let thinking = v
        .get("thinking_tokens")
        .and_then(Value::as_u64)
        .unwrap_or(0);
    let total = v
        .get("total_tokens")
        .and_then(Value::as_u64)
        .unwrap_or(input + output + cache_read + cache_write + thinking);
    Some(UsageReport {
        input_tokens: input,
        output_tokens: output,
        cache_read_tokens: cache_read,
        cache_creation_tokens: cache_write,
        thinking_tokens: thinking,
        total_tokens: total,
        reported_cost_usd: None,
        cost_basis: "token_only_oauth".into(),
        duration_ms: 0,
        num_turns: 1,
    })
}

pub async fn run(
    ctx: &DriverContext,
    req: &InvokeRequest,
    tx: mpsc::Sender<ServerFrame>,
    mut cancel: watch::Receiver<bool>,
) -> Result<DriverOutcome> {
    if req.mode != Mode::Stateless {
        return Err(AiError::Config(
            "agy-print driver only supports stateless mode; use agy-acp for mcp_bridge".into(),
        ));
    }
    let started = Instant::now();
    let empty_cwd = prepare_empty_cwd(&ctx.runtime_dir)?;
    let binary = if ctx.binary.as_os_str().is_empty() {
        std::path::PathBuf::from("agy")
    } else {
        ctx.binary.clone()
    };
    let mut cmd = build_command(ctx, req, &empty_cwd);
    let mut child = cmd.spawn().map_err(|e| spawn_error(&binary, e))?;
    let stdout = child
        .stdout
        .take()
        .ok_or_else(|| AiError::Driver("missing child stdout".into()))?;
    let stderr_task = drain_stderr(child.stderr.take());
    let mut lines = BufReader::new(stdout).lines();

    let mut full_response = String::new();
    let mut final_status = "success".to_string();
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
            Some(AgyPrintEvent::TextDelta(text)) => {
                full_response.push_str(&text);
                let _ = tx.send(ServerFrame::TextDelta { text }).await;
            }
            Some(AgyPrintEvent::Usage(u)) => {
                accumulate_usage(&mut usage, &u);
                let _ = tx.send(ServerFrame::Usage(usage.clone())).await;
            }
            Some(AgyPrintEvent::Result {
                status,
                response,
                usage: res_usage,
            }) => {
                final_status = status;
                if full_response.is_empty() {
                    full_response = response;
                }
                if let Some(u) = res_usage {
                    accumulate_usage(&mut usage, &u);
                }
            }
            None => {}
        }
    }

    let status = child.wait().await?;
    let _ = stderr_task.await;
    if !status.success() && final_status == "success" {
        return Err(AiError::Driver(format!("agy -p exited with {status}")));
    }
    if usage.duration_ms == 0 {
        usage.duration_ms = started.elapsed().as_millis() as u64;
    }
    let structured_output = try_extract_structured_output(req.json_schema.as_ref(), &full_response);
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

    #[test]
    fn parses_agy_print_ndjson_events() {
        let delta = r#"{"event":"step_update","step_update":{"step_index":1,"state":"ACTIVE","text_delta":"OK"}}"#;
        match parse_stream_line(delta).unwrap() {
            AgyPrintEvent::TextDelta(t) => assert_eq!(t, "OK"),
            other => panic!("unexpected {other:?}"),
        }
        let res = r#"{"event":"result","result":{"status":"SUCCESS","response":"OK","duration_seconds":1.25,"num_turns":1,"usage":{"input_tokens":10,"output_tokens":2,"thinking_tokens":4,"cache_read_tokens":1,"total_tokens":17}}}"#;
        match parse_stream_line(res).unwrap() {
            AgyPrintEvent::Result {
                status,
                response,
                usage: Some(u),
            } => {
                assert_eq!(status, "success");
                assert_eq!(response, "OK");
                assert_eq!(u.input_tokens, 10);
                assert_eq!(u.output_tokens, 2);
                assert_eq!(u.thinking_tokens, 4);
                assert_eq!(u.cache_read_tokens, 1);
                assert_eq!(u.total_tokens, 17);
                assert_eq!(u.duration_ms, 1250);
            }
            other => panic!("unexpected {other:?}"),
        }
    }
}
