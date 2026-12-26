//! `agy --disable-slash-commands --output-format stream-json -p <prompt>` driver
//! for fast stateless prompt-in / JSON-out tasks (no MCP bridge).

use super::{
    DriverContext, DriverOutcome, LatestUsage, MAX_ARGV_ELEMENT_BYTES, accumulate_cli_usage,
    accumulate_usage, apply_isolated_env, drain_stderr, prepare_agy_cwd, record_latest_usage,
    try_extract_structured_output, wait_cancelled, write_private_file,
};
use crate::records::CliUsage;
use serde_json::Value;
use std::{path::Path, process::Stdio, time::Instant};
use symbiotic_harness::protocol::{InvokeRequest, Mode, ServerFrame, UsageReport};
use tokio::{
    io::{AsyncBufReadExt, BufReader},
    process::Command,
    sync::watch,
};

pub(crate) fn prompt_bytes_for(req: &InvokeRequest) -> usize {
    match &req.system_prompt_append {
        Some(sys) if !sys.is_empty() => sys.len() + 2 + req.prompt.len(),
        _ => req.prompt.len(),
    }
}

pub(crate) fn build_command(
    ctx: &DriverContext,
    req: &InvokeRequest,
    empty_cwd: &Path,
    schema_path: Option<&Path>,
) -> Result<Command, String> {
    build_command_with_format(ctx, req, empty_cwd, schema_path, "stream-json", "agy-print")
}

pub(crate) fn build_command_with_format(
    ctx: &DriverContext,
    req: &InvokeRequest,
    empty_cwd: &Path,
    schema_path: Option<&Path>,
    output_format: &str,
    driver_name: &str,
) -> Result<Command, String> {
    let prompt = match &req.system_prompt_append {
        Some(sys) if !sys.is_empty() => format!("{sys}\n\n{}", req.prompt),
        _ => req.prompt.clone(),
    };
    if prompt.len() > MAX_ARGV_ELEMENT_BYTES {
        return Err(format!(
            "{driver_name} prompt exceeds {} byte argv limit ({} bytes); use agy-acp",
            MAX_ARGV_ELEMENT_BYTES,
            prompt.len()
        ));
    }
    let binary = if ctx.binary.as_os_str().is_empty() {
        Path::new("agy")
    } else {
        ctx.binary.as_path()
    };
    let mut cmd = Command::new(binary);
    if let Some(model) = req.model.as_deref().or(ctx.default_model.as_deref()) {
        cmd.arg("--model").arg(model);
    }
    if let Some(schema) = schema_path {
        cmd.arg("--json-schema").arg(schema);
    }
    cmd.arg("--agent")
        .arg(super::AGY_AGENT)
        .arg("--disable-slash-commands")
        .arg("--output-format")
        .arg(output_format)
        .arg("-p")
        .arg(prompt)
        .current_dir(empty_cwd)
        .stdin(Stdio::null())
        .stdout(Stdio::piped())
        .stderr(Stdio::piped())
        .kill_on_drop(true);
    apply_isolated_env(&mut cmd, ctx, &[]);
    Ok(cmd)
}

#[derive(Debug)]
pub enum AgyPrintEvent {
    TextDelta(String),
    Usage(UsageReport, CliUsage),
    Result {
        status: String,
        response: String,
        structured_output: Option<Value>,
        usage: Option<(UsageReport, CliUsage)>,
    },
}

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
            if let Some((u, cu)) = su.get("usage").and_then(parse_snake_usage) {
                return Some(AgyPrintEvent::Usage(u, cu));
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
            let structured_output = res
                .get("structured_output")
                .cloned()
                .filter(|x| !x.is_null());
            let mut usage = res.get("usage").and_then(parse_snake_usage);
            if let Some((ref mut u, _)) = usage {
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
                structured_output,
                usage,
            })
        }
        _ => None,
    }
}

pub(crate) fn parse_snake_usage(v: &Value) -> Option<(UsageReport, CliUsage)> {
    if !v.is_object() {
        return None;
    }
    let input_opt = v.get("input_tokens").and_then(Value::as_u64);
    let output_opt = v.get("output_tokens").and_then(Value::as_u64);
    let cache_read_opt = v.get("cache_read_tokens").and_then(Value::as_u64);
    let cache_write_opt = v.get("cache_creation_tokens").and_then(Value::as_u64);
    let thinking_opt = v.get("thinking_tokens").and_then(Value::as_u64);

    let input = input_opt.unwrap_or(0);
    let output = output_opt.unwrap_or(0);
    let cache_read = cache_read_opt.unwrap_or(0);
    let cache_write = cache_write_opt.unwrap_or(0);
    let thinking = thinking_opt.unwrap_or(0);
    let total = v
        .get("total_tokens")
        .and_then(Value::as_u64)
        .unwrap_or(input + output + cache_read + cache_write + thinking);
    let total_input_opt = match (input_opt, cache_read_opt, cache_write_opt) {
        (None, None, None) => None,
        _ => Some(input + cache_read + cache_write),
    };
    let total_output_opt = match (output_opt, thinking_opt) {
        (None, None) => None,
        _ => Some(output + thinking),
    };

    Some((
        UsageReport {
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
        },
        CliUsage {
            raw_provider: v.clone(),
            input_tokens: total_input_opt,
            cached_input_tokens: cache_read_opt,
            cache_write_tokens: cache_write_opt,
            output_tokens: total_output_opt,
            reasoning_tokens: thinking_opt,
        },
    ))
}

pub(crate) async fn run(
    ctx: &DriverContext,
    req: &InvokeRequest,
    tx: crate::cli::FrameSender,
    mut cancel: watch::Receiver<bool>,
    latest_usage: LatestUsage,
) -> Result<DriverOutcome, String> {
    if req.mode != Mode::Stateless {
        return Err(
            "agy-print driver only supports stateless mode; use agy-acp for mcp_bridge".into(),
        );
    }
    let started = Instant::now();
    let empty_cwd = prepare_agy_cwd(&ctx.runtime_dir)?;
    let schema_path = if let Some(schema) = &req.json_schema {
        let p = ctx.runtime_dir.join("agy-output-schema.json");
        let bytes = serde_json::to_vec(schema).map_err(|e| e.to_string())?;
        write_private_file(&p, &bytes)?;
        Some(p)
    } else {
        None
    };

    let binary = if ctx.binary.as_os_str().is_empty() {
        std::path::PathBuf::from("agy")
    } else {
        ctx.binary.clone()
    };
    let mut cmd = build_command(ctx, req, &empty_cwd, schema_path.as_deref())?;
    let mut child = cmd
        .spawn()
        .map_err(|e| format!("spawn {}: {e}", binary.display()))?;
    let stdout = child
        .stdout
        .take()
        .ok_or_else(|| "missing child stdout".to_string())?;
    let stderr_task = drain_stderr(child.stderr.take());
    let mut lines = BufReader::new(stdout).lines();

    let mut full_response = String::new();
    let mut final_status = "success".to_string();
    let mut structured_output = None;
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
            res = lines.next_line() => res.map_err(|e| e.to_string())?,
        };
        let Some(line) = next else {
            break;
        };
        match parse_stream_line(&line) {
            Some(AgyPrintEvent::TextDelta(text)) => {
                full_response.push_str(&text);
                let _ = tx.send(ServerFrame::TextDelta { text }).await;
            }
            Some(AgyPrintEvent::Usage(u, cu)) => {
                accumulate_usage(&mut usage, &u);
                accumulate_cli_usage(&mut cli_usage, &cu);
                record_latest_usage(&latest_usage, &cli_usage);
                let _ = tx.send(ServerFrame::Usage(usage.clone())).await;
            }
            Some(AgyPrintEvent::Result {
                status,
                response,
                structured_output: so,
                usage: res_usage,
            }) => {
                final_status = status;
                if !response.is_empty() {
                    full_response = response;
                }
                if so.is_some() {
                    structured_output = so;
                }
                if let Some((u, cu)) = res_usage {
                    accumulate_usage(&mut usage, &u);
                    accumulate_cli_usage(&mut cli_usage, &cu);
                    record_latest_usage(&latest_usage, &cli_usage);
                }
            }
            None => {}
        }
    }

    let status = child.wait().await.map_err(|e| e.to_string())?;
    let _ = stderr_task.await;
    if !status.success() && final_status == "success" {
        return Err(format!("agy -p exited with {status}"));
    }
    if usage.duration_ms == 0 {
        usage.duration_ms = started.elapsed().as_millis() as u64;
    }
    if structured_output.is_none() {
        structured_output = try_extract_structured_output(req.json_schema.as_ref(), &full_response);
    }
    if req.json_schema.is_some() && final_status == "success" && structured_output.is_none() {
        return Err("agy-print did not return structured JSON for schema request".into());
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
                usage: Some((u, cu)),
                ..
            } => {
                assert_eq!(status, "success");
                assert_eq!(response, "OK");
                assert_eq!(u.input_tokens, 10);
                assert_eq!(u.output_tokens, 2);
                assert_eq!(u.thinking_tokens, 4);
                assert_eq!(u.cache_read_tokens, 1);
                assert_eq!(u.total_tokens, 17);
                assert_eq!(u.duration_ms, 1250);
                assert_eq!(cu.input_tokens, Some(11));
                assert_eq!(cu.cached_input_tokens, Some(1));
                assert_eq!(cu.cache_write_tokens, None);
                assert_eq!(cu.output_tokens, Some(6));
                assert_eq!(cu.reasoning_tokens, Some(4));
                assert_eq!(cu.raw_provider["input_tokens"], 10);
                assert_eq!(cu.raw_provider["output_tokens"], 2);
            }
            other => panic!("unexpected {other:?}"),
        }
    }
}
