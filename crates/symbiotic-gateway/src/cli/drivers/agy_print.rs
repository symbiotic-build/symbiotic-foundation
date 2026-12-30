//! Driver for fast stateless prompt-in / JSON-out tasks (no MCP bridge). It starts `agy` as `agy_native` does and
//! turns its output into frames.

use super::{
    DriverContext, DriverOutcome, LatestUsage, MAX_CLI_LINE_BYTES, accumulate_cli_usage,
    accumulate_usage, agy_acp::StoredSession, agy_native, drain_stderr_traced, push_bounded_text,
    read_bounded_line, record_latest_usage, try_extract_structured_output, wait_cancelled,
};
use crate::records::CliUsage;
use serde_json::Value;
use std::time::Instant;
use symbiotic_harness::protocol::{InvokeRequest, Mode, ServerFrame, UsageReport};
use tokio::{io::BufReader, sync::watch};

#[derive(Debug)]
pub enum AgyPrintEvent {
    Session(String),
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
        "init" => {
            let id = v.get("conversation_id").and_then(Value::as_str)?;
            Some(AgyPrintEvent::Session(id.to_string()))
        }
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
    let total_input_sum = input
        .checked_add(cache_read)
        .and_then(|s| s.checked_add(cache_write))?;
    let total_output_sum = output.checked_add(thinking)?;
    let sum_all = total_input_sum.checked_add(total_output_sum)?;
    let total = v
        .get("total_tokens")
        .and_then(Value::as_u64)
        .unwrap_or(sum_all);
    let total_input_opt = match (input_opt, cache_read_opt, cache_write_opt) {
        (None, None, None) => None,
        _ => Some(total_input_sum),
    };
    let total_output_opt = match (output_opt, thinking_opt) {
        (None, None) => None,
        _ => Some(total_output_sum),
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
    let mut stored = StoredSession::of(ctx);
    let mut child = agy_native::start(ctx, req)?;
    tokio::spawn(agy_native::send_prompt(
        child.stdin.take(),
        agy_native::prompt_message(req),
    ));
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
            Some(AgyPrintEvent::Session(id)) => stored.id = Some(id),
            Some(AgyPrintEvent::TextDelta(text)) => {
                push_bounded_text(&mut full_response, &text, &mut response_truncated);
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
                    response_truncated = false;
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
    use serde_json::json;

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
        // G-04: checked_add rejects overflowing usage events instead of panicking or wrapping.
        let overflow = json!({"input_tokens": u64::MAX, "output_tokens": 1u64});
        assert!(parse_snake_usage(&overflow).is_none());
    }
}
