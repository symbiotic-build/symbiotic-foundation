//! Direct OpenAI-compatible HTTP Chat Completions driver for API-key accounts.
//!
//! Calls `POST <api_base>/chat/completions` directly (via `[web-proxy]` when configured)
//! with zero local tools, 120s timeout, capped response body (4 MiB), and Vault bearer auth.

use super::{DriverContext, DriverOutcome, try_extract_structured_output};
use crate::{
    AiError, Result,
    protocol::{InvokeRequest, Mode, ServerFrame, UsageReport},
};
use serde_json::{Value, json};
use std::time::{Duration, Instant};
use tokio::sync::{mpsc, watch};

const HTTP_TIMEOUT: Duration = Duration::from_secs(120);
const MAX_RESPONSE_BYTES: usize = 4 * 1024 * 1024;

pub async fn run(
    ctx: &DriverContext,
    req: &InvokeRequest,
    tx: mpsc::Sender<ServerFrame>,
    mut cancel: watch::Receiver<bool>,
) -> Result<DriverOutcome> {
    if req.mode != Mode::Stateless {
        return Err(AiError::Config(
            "openai-compat driver supports stateless mode; use an agentic driver for mcp_bridge"
                .into(),
        ));
    }
    let started = Instant::now();
    let api_base = ctx
        .api_base
        .as_deref()
        .unwrap_or("https://api.openai.com/v1")
        .trim_end_matches('/');
    let url = format!("{api_base}/chat/completions");
    let model = req
        .model
        .as_deref()
        .or(ctx.default_model.as_deref())
        .ok_or_else(|| AiError::Config("openai-compat requires model".into()))?;

    let mut messages = Vec::new();
    if let Some(sys) = &req.system_prompt_append
        && !sys.is_empty()
    {
        messages.push(json!({ "role": "system", "content": sys }));
    }
    messages.push(json!({ "role": "user", "content": req.prompt }));

    let mut body = json!({
        "model": model,
        "messages": messages,
        "stream": false,
    });
    if let Some(schema) = &req.json_schema {
        body["response_format"] = json!({
            "type": "json_schema",
            "json_schema": {
                "name": "structured_response",
                "schema": schema,
                "strict": true,
            }
        });
    }

    let mut builder = reqwest::Client::builder().timeout(HTTP_TIMEOUT);
    if let Some(proxy_url) = &ctx.egress_proxy {
        let proxy = reqwest::Proxy::all(proxy_url)
            .map_err(|e| AiError::Config(format!("invalid egress_proxy {proxy_url}: {e}")))?;
        builder = builder.proxy(proxy);
    } else {
        builder = builder.no_proxy();
    }
    let client = builder
        .build()
        .map_err(|e| AiError::Driver(format!("http client init failed: {e}")))?;

    let mut request = client.post(&url).json(&body);
    if let Some(api_key) = &ctx.api_key {
        request = request.bearer_auth(api_key.as_str());
    }

    let mut response = tokio::select! {
        _ = super::wait_cancelled(&mut cancel) => {
            return Err(AiError::Driver("cancelled".into()));
        }
        res = request.send() => res.map_err(|e| AiError::Driver(format!("openai_compat request: {e}")))?,
    };
    let status = response.status();
    let mut raw = Vec::new();
    while let Some(chunk) = response
        .chunk()
        .await
        .map_err(|e| AiError::Driver(format!("openai_compat read: {e}")))?
    {
        if raw.len() + chunk.len() > MAX_RESPONSE_BYTES {
            return Err(AiError::Driver(
                "openai_compat response exceeded 4 MiB".into(),
            ));
        }
        raw.extend_from_slice(&chunk);
    }

    if !status.is_success() {
        let snippet = String::from_utf8_lossy(&raw[..raw.len().min(256)]);
        return Err(AiError::Driver(format!(
            "openai_compat HTTP {status}: {snippet}"
        )));
    }
    let payload: Value = serde_json::from_slice(&raw)
        .map_err(|e| AiError::Driver(format!("openai_compat decode: {e}")))?;

    let text = payload
        .pointer("/choices/0/message/content")
        .and_then(Value::as_str)
        .unwrap_or("")
        .to_string();
    if !text.is_empty() {
        let _ = tx.send(ServerFrame::TextDelta { text: text.clone() }).await;
    }

    let u = payload.get("usage").unwrap_or(&Value::Null);
    let input = u.get("prompt_tokens").and_then(Value::as_u64).unwrap_or(0);
    let output = u
        .get("completion_tokens")
        .and_then(Value::as_u64)
        .unwrap_or(0);
    let cache_read = u
        .pointer("/prompt_tokens_details/cached_tokens")
        .and_then(Value::as_u64)
        .unwrap_or(0);
    let thinking = u
        .pointer("/completion_tokens_details/reasoning_tokens")
        .and_then(Value::as_u64)
        .unwrap_or(0);
    let total = u
        .get("total_tokens")
        .and_then(Value::as_u64)
        .unwrap_or(input + output);
    let usage = UsageReport {
        input_tokens: input,
        output_tokens: output,
        cache_read_tokens: cache_read,
        cache_creation_tokens: 0,
        thinking_tokens: thinking,
        total_tokens: total,
        reported_cost_usd: None,
        cost_basis: "api_key_usage".into(),
        duration_ms: started.elapsed().as_millis() as u64,
        num_turns: 1,
    };
    let _ = tx.send(ServerFrame::Usage(usage.clone())).await;

    let structured_output = try_extract_structured_output(req.json_schema.as_ref(), &text);
    Ok(DriverOutcome {
        status: "success".into(),
        response: text,
        structured_output,
        usage,
    })
}

#[cfg(test)]
mod tests {
    use super::*;
    use bytes::Bytes;
    use http_body_util::{BodyExt, Full};
    use hyper::{Response, StatusCode, service::service_fn};
    use hyper_util::rt::TokioIo;
    use std::collections::BTreeMap;
    use tokio::net::TcpListener;
    use zeroize::Zeroizing;

    #[tokio::test]
    async fn openai_compat_sends_bearer_token_and_parses_usage() {
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();

        tokio::spawn(async move {
            let (stream, _) = listener.accept().await.unwrap();
            let io = TokioIo::new(stream);
            let svc = service_fn(|req: hyper::Request<hyper::body::Incoming>| async move {
                let auth = req
                    .headers()
                    .get("authorization")
                    .and_then(|v| v.to_str().ok())
                    .unwrap_or("")
                    .to_string();
                let _ = req.collect().await;
                let body = if auth == "Bearer sk-test-secret" {
                    json!({
                        "choices": [{"message": {"content": "{\"ok\":true}"}}],
                        "usage": {
                            "prompt_tokens": 11,
                            "completion_tokens": 7,
                            "total_tokens": 18,
                            "prompt_tokens_details": {"cached_tokens": 3},
                            "completion_tokens_details": {"reasoning_tokens": 2}
                        }
                    })
                    .to_string()
                } else {
                    json!({"error": "unauthorized"}).to_string()
                };
                Ok::<_, hyper::Error>(
                    Response::builder()
                        .status(if auth == "Bearer sk-test-secret" {
                            StatusCode::OK
                        } else {
                            StatusCode::UNAUTHORIZED
                        })
                        .header("content-type", "application/json")
                        .body(Full::new(Bytes::from(body)))
                        .unwrap(),
                )
            });
            let _ = hyper::server::conn::http1::Builder::new()
                .serve_connection(io, svc)
                .await;
        });

        let dir = tempfile::tempdir().unwrap();
        let ctx = DriverContext {
            run_id: "r1".into(),
            account_id: "openai-1".into(),
            binary: Default::default(),
            runtime_dir: dir.path().to_path_buf(),
            home_dir: None,
            api_key: Some(Zeroizing::new("sk-test-secret".into())),
            api_base: Some(format!("http://{addr}/v1")),
            env: BTreeMap::new(),
            egress_proxy: None,
            mcp_endpoint: None,
            default_model: Some("gpt-5".into()),
        };
        let req = InvokeRequest {
            family: "openai".into(),
            model: None,
            mode: Mode::Stateless,
            prompt: "ping".into(),
            system_prompt_append: None,
            json_schema: Some(json!({"type":"object"})),
            timeout_secs: None,
            mcp_tools: vec![],
        };
        let (tx, _rx) = mpsc::channel(8);
        let (_cancel_tx, cancel_rx) = watch::channel(false);
        let out = run(&ctx, &req, tx, cancel_rx).await.unwrap();
        assert_eq!(out.response, "{\"ok\":true}");
        assert_eq!(out.structured_output, Some(json!({"ok": true})));
        assert_eq!(out.usage.input_tokens, 11);
        assert_eq!(out.usage.output_tokens, 7);
        assert_eq!(out.usage.cache_read_tokens, 3);
        assert_eq!(out.usage.thinking_tokens, 2);
        assert_eq!(out.usage.cost_basis, "api_key_usage");
    }
}
