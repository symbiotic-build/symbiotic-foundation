//! End-to-end HTTP passthrough trace capture verification across every `StreamDialect`.
//!
//! Proves on real Unix sockets + mock loopback upstreams that:
//! 1. Upstream receives exact byte-for-byte unmodified caller JSON request bytes.
//! 2. `TraceArchive` persists requests, scrubbed responses, and scrubbed 400/401/200-error bodies.
//! 3. Gateway credentials (`KEY`) never appear in captured traces, even if echoed by upstream.
//! 4. Responses continuation retries record both attempts with distinct effective requests.

use super::*;
use crate::trace_archive::{
    DEFAULT_MAX_ENTRY_BYTES, DEFAULT_MAX_LOCAL_BYTES, DEFAULT_MAX_PACK_BYTES, TraceArchive,
    TraceArchiveConfig, TraceTransport,
};

struct DialectCase {
    dialect: StreamDialect,
    path: &'static str,
    req_body: &'static [u8],
    ok_body: String,
    err_body: String,
    unauth_body: String,
}

fn enable_trace_archive(config: &mut GatewayConfig) -> PathBuf {
    let dir = config.state_dir.parent().unwrap().join("trace-archive");
    config.trace_archive = Some(TraceArchiveConfig {
        dir: dir.clone(),
        group_readable: true,
        max_entry_bytes: DEFAULT_MAX_ENTRY_BYTES,
        max_pack_bytes: DEFAULT_MAX_PACK_BYTES,
        max_local_bytes: DEFAULT_MAX_LOCAL_BYTES,
    });
    dir
}

fn json_reply(status: u16, body: String) -> Reply {
    Reply {
        status,
        headers: vec![("content-type".into(), "application/json".into())],
        body: body.into_bytes(),
    }
}

async fn shutdown_harness(harness: &mut Harness) {
    if let Some(stop) = harness.stop.take() {
        let _ = stop.send(());
    }
    (&mut harness.task).await.unwrap().unwrap();
}

async fn exchange(
    harness: &Harness,
    fixture: &mut Fixture,
    path: &str,
    req_id: &str,
    req_body: &[u8],
    reply: Reply,
) -> u16 {
    let caller = harness
        .connect(
            path,
            req_body,
            &format!("Content-Type: application/json\r\nX-Symbiotic-Request-Id: {req_id}\r\n"),
        )
        .await;
    let upstream = fixture.next().await;
    assert_eq!(upstream.body, req_body, "wire mutation for {req_id}");
    upstream.reply.send(reply).ok().unwrap();
    decoded(&read(caller).await).0
}

fn dialect_cases() -> Vec<DialectCase> {
    vec![
        DialectCase {
            dialect: StreamDialect::OpenaiResponses,
            path: "/v1/responses",
            req_body: br#"{"model":"gpt-6.2-sol","input":"hello responses","z":1,"a":2.00}"#,
            ok_body: format!(
                r#"{{"id":"resp_1","model":"gpt-6.2-sol","output_text":"reply with {KEY} redacted","usage":{{"input_tokens":10,"output_tokens":5}}}}"#
            ),
            err_body: format!(r#"{{"error":{{"message":"bad request echoing {KEY}"}}}}"#),
            unauth_body: format!(r#"{{"error":{{"message":"auth failed echoing {KEY}"}}}}"#),
        },
        DialectCase {
            dialect: StreamDialect::OpenaiChatCompletions,
            path: "/v1/chat/completions",
            req_body: br#"{"model":"deepseek-chat","messages":[{"role":"user","content":"hello chat"}],"z":1,"a":2.00}"#,
            ok_body: format!(
                r#"{{"id":"cmpl_1","model":"deepseek-chat","choices":[{{"index":0,"message":{{"role":"assistant","content":"chat reply {KEY}"}},"finish_reason":"stop"}}],"usage":{{"prompt_tokens":12,"completion_tokens":6}}}}"#
            ),
            err_body: format!(r#"{{"error":{{"message":"chat error echoing {KEY}"}}}}"#),
            unauth_body: format!(r#"{{"error":{{"message":"chat auth echoing {KEY}"}}}}"#),
        },
        DialectCase {
            dialect: StreamDialect::AnthropicMessages,
            path: "/v1/messages",
            req_body: br#"{"model":"claude-opus-5-6","max_tokens":16,"messages":[{"role":"user","content":"hello anthropic"}],"z":1,"a":2.00}"#,
            ok_body: format!(
                r#"{{"id":"msg_1","type":"message","model":"claude-opus-5-6","content":[{{"type":"text","text":"anthropic reply {KEY}"}}],"usage":{{"input_tokens":15,"output_tokens":7}}}}"#
            ),
            err_body: format!(
                r#"{{"type":"error","error":{{"type":"invalid_request_error","message":"anthropic err {KEY}"}}}}"#
            ),
            unauth_body: format!(
                r#"{{"type":"error","error":{{"type":"authentication_error","message":"anthropic auth {KEY}"}}}}"#
            ),
        },
    ]
}

#[tokio::test(flavor = "current_thread")]
async fn passthrough_trace_archive_captures_all_dialects_without_mutating_wire_or_leaking_secrets()
{
    for case in dialect_cases() {
        let mut fixture = Fixture::start().await;
        let mut archive_dir = PathBuf::new();
        let mut harness = Harness::start(&fixture, |cfg| {
            let route = &mut cfg.passthrough.routes[0];
            route.name = format!("route-{:?}", case.dialect);
            route.path = case.path.into();
            route.stream = case.dialect;
            route.forward_headers = vec!["*".into()];
            archive_dir = enable_trace_archive(cfg);
        })
        .await;

        let ok_id = format!("e2e-ok-{:?}", case.dialect);
        let err_id = format!("e2e-err-{:?}", case.dialect);
        let unauth_id = format!("e2e-401-{:?}", case.dialect);
        assert_eq!(
            exchange(
                &harness,
                &mut fixture,
                case.path,
                &ok_id,
                case.req_body,
                json_reply(200, case.ok_body),
            )
            .await,
            200
        );
        assert_eq!(
            exchange(
                &harness,
                &mut fixture,
                case.path,
                &err_id,
                case.req_body,
                json_reply(400, case.err_body),
            )
            .await,
            400
        );
        assert_eq!(
            exchange(
                &harness,
                &mut fixture,
                case.path,
                &unauth_id,
                case.req_body,
                json_reply(401, case.unauth_body),
            )
            .await,
            401
        );
        shutdown_harness(&mut harness).await;

        let ok_trace = TraceArchive::read_by_request_id(&archive_dir, &ok_id)
            .unwrap()
            .expect("ok trace");
        assert_eq!(ok_trace.request_body.as_bytes(), case.req_body);
        assert_eq!(
            (ok_trace.status, ok_trace.outcome.as_str()),
            (200, "complete")
        );
        assert!(!ok_trace.response_body.is_empty() && !ok_trace.response_body.contains(KEY));
        assert!(matches!(
            ok_trace.transport,
            TraceTransport::HttpPassthrough { dialect, .. } if dialect == case.dialect
        ));

        for (id, expected_status) in [(&err_id, 400u16), (&unauth_id, 401u16)] {
            let trace = TraceArchive::read_by_request_id(&archive_dir, id)
                .unwrap()
                .expect("error trace");
            assert_eq!(
                (trace.request_body.as_bytes(), trace.status),
                (case.req_body, expected_status)
            );
            let body = trace.error_body.as_deref().unwrap_or_default();
            assert!(
                !body.is_empty() && !body.contains(KEY),
                "bad error_body for {id}"
            );
        }
    }
}

#[tokio::test(flavor = "current_thread")]
async fn passthrough_trace_archive_captures_responses_continuation_attempts() {
    let mut fixture = Fixture::start().await;
    let mut archive_dir = PathBuf::new();
    let mut harness = Harness::start(&fixture, |cfg| {
        let route = &mut cfg.passthrough.routes[0];
        route.retry_policy.insert(
            ErrorClass::Throttle,
            RetryRule {
                action: RetryAction::RetrySame,
                max_attempts: Some(2),
                backoff: RetryBackoff {
                    base_delay_ms: Some(1),
                },
            },
        );
        archive_dir = enable_trace_archive(cfg);
    })
    .await;

    let original = json!({
        "model": "gpt-6.2-sol",
        "stream": true,
        "input": [{"role": "user", "content": "start"}]
    });
    let orig_bytes = serde_json::to_vec(&original).unwrap();
    let req_id = "e2e-continuation-1";
    let caller = harness
        .connect(
            "/v1/responses",
            &orig_bytes,
            &format!("Content-Type: application/json\r\nX-Symbiotic-Request-Id: {req_id}\r\n"),
        )
        .await;

    let first = fixture.next().await;
    let reasoning = json!({"id": "rs_1", "type": "reasoning", "summary": [{"type": "summary_text", "text": "step 1"}]});
    let first_sse = [
        json!({"type": "response.created", "sequence_number": 0, "response": {"id": "r1"}}),
        json!({"type": "response.output_item.done", "sequence_number": 1, "output_index": 0, "item": reasoning}),
        json!({"type": "response.failed", "sequence_number": 2, "response": {"id": "r1", "error": {"code": "slow_down"}}}),
    ]
    .into_iter()
    .map(|v| format!("data: {v}\n\n"))
    .collect::<String>();
    first
        .reply
        .send(Reply {
            status: 200,
            headers: vec![("content-type".into(), "text/event-stream".into())],
            body: first_sse.into_bytes(),
        })
        .ok()
        .unwrap();

    let cont = fixture.next().await;
    assert_ne!(
        cont.body, orig_bytes,
        "continuation body should include reasoning item"
    );
    let answer = json!({"id": "a1", "type": "message", "content": [{"type": "output_text", "text": "done"}]});
    let second_sse = [
        json!({"type": "response.created", "sequence_number": 0, "response": {"id": "r2"}}),
        json!({"type": "response.output_item.done", "sequence_number": 1, "output_index": 0, "item": answer}),
        json!({"type": "response.completed", "sequence_number": 2, "response": {"id": "r2", "output": [answer], "usage": {"input_tokens": 7, "output_tokens": 3}}}),
    ]
    .into_iter()
    .map(|v| format!("data: {v}\n\n"))
    .collect::<String>();
    cont.reply
        .send(Reply {
            status: 200,
            headers: vec![("content-type".into(), "text/event-stream".into())],
            body: second_sse.into_bytes(),
        })
        .ok()
        .unwrap();
    assert_eq!(decoded(&read(caller).await).0, 200);
    shutdown_harness(&mut harness).await;

    let attempt1 = TraceArchive::read_by_request_id(&archive_dir, req_id)
        .unwrap()
        .expect("attempt 1 trace");
    let attempt2 = TraceArchive::read_by_request_id(&archive_dir, &format!("{req_id}.2"))
        .unwrap()
        .expect("attempt 2 trace");
    assert_eq!(attempt1.request_body.as_bytes(), orig_bytes.as_slice());
    assert!(attempt1.original_request_body.is_none());
    assert_ne!(attempt1.outcome, "complete");
    assert_eq!(
        attempt2.original_request_body.as_deref(),
        Some(std::str::from_utf8(&orig_bytes).unwrap())
    );
    assert!(attempt2.request_body.contains("rs_1"));
    assert_eq!(attempt2.outcome, "complete");
    assert!(attempt2.began_ms >= attempt1.began_ms);
}
