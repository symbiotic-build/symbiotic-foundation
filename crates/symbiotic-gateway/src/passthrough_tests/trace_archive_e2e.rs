//! End-to-end HTTP passthrough trace capture verification across every `StreamDialect`.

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
    h: &Harness,
    f: &mut Fixture,
    path: &str,
    id: &str,
    req: &[u8],
    reply: Reply,
) -> u16 {
    let hdr = format!("Content-Type: application/json\r\nX-Symbiotic-Request-Id: {id}\r\n");
    let caller = h.connect(path, req, &hdr).await;
    let upstream = f.next().await;
    assert_eq!(upstream.body, req, "wire mutation for {id}");
    upstream.reply.send(reply).ok().unwrap();
    decoded(&read(caller).await).0
}

fn dialect_cases() -> Vec<DialectCase> {
    vec![
        DialectCase {
            dialect: StreamDialect::OpenaiResponses,
            path: "/v1/responses",
            req_body: br#"{"model":"gpt-6.2-sol","input":"hello responses","z":1,"a":2.00}"#,
            ok_body: format!(r#"{{"id":"r1","model":"gpt-6.2-sol","output_text":"ok {KEY}","usage":{{"input_tokens":10,"output_tokens":5}}}}"#),
            err_body: format!(r#"{{"error":{{"message":"bad {KEY}"}}}}"#),
            unauth_body: format!(r#"{{"error":{{"message":"auth {KEY}"}}}}"#),
        },
        DialectCase {
            dialect: StreamDialect::OpenaiChatCompletions,
            path: "/v1/chat/completions",
            req_body: br#"{"model":"deepseek-chat","messages":[{"role":"user","content":"hi"}],"z":1,"a":2.00}"#,
            ok_body: format!(r#"{{"id":"c1","model":"deepseek-chat","choices":[{{"index":0,"message":{{"role":"assistant","content":"ok {KEY}"}},"finish_reason":"stop"}}],"usage":{{"prompt_tokens":12,"completion_tokens":6}}}}"#),
            err_body: format!(r#"{{"error":{{"message":"chat err {KEY}"}}}}"#),
            unauth_body: format!(r#"{{"error":{{"message":"chat auth {KEY}"}}}}"#),
        },
        DialectCase {
            dialect: StreamDialect::AnthropicMessages,
            path: "/v1/messages",
            req_body: br#"{"model":"claude-opus-5-6","max_tokens":16,"messages":[{"role":"user","content":"hi"}],"z":1,"a":2.00}"#,
            ok_body: format!(r#"{{"id":"m1","type":"message","model":"claude-opus-5-6","content":[{{"type":"text","text":"ok {KEY}"}}],"usage":{{"input_tokens":15,"output_tokens":7}}}}"#),
            err_body: format!(r#"{{"type":"error","error":{{"type":"invalid_request_error","message":"err {KEY}"}}}}"#),
            unauth_body: format!(r#"{{"type":"error","error":{{"type":"authentication_error","message":"auth {KEY}"}}}}"#),
        },
    ]
}

#[tokio::test(flavor = "current_thread")]
async fn passthrough_trace_archive_captures_all_dialects_without_mutating_wire_or_leaking_secrets()
{
    for c in dialect_cases() {
        let mut fixture = Fixture::start().await;
        let mut archive_dir = PathBuf::new();
        let mut harness = Harness::start(&fixture, |cfg| {
            let route = &mut cfg.passthrough.routes[0];
            route.name = format!("route-{:?}", c.dialect);
            route.path = c.path.into();
            route.stream = c.dialect;
            route.forward_headers = vec!["*".into()];
            archive_dir = enable_trace_archive(cfg);
        })
        .await;

        let (ok_id, err_id, unauth_id) = (
            format!("e2e-ok-{:?}", c.dialect),
            format!("e2e-err-{:?}", c.dialect),
            format!("e2e-401-{:?}", c.dialect),
        );
        assert_eq!(
            exchange(
                &harness,
                &mut fixture,
                c.path,
                &ok_id,
                c.req_body,
                json_reply(200, c.ok_body)
            )
            .await,
            200
        );
        assert_eq!(
            exchange(
                &harness,
                &mut fixture,
                c.path,
                &err_id,
                c.req_body,
                json_reply(400, c.err_body)
            )
            .await,
            400
        );
        assert_eq!(
            exchange(
                &harness,
                &mut fixture,
                c.path,
                &unauth_id,
                c.req_body,
                json_reply(401, c.unauth_body)
            )
            .await,
            401
        );
        shutdown_harness(&mut harness).await;

        let ok = TraceArchive::read_by_request_id(&archive_dir, &ok_id)
            .unwrap()
            .expect("ok trace");
        assert_eq!(
            (ok.request_body.as_bytes(), ok.status, ok.outcome.as_str()),
            (c.req_body, 200, "complete")
        );
        assert!(!ok.response_body.is_empty() && !ok.response_body.contains(KEY));
        assert!(
            matches!(ok.transport, TraceTransport::HttpPassthrough { dialect, .. } if dialect == c.dialect)
        );

        for (id, code) in [(&err_id, 400u16), (&unauth_id, 401u16)] {
            let t = TraceArchive::read_by_request_id(&archive_dir, id)
                .unwrap()
                .expect("err trace");
            assert_eq!((t.request_body.as_bytes(), t.status), (c.req_body, code));
            let body = t.error_body.as_deref().unwrap_or_default();
            assert!(!body.is_empty() && !body.contains(KEY));
            let parsed: Value = serde_json::from_str(body)
                .unwrap_or_else(|e| panic!("corrupted error_body JSON for {id}: {body:?} ({e})"));
            assert!(
                parsed.get("error").is_some(),
                "missing error object for {id}"
            );
        }
    }
}

#[tokio::test(flavor = "current_thread")]
async fn passthrough_trace_archive_captures_responses_continuation_attempts() {
    let mut fixture = Fixture::start().await;
    let mut archive_dir = PathBuf::new();
    let mut harness = Harness::start(&fixture, |cfg| {
        cfg.passthrough.routes[0].retry_policy.insert(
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

    let orig = serde_json::to_vec(&json!({
        "model": "gpt-6.2-sol",
        "stream": true,
        "input": [{"role": "user", "content": "start"}]
    }))
    .unwrap();
    let req_id = "e2e-continuation-1";
    let caller = harness
        .connect(
            "/v1/responses",
            &orig,
            &format!("Content-Type: application/json\r\nX-Symbiotic-Request-Id: {req_id}\r\n"),
        )
        .await;

    let reasoning = json!({"id": "rs_1", "type": "reasoning", "summary": [{"type": "summary_text", "text": "step 1"}]});
    let sse = |items: &[Value]| Reply {
        status: 200,
        headers: vec![("content-type".into(), "text/event-stream".into())],
        body: items
            .iter()
            .map(|v| format!("data: {v}\n\n"))
            .collect::<String>()
            .into_bytes(),
    };
    fixture.next().await.reply.send(sse(&[
        json!({"type": "response.created", "sequence_number": 0, "response": {"id": "r1"}}),
        json!({"type": "response.output_item.done", "sequence_number": 1, "output_index": 0, "item": reasoning}),
        json!({"type": "response.failed", "sequence_number": 2, "response": {"id": "r1", "error": {"code": "slow_down"}}}),
    ])).ok().unwrap();

    let cont = fixture.next().await;
    assert_ne!(cont.body, orig);
    let answer = json!({"id": "a1", "type": "message", "content": [{"type": "output_text", "text": "done"}]});
    cont.reply.send(sse(&[
        json!({"type": "response.created", "sequence_number": 0, "response": {"id": "r2"}}),
        json!({"type": "response.output_item.done", "sequence_number": 1, "output_index": 0, "item": answer}),
        json!({"type": "response.completed", "sequence_number": 2, "response": {"id": "r2", "output": [answer], "usage": {"input_tokens": 7, "output_tokens": 3}}}),
    ])).ok().unwrap();
    assert_eq!(decoded(&read(caller).await).0, 200);
    shutdown_harness(&mut harness).await;

    let a1 = TraceArchive::read_by_request_id(&archive_dir, req_id)
        .unwrap()
        .expect("attempt 1");
    let a2 = TraceArchive::read_by_request_id(&archive_dir, &format!("{req_id}.2"))
        .unwrap()
        .expect("attempt 2");
    assert_eq!(
        (
            a1.request_body.as_bytes(),
            a1.original_request_body.as_deref()
        ),
        (orig.as_slice(), None)
    );
    assert_ne!(a1.outcome, "complete");
    assert_eq!(
        a2.original_request_body.as_deref(),
        Some(std::str::from_utf8(&orig).unwrap())
    );
    assert!(
        a2.request_body.contains("rs_1") && a2.outcome == "complete" && a2.began_ms >= a1.began_ms
    );
}
