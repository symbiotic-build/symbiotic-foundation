//! End-to-end HTTP passthrough trace capture verification across every `StreamDialect`.
//!
//! Proves on real Unix sockets + mock loopback upstreams that:
//! 1. Upstream receives exact byte-for-byte unmodified caller JSON request bytes.
//! 2. `TraceArchive` persists the request, scrubbed response, and scrubbed error body under the
//!    matching `request_id`.
//! 3. Gateway credentials (`KEY`) never appear in captured traces, even if echoed by upstream.

use super::*;
use crate::trace_archive::{
    DEFAULT_MAX_ENTRY_BYTES, DEFAULT_MAX_LOCAL_BYTES, DEFAULT_MAX_PACK_BYTES, TraceArchive,
    TraceArchiveConfig, TraceTransport,
};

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

#[tokio::test(flavor = "current_thread")]
async fn passthrough_trace_archive_captures_all_dialects_without_mutating_wire_or_leaking_secrets()
{
    let dialects = [
        StreamDialect::OpenaiResponses,
        StreamDialect::OpenaiChatCompletions,
        StreamDialect::AnthropicMessages,
    ];
    for dialect in dialects {
        let mut fixture = Fixture::start().await;
        let mut archive_dir = PathBuf::new();
        let (path, req_body, ok_reply, err_reply): (&str, &[u8], Reply, Reply) = match dialect {
            StreamDialect::OpenaiResponses => (
                "/v1/responses",
                br#"{"model":"gpt-6.2-sol","input":"hello responses","z":1,"a":2.00}"#,
                Reply {
                    status: 200,
                    headers: vec![("content-type".into(), "application/json".into())],
                    body: format!(
                        r#"{{"id":"resp_1","model":"gpt-6.2-sol","output_text":"reply with {KEY} redacted","usage":{{"input_tokens":10,"output_tokens":5}}}}"#
                    )
                    .into_bytes(),
                },
                Reply {
                    status: 400,
                    headers: vec![("content-type".into(), "application/json".into())],
                    body: format!(r#"{{"error":{{"message":"bad request echoing {KEY}"}}}}"#)
                        .into_bytes(),
                },
            ),
            StreamDialect::OpenaiChatCompletions => (
                "/v1/chat/completions",
                br#"{"model":"deepseek-chat","messages":[{"role":"user","content":"hello chat"}],"z":1,"a":2.00}"#,
                Reply {
                    status: 200,
                    headers: vec![("content-type".into(), "application/json".into())],
                    body: format!(
                        r#"{{"id":"cmpl_1","model":"deepseek-chat","choices":[{{"index":0,"message":{{"role":"assistant","content":"chat reply {KEY}"}},"finish_reason":"stop"}}],"usage":{{"prompt_tokens":12,"completion_tokens":6}}}}"#
                    )
                    .into_bytes(),
                },
                Reply {
                    status: 400,
                    headers: vec![("content-type".into(), "application/json".into())],
                    body: format!(r#"{{"error":{{"message":"chat error echoing {KEY}"}}}}"#)
                        .into_bytes(),
                },
            ),
            StreamDialect::AnthropicMessages => (
                "/v1/messages",
                br#"{"model":"claude-opus-5-6","max_tokens":16,"messages":[{"role":"user","content":"hello anthropic"}],"z":1,"a":2.00}"#,
                Reply {
                    status: 200,
                    headers: vec![("content-type".into(), "application/json".into())],
                    body: format!(
                        r#"{{"id":"msg_1","type":"message","model":"claude-opus-5-6","content":[{{"type":"text","text":"anthropic reply {KEY}"}}],"usage":{{"input_tokens":15,"output_tokens":7}}}}"#
                    )
                    .into_bytes(),
                },
                Reply {
                    status: 400,
                    headers: vec![("content-type".into(), "application/json".into())],
                    body: format!(
                        r#"{{"type":"error","error":{{"type":"invalid_request_error","message":"anthropic err {KEY}"}}}}"#
                    )
                    .into_bytes(),
                },
            ),
        };

        let harness = Harness::start(&fixture, |cfg| {
            let route = &mut cfg.passthrough.routes[0];
            route.name = format!("route-{dialect:?}");
            route.path = path.into();
            route.stream = dialect;
            route.forward_headers = vec!["*".into()];
            archive_dir = enable_trace_archive(cfg);
        })
        .await;

        // 1. 200 OK success call
        let ok_req_id = format!("e2e-ok-{dialect:?}");
        let caller = harness
            .connect(
                path,
                req_body,
                &format!(
                    "Content-Type: application/json\r\nX-Symbiotic-Request-Id: {ok_req_id}\r\n"
                ),
            )
            .await;
        let upstream = fixture.next().await;
        assert_eq!(
            upstream.body, req_body,
            "wire mutation detected for {dialect:?}"
        );
        upstream.reply.send(ok_reply).ok().unwrap();
        let (status, _headers, _resp_body) = decoded(&read(caller).await);
        assert_eq!(status, 200);

        // 2. 400 HTTP error call
        let err_req_id = format!("e2e-err-{dialect:?}");
        let caller_err = harness
            .connect(
                path,
                req_body,
                &format!(
                    "Content-Type: application/json\r\nX-Symbiotic-Request-Id: {err_req_id}\r\n"
                ),
            )
            .await;
        let upstream_err = fixture.next().await;
        assert_eq!(upstream_err.body, req_body);
        upstream_err.reply.send(err_reply).ok().unwrap();
        let (err_status, _, _) = decoded(&read(caller_err).await);
        assert_eq!(err_status, 400);

        // Wait for async handler drop + flush background archive writer cleanly.
        tokio::task::yield_now().await;
        tokio::time::sleep(Duration::from_millis(50)).await;
        harness.process.trace_archive().unwrap().flush().await;

        let ok_trace = TraceArchive::read_by_request_id(&archive_dir, &ok_req_id)
            .unwrap()
            .expect("ok trace missing from archive");
        assert_eq!(ok_trace.request_body.as_bytes(), req_body);
        assert_eq!(ok_trace.status, 200);
        assert_eq!(ok_trace.outcome, "complete");
        assert!(!ok_trace.response_body.is_empty());
        assert!(
            !ok_trace.response_body.contains(KEY),
            "credential leaked in captured response for {dialect:?}"
        );
        assert!(matches!(
            ok_trace.transport,
            TraceTransport::HttpPassthrough { dialect: d, .. } if d == dialect
        ));

        let err_trace = TraceArchive::read_by_request_id(&archive_dir, &err_req_id)
            .unwrap()
            .expect("error trace missing from archive");
        assert_eq!(err_trace.request_body.as_bytes(), req_body);
        assert_eq!(err_trace.status, 400);
        let err_text = err_trace.error_body.as_deref().unwrap_or_default();
        assert!(!err_text.is_empty(), "error_body missing for {dialect:?}");
        assert!(
            !err_text.contains(KEY),
            "credential leaked in captured error for {dialect:?}"
        );
    }
}
