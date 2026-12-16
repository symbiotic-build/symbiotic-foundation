#[path = "../../test-support/request_allocations.rs"]
mod allocations;

use serde_json::json;
use symbiotic_harness::protocol::{ClientFrame, MAX_NDJSON_FRAME_BYTES};
use symbiotic_harness::{HarnessError, encode_ndjson_line};

#[test]
fn encode_ndjson_line_accepted_limit_stays_within_frame_plus_newline_bound() {
    // Size a tiny envelope once, then build one string of short chunked writes
    // separated by `\n` escapes so BoundedVecWriter doubles capacity (64 -> ... ->
    // 8 MiB -> 16 MiB) and lands on exact MAX_NDJSON_FRAME_BYTES with zero spare
    // capacity before push_newline() appends `\n`.
    let template = ClientFrame::McpResponse {
        id: "exact-1".into(),
        status: 200,
        body: json!({
            "jsonrpc": "2.0",
            "id": 1,
            "result": { "text": "" }
        }),
    };
    let base_len = encode_ndjson_line(&template).unwrap().len() - 1;
    assert!(
        base_len < MAX_NDJSON_FRAME_BYTES,
        "base_len={base_len} unexpectedly exceeded frame limit"
    );
    let rem = MAX_NDJSON_FRAME_BYTES - base_len;
    let full_chunks = rem / 32;
    let tail = rem % 32;
    let mut chunk = "a".repeat(30);
    chunk.push('\n');
    let mut text = String::with_capacity(full_chunks * chunk.len() + tail);
    for _ in 0..full_chunks {
        text.push_str(&chunk);
    }
    for _ in 0..tail {
        text.push('a');
    }
    let exact = ClientFrame::McpResponse {
        id: "exact-1".into(),
        status: 200,
        body: json!({
            "jsonrpc": "2.0",
            "id": 1,
            "result": { "text": text }
        }),
    };

    let (res, _total, max_single) = allocations::allocated_with_max(|| encode_ndjson_line(&exact));
    let encoded = res.expect("exact MAX_NDJSON_FRAME_BYTES frame must encode");
    assert_eq!(encoded.len(), MAX_NDJSON_FRAME_BYTES + 1);
    assert_eq!(encoded.last(), Some(&b'\n'));
    assert!(
        max_single <= MAX_NDJSON_FRAME_BYTES + 1,
        "accepted frame requested allocation past limit + newline: {max_single} > {}",
        MAX_NDJSON_FRAME_BYTES + 1
    );
}

#[test]
fn encode_ndjson_line_overflow_stops_before_allocating_past_bound() {
    let chunk = "b".repeat(1024);
    let chunks: Vec<&str> = vec![chunk.as_str(); 32_768];
    let oversized = ClientFrame::McpResponse {
        id: "over-1".into(),
        status: 200,
        body: json!({
            "jsonrpc": "2.0",
            "id": 1,
            "result": { "items": chunks }
        }),
    };

    let (res, _total, max_single) =
        allocations::allocated_with_max(|| encode_ndjson_line(&oversized));
    let err = res.unwrap_err();
    assert!(
        matches!(err, HarnessError::InvalidInput(_)),
        "expected InvalidInput on oversized frame, got: {err}"
    );
    assert!(
        max_single <= MAX_NDJSON_FRAME_BYTES + 1,
        "oversized frame requested allocation past limit + newline: {max_single} > {}",
        MAX_NDJSON_FRAME_BYTES + 1
    );
}
