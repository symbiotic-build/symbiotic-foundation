#[path = "../../test-support/request_allocations.rs"]
mod allocations;

use serde_json::json;
use symbiotic_harness::protocol::{ClientFrame, MAX_NDJSON_FRAME_BYTES};
use symbiotic_harness::{HarnessError, encode_ndjson_line};

#[test]
fn encode_ndjson_line_accepted_limit_stays_within_frame_plus_newline_bound() {
    // Fill payload capacity via many short serialized fragments so capacity doubles
    // (64 -> ... -> 8 MiB -> 16 MiB) and lands exactly on MAX_NDJSON_FRAME_BYTES
    // with zero spare capacity before push_newline() writes `\n`.
    let chunk = "abcd";
    let base = ClientFrame::McpResponse {
        id: "exact-1".into(),
        status: 200,
        body: json!({
            "jsonrpc": "2.0",
            "id": 1,
            "result": { "items": vec![chunk; 2_000_000], "pad": "" }
        }),
    };
    let base_len = encode_ndjson_line(&base).unwrap().len() - 1;
    assert!(
        base_len < MAX_NDJSON_FRAME_BYTES,
        "base_len={base_len} unexpectedly exceeded frame limit"
    );
    let rem = MAX_NDJSON_FRAME_BYTES - base_len;
    let exact = ClientFrame::McpResponse {
        id: "exact-1".into(),
        status: 200,
        body: json!({
            "jsonrpc": "2.0",
            "id": 1,
            "result": { "items": vec![chunk; 2_000_000], "pad": "x".repeat(rem) }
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
