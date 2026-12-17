#[path = "../../test-support/request_allocations.rs"]
mod allocations;

use serde_json::json;
use symbiotic_harness::protocol::{ClientFrame, MAX_NDJSON_FRAME_BYTES};
use symbiotic_harness::{HarnessError, WorkerMcpServer, WorkspaceJail, encode_ndjson_line};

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

#[test]
fn search_files_oversized_reply_stays_within_allocation_bound() {
    let dir = tempfile::tempdir().unwrap();
    let line_payload = format!("needle {}\n", "x".repeat(1_950_000));
    // 24 files (~46.8 MiB total) would grow past a 32 MiB output/join allocation without incremental capping.
    for i in 0..24 {
        std::fs::write(dir.path().join(format!("big-{i:02}.txt")), &line_payload).unwrap();
    }
    let srv = WorkerMcpServer::new(WorkspaceJail::new(dir.path()).unwrap());
    let req = json!({
        "jsonrpc": "2.0",
        "id": 92,
        "method": "tools/call",
        "params": { "name": "search_files", "arguments": { "pattern": "needle" } }
    });
    let rt = tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .build()
        .unwrap();

    let ((status, body), total_alloc, max_single) =
        allocations::allocated_with_max(|| rt.block_on(srv.handle_rpc(&req)));

    assert_eq!(status, 200);
    assert_eq!(
        body,
        json!({
            "jsonrpc": "2.0",
            "id": 92,
            "error": { "code": -32000, "message": "tool_response_too_large" }
        })
    );
    assert!(
        max_single <= MAX_NDJSON_FRAME_BYTES,
        "search_files single allocation exceeded frame limit: {max_single} > {MAX_NDJSON_FRAME_BYTES}"
    );
    assert!(
        total_alloc < 80_000_000,
        "search_files retained/allocated too many bytes instead of stopping early: total_alloc={total_alloc}"
    );
}

#[test]
fn list_dir_oversized_directory_stops_within_allocation_bound() {
    let dir = tempfile::tempdir().unwrap();
    let prefix = "\x01".repeat(200);
    // 14,500 files with 6x-escaped control-byte names exceed MAX_SEARCH_ENCODED_BYTES (~17.5 MiB escaped).
    for i in 0..14_500 {
        std::fs::write(dir.path().join(format!("{prefix}{i:05}")), b"").unwrap();
    }
    let srv = WorkerMcpServer::new(WorkspaceJail::new(dir.path()).unwrap());
    let req = json!({
        "jsonrpc": "2.0",
        "id": 93,
        "method": "tools/call",
        "params": { "name": "list_dir", "arguments": {} }
    });
    let rt = tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .build()
        .unwrap();

    let ((status, body), total_alloc, max_single) =
        allocations::allocated_with_max(|| rt.block_on(srv.handle_rpc(&req)));

    assert_eq!(status, 200);
    assert_eq!(
        body,
        json!({
            "jsonrpc": "2.0",
            "id": 93,
            "error": { "code": -32000, "message": "tool_response_too_large" }
        })
    );
    assert!(
        max_single <= MAX_NDJSON_FRAME_BYTES,
        "list_dir single allocation exceeded frame limit: {max_single} > {MAX_NDJSON_FRAME_BYTES}"
    );
    assert!(
        total_alloc < 80_000_000,
        "list_dir allocated too many bytes instead of stopping early: total_alloc={total_alloc}"
    );
}
