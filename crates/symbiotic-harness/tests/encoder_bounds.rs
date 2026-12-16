use serde_json::json;
use std::alloc::{GlobalAlloc, Layout, System};
use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
use symbiotic_harness::protocol::{ClientFrame, MAX_NDJSON_FRAME_BYTES};
use symbiotic_harness::{HarnessError, encode_ndjson_line};

struct TrackingAlloc;

static TRACKING: AtomicBool = AtomicBool::new(false);
static LIVE_BYTES: AtomicUsize = AtomicUsize::new(0);
static PEAK_BYTES: AtomicUsize = AtomicUsize::new(0);
static MAX_SINGLE_ALLOC: AtomicUsize = AtomicUsize::new(0);

#[global_allocator]
static GLOBAL: TrackingAlloc = TrackingAlloc;

fn record_single(size: usize) {
    MAX_SINGLE_ALLOC.fetch_max(size, Ordering::Relaxed);
}

fn add_live(delta: usize) {
    let now = LIVE_BYTES.fetch_add(delta, Ordering::Relaxed) + delta;
    PEAK_BYTES.fetch_max(now, Ordering::Relaxed);
}

fn sub_live(delta: usize) {
    let mut cur = LIVE_BYTES.load(Ordering::Relaxed);
    loop {
        let next = cur.saturating_sub(delta);
        match LIVE_BYTES.compare_exchange_weak(cur, next, Ordering::Relaxed, Ordering::Relaxed) {
            Ok(_) => break,
            Err(observed) => cur = observed,
        }
    }
}

unsafe impl GlobalAlloc for TrackingAlloc {
    unsafe fn alloc(&self, layout: Layout) -> *mut u8 {
        let ptr = unsafe { System.alloc(layout) };
        if !ptr.is_null() && TRACKING.load(Ordering::Relaxed) {
            record_single(layout.size());
            add_live(layout.size());
        }
        ptr
    }

    unsafe fn dealloc(&self, ptr: *mut u8, layout: Layout) {
        if TRACKING.load(Ordering::Relaxed) {
            sub_live(layout.size());
        }
        unsafe { System.dealloc(ptr, layout) };
    }

    unsafe fn realloc(&self, ptr: *mut u8, old_layout: Layout, new_size: usize) -> *mut u8 {
        let new_ptr = unsafe { System.realloc(ptr, old_layout, new_size) };
        if !new_ptr.is_null() && TRACKING.load(Ordering::Relaxed) {
            record_single(new_size);
            if new_size >= old_layout.size() {
                add_live(new_size - old_layout.size());
            } else {
                sub_live(old_layout.size() - new_size);
            }
        }
        new_ptr
    }
}

fn measure_allocations<T>(f: impl FnOnce() -> T) -> (T, usize, usize) {
    LIVE_BYTES.store(0, Ordering::SeqCst);
    PEAK_BYTES.store(0, Ordering::SeqCst);
    MAX_SINGLE_ALLOC.store(0, Ordering::SeqCst);
    TRACKING.store(true, Ordering::SeqCst);
    let out = f();
    TRACKING.store(false, Ordering::SeqCst);
    (
        out,
        PEAK_BYTES.load(Ordering::SeqCst),
        MAX_SINGLE_ALLOC.load(Ordering::SeqCst),
    )
}

#[test]
fn encode_ndjson_line_bounds_allocations_on_accepted_limit_and_overflow() {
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
    let exact = ClientFrame::McpResponse {
        id: "exact-1".into(),
        status: 200,
        body: json!({
            "jsonrpc": "2.0",
            "id": 1,
            "result": { "text": "a".repeat(MAX_NDJSON_FRAME_BYTES - base_len) }
        }),
    };
    let (exact_res, exact_peak, exact_max_alloc) =
        measure_allocations(|| encode_ndjson_line(&exact));
    let encoded = exact_res.expect("exact MAX_NDJSON_FRAME_BYTES frame must encode");
    assert_eq!(encoded.len(), MAX_NDJSON_FRAME_BYTES + 1);
    assert_eq!(encoded.last(), Some(&b'\n'));
    assert!(
        exact_max_alloc <= MAX_NDJSON_FRAME_BYTES + 1,
        "accepted frame allocated past limit + newline: {exact_max_alloc} > {}",
        MAX_NDJSON_FRAME_BYTES + 1
    );
    assert!(
        exact_peak <= MAX_NDJSON_FRAME_BYTES + 64 * 1024,
        "accepted frame peak live allocation exceeded bound: {exact_peak}"
    );
    drop(encoded);
    drop(exact);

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
    let (over_res, over_peak, over_max_alloc) =
        measure_allocations(|| encode_ndjson_line(&oversized));
    let err = over_res.unwrap_err();
    assert!(
        matches!(err, HarnessError::InvalidInput(_)),
        "expected InvalidInput on oversized frame, got: {err}"
    );
    assert!(
        over_max_alloc <= MAX_NDJSON_FRAME_BYTES + 1,
        "oversized frame allocated past limit + newline before rejecting: {over_max_alloc} > {}",
        MAX_NDJSON_FRAME_BYTES + 1
    );
    assert!(
        over_peak <= MAX_NDJSON_FRAME_BYTES + 64 * 1024,
        "oversized frame peak live allocation exceeded bound before rejecting: {over_peak}"
    );
}
