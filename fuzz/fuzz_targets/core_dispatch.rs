#![no_main]
use libfuzzer_sys::fuzz_target;
use std::sync::OnceLock;
use symbiotic_core_service::{Store, dispatch_for_peer};

static TEMP_DIR: OnceLock<tempfile::TempDir> = OnceLock::new();

fuzz_target!(|data: &[u8]| {
    let Ok(line) = std::str::from_utf8(data) else {
        return;
    };
    let dir = TEMP_DIR.get_or_init(|| tempfile::tempdir().expect("tempdir"));
    if let Ok(mut store) = Store::open(dir.path()) {
        let _ = dispatch_for_peer(&mut store, line, false);
        let _ = dispatch_for_peer(&mut store, line, true);
    }
});
