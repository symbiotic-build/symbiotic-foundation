#![no_main]

use libfuzzer_sys::fuzz_target;
use symbiotic_harness::{
    WorkspaceJail,
    ndjson::parse_chunks_with_limit,
    protocol::{ClientFrame, MAX_NDJSON_FRAME_BYTES, ServerFrame},
};

thread_local! {
    static JAIL: (tempfile::TempDir, WorkspaceJail) = {
        let dir = tempfile::tempdir().expect("create harness fuzz root");
        std::fs::write(dir.path().join("seed.txt"), "seed\n").expect("seed fuzz file");
        let jail = WorkspaceJail::new(dir.path()).expect("init workspace jail");
        (dir, jail)
    };
}

fuzz_target!(|data: &[u8]| {
    if let Ok(text) = std::str::from_utf8(data) {
        if let Ok(ClientFrame::Invoke(req)) = serde_json::from_str::<ClientFrame>(text) {
            let _ = req.validate();
        }
        let _ = serde_json::from_str::<ServerFrame>(text);
        JAIL.with(|(_, jail)| {
            let _ = jail.resolve_existing(text);
            let _ = jail.resolve_for_write(text);
        });
    }

    let mid = data.len() / 2;
    let _ = parse_chunks_with_limit(&[&data[..mid], &data[mid..]], MAX_NDJSON_FRAME_BYTES);
});
