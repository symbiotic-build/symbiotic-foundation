#![no_main]

use libfuzzer_sys::fuzz_target;
use std::cell::RefCell;
use symbiotic_core_service::{PeerRole, Store, dispatch_for_role};

thread_local! {
    static CORE_STORE: RefCell<(tempfile::TempDir, Store)> = {
        let dir = tempfile::tempdir().expect("create core_dispatch fuzz root");
        let store = Store::open(dir.path()).expect("open core_dispatch fuzz store");
        RefCell::new((dir, store))
    };
}

fuzz_target!(|data: &[u8]| {
    let Ok(line) = std::str::from_utf8(data) else {
        return;
    };
    CORE_STORE.with(|cell| {
        let mut guard = cell.borrow_mut();
        let _ = dispatch_for_role(&mut guard.1, line, PeerRole::Gateway);
        let _ = dispatch_for_role(&mut guard.1, line, PeerRole::Reader);
        let _ = dispatch_for_role(&mut guard.1, line, PeerRole::Owner);
    });
});
