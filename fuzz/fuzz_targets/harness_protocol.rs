#![no_main]

use libfuzzer_sys::fuzz_target;
use symbiotic_gateway::cli::{
    drivers::{agy_acp, agy_print, claude, codex},
    mcp_relay::decode_mcp_body,
};
use symbiotic_harness::{
    WorkerMcpServer, WorkspaceJail,
    ndjson::parse_chunks_with_limit,
    protocol::{ClientFrame, MAX_NDJSON_FRAME_BYTES, ServerFrame},
};

thread_local! {
    static HARNESS_ENV: (
        tokio::runtime::Runtime,
        tempfile::TempDir,
        WorkspaceJail,
        WorkerMcpServer,
    ) = {
        let rt = tokio::runtime::Builder::new_current_thread()
            .enable_all()
            .build()
            .expect("build fuzz tokio runtime");
        let dir = tempfile::tempdir().expect("create harness fuzz root");
        std::fs::write(dir.path().join("seed.txt"), "seed\n").expect("seed fuzz file");
        let jail = WorkspaceJail::new(dir.path()).expect("init workspace jail");
        let srv = WorkerMcpServer::new(jail.clone());
        (rt, dir, jail, srv)
    };
}

fuzz_target!(|data: &[u8]| {
    let _ = decode_mcp_body(data);

    let mid = data.len() / 2;
    if let Ok(lines) = parse_chunks_with_limit(&[&data[..mid], &data[mid..]], MAX_NDJSON_FRAME_BYTES)
    {
        for line in lines {
            if let Ok(ClientFrame::Invoke(req)) = serde_json::from_str::<ClientFrame>(&line) {
                let _ = req.validate();
            }
            let _ = serde_json::from_str::<ServerFrame>(&line);
        }
    }

    if let Ok(text) = std::str::from_utf8(data) {
        if let Ok(ClientFrame::Invoke(req)) = serde_json::from_str::<ClientFrame>(text) {
            let _ = req.validate();
        }
        let _ = serde_json::from_str::<ServerFrame>(text);
        let _ = agy_print::parse_stream_line(text);
        let _ = claude::parse_stream_line(text);
        let _ = codex::parse_stream_line(text);

        HARNESS_ENV.with(|(rt, dir, jail, srv)| {
            let _ = jail.resolve_existing(text);
            let _ = jail.resolve_for_write(text);

            if let Ok(val) = serde_json::from_str::<serde_json::Value>(text) {
                let _ = agy_acp::parse_acp_usage(&val);
                let _ = agy_acp::evaluate_permission("call_mcp_tool", &val, dir.path());
                let _ = agy_acp::evaluate_permission("read_file", &val, dir.path());
                let is_mutating_tool = val
                    .get("params")
                    .and_then(|p| p.get("name"))
                    .and_then(|n| n.as_str())
                    .is_some_and(|n| matches!(n, "write_file" | "edit_file"));
                if is_mutating_tool {
                    if let Ok(tmp) = tempfile::tempdir()
                        && let Ok(tmp_jail) = WorkspaceJail::new(tmp.path())
                    {
                        let tmp_srv = WorkerMcpServer::new(tmp_jail);
                        let _ = rt.block_on(tmp_srv.handle_rpc(&val));
                    }
                } else {
                    let _ = rt.block_on(srv.handle_rpc(&val));
                }
            }
        });
    }
});
