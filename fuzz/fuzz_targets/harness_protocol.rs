#![no_main]

use libfuzzer_sys::fuzz_target;
use symbiotic_gateway::cli::{
    drivers::{agy_acp, agy_print, claude, codex},
    egress_bridge::{parse_connect_head, parse_unix_proxy_url},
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
    let _ = parse_connect_head(data, "Basic dGVzdDp0b2tlbg==", Some("cli-agy"));
    let mcp_val = decode_mcp_body(data).ok().flatten();

    let mid = data.len() / 2;
    if let Ok(lines) =
        parse_chunks_with_limit(&[&data[..mid], &data[mid..]], MAX_NDJSON_FRAME_BYTES)
    {
        for line in lines {
            if let Ok(ClientFrame::Invoke(req)) = serde_json::from_str::<ClientFrame>(&line) {
                let _ = req.validate();
            }
            let _ = serde_json::from_str::<ServerFrame>(&line);
        }
    }

    if let Ok(text) = std::str::from_utf8(data) {
        let _ = parse_unix_proxy_url(text);
        let _ = agy_print::parse_stream_line(text);
        let _ = claude::parse_stream_line(text);
        let _ = codex::parse_stream_line(text);

        HARNESS_ENV.with(|(rt, dir, jail, srv)| {
            let _ = jail.resolve_existing(text);
            let _ = jail.resolve_for_write(text);
            let _ = agy_acp::decode_acp_line(text, 1, dir.path());

            if let Some(ref val) = mcp_val {
                let tool_name = val
                    .get("method")
                    .and_then(|m| m.as_str())
                    .filter(|m| *m == "tools/call")
                    .and_then(|_| val.get("params"))
                    .and_then(|p| p.get("name"))
                    .and_then(|n| n.as_str());
                match tool_name {
                    Some("run_command") => {
                        let args = val
                            .get("params")
                            .and_then(|p| p.get("arguments"))
                            .unwrap_or(&serde_json::Value::Null);
                        let _ = symbiotic_harness::parse_run_command_args(args);
                    }
                    Some("write_file" | "edit_file") => {
                        if let Ok(tmp) = tempfile::tempdir() {
                            let _ = std::fs::write(
                                tmp.path().join("seed.txt"),
                                "seed line one\nseed line two\n",
                            );
                            if let Ok(tmp_jail) = WorkspaceJail::new(tmp.path()) {
                                let tmp_srv = WorkerMcpServer::new(tmp_jail);
                                let _ = rt.block_on(tmp_srv.handle_rpc(val));
                            }
                        }
                    }
                    _ => {
                        let _ = rt.block_on(srv.handle_rpc(val));
                    }
                }
            }
        });
    }
});
