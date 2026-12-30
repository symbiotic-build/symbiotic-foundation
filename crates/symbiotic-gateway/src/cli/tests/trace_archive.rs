//! End-to-end CLI harness trace capture verification over real Unix sockets.
use super::*;
use crate::trace_archive::{
    DEFAULT_MAX_ENTRY_BYTES, DEFAULT_MAX_LOCAL_BYTES, DEFAULT_MAX_PACK_BYTES, TraceArchive,
    TraceArchiveConfig, TraceTransport,
};

const CLI_SECRET: &str = "synthetic-cli-secret-token-999";

fn setup_cli_archive(dir: &Path) -> (PathBuf, PathBuf, Gateway) {
    let key_file = dir.join("api.key");
    fs::write(&key_file, CLI_SECRET).unwrap();
    fs::set_permissions(&key_file, fs::Permissions::from_mode(0o600)).unwrap();
    let fake_cli = dir.join("fake-claude.sh");
    fs::write(
        &fake_cli,
        format!(
            "#!/bin/sh\ncat >/dev/null\n\
             printf '%s\\r\\n' '{{\"type\":\"assistant\",\"message\":{{\"content\":[{{\"type\":\"thinking\",\"thinking\":\"internal reasoning step\"}},{{\"type\":\"text\",\"text\":\"answer with {CLI_SECRET}\"}}]}}}}'\n\
             printf '%s' '{{\"type\":\"result\",\"subtype\":\"success\",\"result\":\"answer with {CLI_SECRET}\",\"num_turns\":1}}'\n\
             printf 'stderr diag %s\\n' '{CLI_SECRET}' >&2\n"
        ),
    )
    .unwrap();
    make_program(&fake_cli);
    let sock = dir.join("harness.sock");
    let archive_dir = dir.join("trace-archive");
    let mut acc = test_account("claude-trace", DriverKind::Claude);
    acc.family = "claude".into();
    acc.api_key_file = Some(key_file);
    use_binary(&mut acc, fake_cli);
    let mut cfg = base_gateway_config(
        dir,
        CliConfig {
            max_queue_wait_seconds: 0,
            socket_path: sock.clone(),
            group_readable: false,
            peer_uid: None,
            max_connections: 8,
            runtime_root: dir.join("runtime"),
            egress_proxy: None,
            accounts: vec![acc],
        },
    );
    cfg.trace_archive = Some(TraceArchiveConfig {
        dir: archive_dir.clone(),
        group_readable: true,
        max_entry_bytes: DEFAULT_MAX_ENTRY_BYTES,
        max_pack_bytes: DEFAULT_MAX_PACK_BYTES,
        max_local_bytes: DEFAULT_MAX_LOCAL_BYTES,
    });
    (sock, archive_dir, Gateway::open(cfg).unwrap())
}

#[tokio::test]
async fn cli_trace_archive_captures_raw_stdout_stderr_scrubbing_and_refusals() {
    let dir = tempfile::tempdir().unwrap();
    let ws = dir.path().join("ws");
    fs::create_dir_all(&ws).unwrap();
    let (sock, archive_dir, gateway) = setup_cli_archive(dir.path());
    let listener = bind(&gateway).unwrap().unwrap();
    let (stop, mut stop_rx) = tokio::sync::watch::channel(false);
    let task = tokio::spawn(async move {
        serve_until(
            gateway,
            listener,
            async move {
                while !*stop_rx.borrow() && stop_rx.changed().await.is_ok() {}
                Ok(())
            },
            false,
        )
        .await
    });
    let res = HarnessClient::invoke(
        &sock,
        &ws,
        Some("job-ok"),
        test_invoke("claude", Mode::Stateless),
    )
    .await
    .unwrap();
    assert_eq!(res.status, "success");
    assert!(
        HarnessClient::invoke(
            &sock,
            &ws,
            Some("job-bad"),
            test_invoke("unknown", Mode::Stateless)
        )
        .await
        .is_err()
    );
    let _ = stop.send(true);
    task.await.unwrap().unwrap();
    let conn = rusqlite::Connection::open(archive_dir.join("index.sqlite")).unwrap();
    let mut stmt = conn
        .prepare("SELECT request_id FROM traces ORDER BY seq ASC")
        .unwrap();
    let ids: Vec<String> = stmt
        .query_map([], |r| r.get(0))
        .unwrap()
        .map(Result::unwrap)
        .collect();
    assert_eq!(ids.len(), 2);
    let ok = TraceArchive::read_by_request_id(&archive_dir, &ids[0])
        .unwrap()
        .unwrap();
    assert_eq!((ok.status, ok.outcome.as_str()), (200, "success"));
    assert!(matches!(
        ok.transport,
        TraceTransport::CliHarness {
            driver: Some(DriverKind::Claude),
            ..
        }
    ));
    assert!(!ok.response_body.contains(CLI_SECRET));
    let raw_stdout = ok
        .events
        .iter()
        .find(|e| e["type"] == "raw_stdout")
        .and_then(|e| e["text"].as_str())
        .expect("raw_stdout event");
    let expected_raw = concat!(
        "{\"type\":\"assistant\",\"message\":{\"content\":[{\"type\":\"thinking\",\"thinking\":\"internal reasoning step\"},{\"type\":\"text\",\"text\":\"answer with [REDACTED]\"}]}}\r\n",
        "{\"type\":\"result\",\"subtype\":\"success\",\"result\":\"answer with [REDACTED]\",\"num_turns\":1}"
    );
    assert_eq!(raw_stdout, expected_raw);
    assert!(
        !serde_json::to_string(&ok.events)
            .unwrap()
            .contains(CLI_SECRET)
    );
    let stderr = ok.error_body.as_deref().unwrap_or_default();
    assert!(stderr.contains("stderr diag") && !stderr.contains(CLI_SECRET));
    let refused = TraceArchive::read_by_request_id(&archive_dir, &ids[1])
        .unwrap()
        .unwrap();
    assert!(refused.status != 200 && refused.error_body.as_deref().is_some_and(|e| !e.is_empty()));
}
