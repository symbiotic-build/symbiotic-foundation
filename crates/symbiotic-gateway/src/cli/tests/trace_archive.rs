//! End-to-end CLI harness trace capture verification over real Unix sockets.

use super::*;
use crate::trace_archive::{
    DEFAULT_MAX_ENTRY_BYTES, DEFAULT_MAX_LOCAL_BYTES, DEFAULT_MAX_PACK_BYTES, TraceArchive,
    TraceArchiveConfig, TraceTransport,
};

const CLI_SECRET: &str = "synthetic-cli-secret-token-999";

struct CliTraceFixture {
    _dir: tempfile::TempDir,
    ws: PathBuf,
    sock: PathBuf,
    archive_dir: PathBuf,
    stop: tokio::sync::watch::Sender<bool>,
    task: tokio::task::JoinHandle<Result<(), GatewayError>>,
}

fn start_cli_trace_server() -> CliTraceFixture {
    let dir = tempfile::tempdir().unwrap();
    let ws = dir.path().join("ws");
    fs::create_dir_all(&ws).unwrap();
    let key_file = dir.path().join("api.key");
    fs::write(&key_file, CLI_SECRET).unwrap();
    fs::set_permissions(&key_file, fs::Permissions::from_mode(0o600)).unwrap();

    let fake_cli = dir.path().join("fake-claude.sh");
    fs::write(
        &fake_cli,
        format!(
            "#!/bin/sh\ncat >/dev/null\n\
             printf '%s\\n' '{{\"type\":\"assistant\",\"message\":{{\"content\":[{{\"type\":\"thinking\",\"thinking\":\"internal reasoning step\"}},{{\"type\":\"text\",\"text\":\"answer with {CLI_SECRET}\"}}]}}}}'\n\
             printf '%s\\n' '{{\"type\":\"result\",\"subtype\":\"success\",\"result\":\"answer with {CLI_SECRET}\",\"num_turns\":1}}'\n\
             printf 'stderr diag %s\\n' '{CLI_SECRET}' >&2\n"
        ),
    )
    .unwrap();
    make_program(&fake_cli);

    let sock = dir.path().join("harness.sock");
    let archive_dir = dir.path().join("trace-archive");
    let mut acc = test_account("claude-trace", DriverKind::Claude);
    acc.family = "claude".into();
    acc.api_key_file = Some(key_file);
    use_binary(&mut acc, fake_cli);
    let mut cfg = base_gateway_config(
        dir.path(),
        CliConfig {
            max_queue_wait_seconds: 0,
            socket_path: sock.clone(),
            group_readable: false,
            peer_uid: None,
            max_connections: 8,
            runtime_root: dir.path().join("runtime"),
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
    let gateway = Gateway::open(cfg).unwrap();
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
    CliTraceFixture {
        _dir: dir,
        ws,
        sock,
        archive_dir,
        stop,
        task,
    }
}

#[tokio::test]
async fn cli_trace_archive_captures_raw_stdout_stderr_scrubbing_and_refusals() {
    let f = start_cli_trace_server();
    let res = HarnessClient::invoke(
        &f.sock,
        &f.ws,
        Some("job-cli-trace-ok"),
        test_invoke("claude", Mode::Stateless),
    )
    .await
    .unwrap();
    assert_eq!(res.status, "success");
    assert!(
        HarnessClient::invoke(
            &f.sock,
            &f.ws,
            Some("job-cli-trace-refused"),
            test_invoke("unknown-family", Mode::Stateless),
        )
        .await
        .is_err()
    );
    let _ = f.stop.send(true);
    f.task.await.unwrap().unwrap();

    let conn = rusqlite::Connection::open(f.archive_dir.join("index.sqlite")).unwrap();
    let mut stmt = conn
        .prepare("SELECT request_id FROM traces ORDER BY seq ASC")
        .unwrap();
    let ids: Vec<String> = stmt
        .query_map([], |r| r.get(0))
        .unwrap()
        .map(Result::unwrap)
        .collect();
    assert_eq!(ids.len(), 2);

    let ok = TraceArchive::read_by_request_id(&f.archive_dir, &ids[0])
        .unwrap()
        .expect("ok trace");
    assert_eq!((ok.status, ok.outcome.as_str()), (200, "success"));
    assert!(matches!(
        ok.transport,
        TraceTransport::CliHarness {
            driver: Some(DriverKind::Claude),
            ..
        }
    ));
    assert!(!ok.response_body.contains(CLI_SECRET));
    let events_json = serde_json::to_string(&ok.events).unwrap();
    assert!(!events_json.contains(CLI_SECRET));
    assert!(events_json.contains("raw_stdout") && events_json.contains("internal reasoning step"));
    let stderr = ok.error_body.as_deref().unwrap_or_default();
    assert!(stderr.contains("stderr diag") && !stderr.contains(CLI_SECRET));

    let refused = TraceArchive::read_by_request_id(&f.archive_dir, &ids[1])
        .unwrap()
        .expect("refused trace");
    assert_ne!(refused.status, 200);
    assert!(refused.error_body.as_deref().is_some_and(|e| !e.is_empty()));
}
