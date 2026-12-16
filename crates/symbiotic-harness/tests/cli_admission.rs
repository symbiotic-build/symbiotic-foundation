use std::{fs::File, io::Write, process::Command};
use symbiotic_harness::protocol::{MAX_NDJSON_FRAME_BYTES, MAX_PROMPT_BYTES};

#[test]
fn harness_binary_rejects_oversized_files_and_null_schema_before_socket_connect() {
    let dir = tempfile::tempdir().unwrap();
    let missing_sock = dir.path().join("does-not-exist.sock");
    let ws = dir.path().join("ws");
    std::fs::create_dir_all(&ws).unwrap();
    let bin = env!("CARGO_BIN_EXE_symbiotic-harness");

    // 1. Oversized --prompt-file (> 4 MiB) is rejected at file admission before socket connect.
    let huge_prompt = dir.path().join("huge_prompt.txt");
    {
        let mut f = File::create(&huge_prompt).unwrap();
        let chunk = vec![b'b'; 65536];
        for _ in 0..=((MAX_PROMPT_BYTES / chunk.len()) + 1) {
            f.write_all(&chunk).unwrap();
        }
    }
    let out_prompt = Command::new(bin)
        .args([
            "run",
            "--socket",
            missing_sock.to_str().unwrap(),
            "--workspace",
            ws.to_str().unwrap(),
            "--family",
            "claude",
            "--prompt-file",
            huge_prompt.to_str().unwrap(),
        ])
        .output()
        .unwrap();
    assert!(!out_prompt.status.success());
    let stderr_prompt = String::from_utf8_lossy(&out_prompt.stderr);
    assert!(
        stderr_prompt.contains("prompt exceeds 4 MiB limit"),
        "expected prompt size diagnostic before socket connect, got: {stderr_prompt}"
    );

    // 2. Oversized --json-schema (> 16 MiB) is rejected at file admission before socket connect.
    let huge_schema = dir.path().join("huge_schema.json");
    {
        let mut f = File::create(&huge_schema).unwrap();
        let chunk = vec![b' '; 65536];
        for _ in 0..=((MAX_NDJSON_FRAME_BYTES / chunk.len()) + 1) {
            f.write_all(&chunk).unwrap();
        }
    }
    let out_schema = Command::new(bin)
        .args([
            "run",
            "--socket",
            missing_sock.to_str().unwrap(),
            "--workspace",
            ws.to_str().unwrap(),
            "--family",
            "claude",
            "--prompt",
            "ok",
            "--json-schema",
            huge_schema.to_str().unwrap(),
        ])
        .output()
        .unwrap();
    assert!(!out_schema.status.success());
    let stderr_schema = String::from_utf8_lossy(&out_schema.stderr);
    assert!(
        stderr_schema.contains("json_schema file exceeds 16 MiB limit"),
        "expected schema size diagnostic before socket connect, got: {stderr_schema}"
    );

    // 3. Explicit JSON null in --json-schema is rejected rather than silently omitted.
    let null_schema = dir.path().join("null_schema.json");
    std::fs::write(&null_schema, "null\n").unwrap();
    let out_null = Command::new(bin)
        .args([
            "run",
            "--socket",
            missing_sock.to_str().unwrap(),
            "--workspace",
            ws.to_str().unwrap(),
            "--family",
            "claude",
            "--prompt",
            "ok",
            "--json-schema",
            null_schema.to_str().unwrap(),
        ])
        .output()
        .unwrap();
    assert!(!out_null.status.success());
    let stderr_null = String::from_utf8_lossy(&out_null.stderr);
    assert!(
        stderr_null.contains("json_schema must not be null"),
        "expected null-schema rejection before socket connect, got: {stderr_null}"
    );
}
