#![cfg(unix)]

use std::{fs, os::unix::fs::PermissionsExt, process::Command};

#[test]
fn gateway_quota_command_runs_default_path_binary_override_and_rejects_extra_args() {
    let dir = tempfile::tempdir().unwrap();
    let bin_dir = dir.path().join("bin");
    fs::create_dir_all(&bin_dir).unwrap();

    let default_agy = bin_dir.join("agy");
    fs::write(
        &default_agy,
        "#!/bin/sh\nif [ \"$#\" -eq 2 ] && [ \"$1\" = \"usage\" ] && [ \"$2\" = \"--json\" ]; then\n  printf '{\"source\":\"path-default\",\"buckets\":[]}\\n'\n  exit 0\nfi\nexit 1\n",
    )
    .unwrap();
    fs::set_permissions(&default_agy, fs::Permissions::from_mode(0o755)).unwrap();

    let override_agy = dir.path().join("custom-agy.sh");
    fs::write(
        &override_agy,
        "#!/bin/sh\nif [ \"$#\" -eq 2 ] && [ \"$1\" = \"usage\" ] && [ \"$2\" = \"--json\" ]; then\n  printf '{\"source\":\"override-flag\",\"buckets\":[{\"id\":\"b1\",\"remaining\":80},{\"id\":\"b2\",\"remaining\":25}]}\\n'\n  exit 0\nfi\nexit 1\n",
    )
    .unwrap();
    fs::set_permissions(&override_agy, fs::Permissions::from_mode(0o755)).unwrap();

    let exe = env!("CARGO_BIN_EXE_symbiotic-gateway");
    let orig_path = std::env::var_os("PATH").unwrap_or_default();
    let mut joined_path = std::ffi::OsString::from(&bin_dir);
    if !orig_path.is_empty() {
        joined_path.push(":");
        joined_path.push(orig_path);
    }

    let default_out = Command::new(exe)
        .arg("quota")
        .env("PATH", &joined_path)
        .output()
        .unwrap();
    assert!(
        default_out.status.success(),
        "default PATH quota failed: {}",
        String::from_utf8_lossy(&default_out.stderr)
    );
    let default_json: serde_json::Value = serde_json::from_slice(&default_out.stdout).unwrap();
    assert_eq!(
        default_json,
        serde_json::json!({"source": "path-default", "buckets": []})
    );

    let override_out = Command::new(exe)
        .arg("quota")
        .arg("--binary")
        .arg(&override_agy)
        .output()
        .unwrap();
    assert!(
        override_out.status.success(),
        "override --binary quota failed: {}",
        String::from_utf8_lossy(&override_out.stderr)
    );
    let override_json: serde_json::Value = serde_json::from_slice(&override_out.stdout).unwrap();
    assert_eq!(
        override_json,
        serde_json::json!({
            "source": "override-flag",
            "buckets": [
                {"id": "b1", "remaining": 80},
                {"id": "b2", "remaining": 25}
            ]
        })
    );

    let bad_out = Command::new(exe)
        .args(["quota", "--binary", override_agy.to_str().unwrap(), "extra"])
        .output()
        .unwrap();
    assert!(!bad_out.status.success());
    let stderr = String::from_utf8_lossy(&bad_out.stderr);
    assert!(
        stderr.contains("invalid egress request"),
        "expected InvalidRequest diagnostic on stderr, got: {stderr}"
    );

    let non_utf8 = <std::ffi::OsStr as std::os::unix::ffi::OsStrExt>::from_bytes(b"\xff");
    let non_utf8_out = Command::new(exe)
        .arg("quota")
        .arg(non_utf8)
        .env("PATH", &joined_path)
        .output()
        .unwrap();
    assert!(
        !non_utf8_out.status.success(),
        "unexpected non-UTF-8 quota argument must fail instead of falling back to default binary"
    );
    let non_utf8_stderr = String::from_utf8_lossy(&non_utf8_out.stderr);
    assert!(
        non_utf8_stderr.contains("invalid egress request"),
        "expected InvalidRequest diagnostic on non-UTF-8 arg, got: {non_utf8_stderr}"
    );
}
