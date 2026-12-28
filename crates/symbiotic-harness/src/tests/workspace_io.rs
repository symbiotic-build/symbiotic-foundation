use super::*;
use std::fs::OpenOptions;

#[tokio::test]
async fn write_and_edit_file_replace_atomically_and_preserve_permissions() {
    #[cfg(unix)]
    use std::os::unix::fs::{MetadataExt, PermissionsExt};

    let dir = tempfile::tempdir().unwrap();
    let target = dir.path().join("target.sh");
    fs::write(&target, "v1\n").unwrap();
    #[cfg(unix)]
    fs::set_permissions(&target, fs::Permissions::from_mode(0o755)).unwrap();

    let srv = WorkerMcpServer::new(WorkspaceJail::new(dir.path()).unwrap());

    #[cfg(unix)]
    let ino_before = fs::metadata(&target).unwrap().ino();

    let (_, edit_resp) = srv
        .handle_rpc(&json!({
            "jsonrpc": "2.0",
            "id": 1,
            "method": "tools/call",
            "params": {
                "name": "edit_file",
                "arguments": { "path": "target.sh", "target": "v1", "replacement": "v2" }
            }
        }))
        .await;
    assert_eq!(edit_resp["result"]["isError"], json!(false), "{edit_resp}");
    assert_eq!(fs::read_to_string(&target).unwrap(), "v2\n");
    #[cfg(unix)]
    {
        let meta_after_edit = fs::metadata(&target).unwrap();
        assert_eq!(meta_after_edit.permissions().mode() & 0o777, 0o755);
        assert_ne!(
            meta_after_edit.ino(),
            ino_before,
            "edit_file must replace via rename (new inode), not in-place truncate"
        );
    }

    #[cfg(unix)]
    let ino_after_edit = fs::metadata(&target).unwrap().ino();

    let (_, write_resp) = srv
        .handle_rpc(&json!({
            "jsonrpc": "2.0",
            "id": 2,
            "method": "tools/call",
            "params": {
                "name": "write_file",
                "arguments": { "path": "target.sh", "content": "v3\n" }
            }
        }))
        .await;
    assert_eq!(
        write_resp["result"]["isError"],
        json!(false),
        "{write_resp}"
    );
    assert_eq!(fs::read_to_string(&target).unwrap(), "v3\n");
    #[cfg(unix)]
    {
        let meta_after_write = fs::metadata(&target).unwrap();
        assert_eq!(meta_after_write.permissions().mode() & 0o777, 0o755);
        assert_ne!(
            meta_after_write.ino(),
            ino_after_edit,
            "write_file must replace via rename (new inode), not in-place truncate"
        );
    }

    // Replacing an existing directory fails on rename without corrupting it and leaves no temp file.
    let blocked_dir = dir.path().join("blocked_dir");
    fs::create_dir_all(&blocked_dir).unwrap();
    let (_, dir_err) = srv
        .handle_rpc(&json!({
            "jsonrpc": "2.0",
            "id": 3,
            "method": "tools/call",
            "params": {
                "name": "write_file",
                "arguments": { "path": "blocked_dir", "content": "nope" }
            }
        }))
        .await;
    assert_eq!(dir_err["result"]["isError"], json!(true), "{dir_err}");
    assert!(blocked_dir.is_dir());

    #[cfg(unix)]
    {
        let locked = dir.path().join("locked");
        fs::create_dir_all(&locked).unwrap();
        let locked_file = locked.join("keep.txt");
        fs::write(&locked_file, "keep-content\n").unwrap();
        fs::set_permissions(&locked, fs::Permissions::from_mode(0o555)).unwrap();
        let can_write_readonly = OpenOptions::new()
            .write(true)
            .create_new(true)
            .open(locked.join("probe"))
            .is_ok();
        if !can_write_readonly {
            let (_, locked_err) = srv
                .handle_rpc(&json!({
                    "jsonrpc": "2.0",
                    "id": 4,
                    "method": "tools/call",
                    "params": {
                        "name": "write_file",
                        "arguments": { "path": "locked/keep.txt", "content": "clobbered" }
                    }
                }))
                .await;
            assert_eq!(locked_err["result"]["isError"], json!(true), "{locked_err}");
            assert_eq!(fs::read_to_string(&locked_file).unwrap(), "keep-content\n");
        }
        fs::set_permissions(&locked, fs::Permissions::from_mode(0o755)).unwrap();
        let _ = fs::remove_file(locked.join("probe"));
    }

    for entry in fs::read_dir(dir.path()).unwrap() {
        let name = entry.unwrap().file_name().to_string_lossy().into_owned();
        assert!(
            !name.starts_with(".symbiotic-tmp-"),
            "stale temp file left behind: {name}"
        );
    }
}

#[tokio::test]
async fn write_and_edit_file_handle_absolute_paths_and_refuse_symlinked_parents() {
    let dir = tempfile::tempdir().unwrap();
    let root = fs::canonicalize(dir.path()).unwrap();
    #[cfg(unix)]
    if std::env::var_os("SYMBIOTIC_HARNESS_ALIAS_CHILD").is_some() {
        let parent = root.join("proj");
        let worktree = parent.join("worktree");
        fs::create_dir_all(&worktree).unwrap();
        let note = worktree.join("note.txt");
        fs::write(&note, "before").unwrap();
        std::os::unix::fs::symlink(&worktree, parent.join("current")).unwrap();
        std::env::set_current_dir(&parent).unwrap();
        let alias_srv = WorkerMcpServer::new(WorkspaceJail::new("current").unwrap());
        let abs_note = parent
            .join("current/note.txt")
            .to_string_lossy()
            .into_owned();
        let (_, w) = alias_srv.handle_rpc(&json!({"jsonrpc":"2.0","id":1,"method":"tools/call","params":{"name":"write_file","arguments":{"path":abs_note,"content":"after"}}})).await;
        assert_eq!(w["result"]["isError"], json!(false), "{w}");
        let (_, e) = alias_srv.handle_rpc(&json!({"jsonrpc":"2.0","id":2,"method":"tools/call","params":{"name":"edit_file","arguments":{"path":abs_note,"target":"after","replacement":"edited"}}})).await;
        assert_eq!(e["result"]["isError"], json!(false), "{e}");
        assert_eq!(fs::read_to_string(&note).unwrap(), "edited");
        return;
    }
    let srv = WorkerMcpServer::new(WorkspaceJail::new(dir.path()).unwrap());

    let abs_target = root.join("abs-notes.txt");
    let abs_str = abs_target.to_string_lossy().into_owned();
    let (_, aw) = srv.handle_rpc(&json!({"jsonrpc":"2.0","id":1,"method":"tools/call","params":{"name":"write_file","arguments":{"path":abs_str,"content":"hello world"}}})).await;
    assert_eq!(aw["result"]["isError"], json!(false), "{aw}");
    assert_eq!(fs::read_to_string(&abs_target).unwrap(), "hello world");

    let (_, ae) = srv.handle_rpc(&json!({"jsonrpc":"2.0","id":2,"method":"tools/call","params":{"name":"edit_file","arguments":{"path":abs_str,"target":"world","replacement":"rust"}}})).await;
    assert_eq!(ae["result"]["isError"], json!(false), "{ae}");
    assert_eq!(fs::read_to_string(&abs_target).unwrap(), "hello rust");

    #[cfg(unix)]
    {
        let real_dir = root.join("real");
        fs::create_dir_all(&real_dir).unwrap();
        let existing = real_dir.join("note.txt");
        fs::write(&existing, "orig").unwrap();
        std::os::unix::fs::symlink(&real_dir, root.join("linkdir")).unwrap();
        let abs_linked = root.join("linkdir/note.txt").to_string_lossy().into_owned();
        for (id, path) in [(3, "linkdir/note.txt"), (4, abs_linked.as_str())] {
            let (_, wr) = srv.handle_rpc(&json!({"jsonrpc":"2.0","id":id,"method":"tools/call","params":{"name":"write_file","arguments":{"path":path,"content":"bad"}}})).await;
            assert_eq!(
                wr["result"]["isError"],
                json!(true),
                "expected linkdir write refusal for {path}: {wr}"
            );
            let (_, ed) = srv.handle_rpc(&json!({"jsonrpc":"2.0","id":id + 10,"method":"tools/call","params":{"name":"edit_file","arguments":{"path":path,"target":"orig","replacement":"bad"}}})).await;
            assert_eq!(
                ed["result"]["isError"],
                json!(true),
                "expected linkdir edit refusal for {path}: {ed}"
            );
        }
        assert_eq!(fs::read_to_string(&existing).unwrap(), "orig");

        let exe = std::env::current_exe().unwrap();
        let out = std::process::Command::new(exe)
            .args(["--exact", "tests::workspace_io::write_and_edit_file_handle_absolute_paths_and_refuse_symlinked_parents", "--nocapture"])
            .env("SYMBIOTIC_HARNESS_ALIAS_CHILD", "1")
            .output()
            .unwrap();
        assert!(
            out.status.success(),
            "child alias test failed:\n{}\n{}",
            String::from_utf8_lossy(&out.stdout),
            String::from_utf8_lossy(&out.stderr)
        );
    }
}

#[cfg(unix)]
#[tokio::test]
async fn workspace_jail_resolves_parent_after_symlink_without_lexical_collapse() {
    let dir = tempfile::tempdir().unwrap();
    let root = fs::canonicalize(dir.path()).unwrap();
    let proj = root.join("proj");
    let worktrees = root.join("worktrees");
    let topic = worktrees.join("topic");
    fs::create_dir_all(&proj).unwrap();
    fs::create_dir_all(&topic).unwrap();
    fs::write(proj.join("note.txt"), "keep").unwrap();
    std::os::unix::fs::symlink(&topic, proj.join("current")).unwrap();

    let srv = WorkerMcpServer::new(WorkspaceJail::new(proj.join("current/..")).unwrap());
    let (_, w) = srv.handle_rpc(&json!({"jsonrpc":"2.0","id":1,"method":"tools/call","params":{"name":"write_file","arguments":{"path":"note.txt","content":"inside"}}})).await;
    assert_eq!(w["result"]["isError"], json!(false), "{w}");
    assert_eq!(
        fs::read_to_string(worktrees.join("note.txt")).unwrap(),
        "inside"
    );
    assert_eq!(fs::read_to_string(proj.join("note.txt")).unwrap(), "keep");
}

#[cfg(unix)]
#[tokio::test]
async fn write_file_respects_restrictive_umask_in_isolated_process() {
    use std::os::unix::fs::PermissionsExt;
    if std::env::var_os("SYMBIOTIC_HARNESS_UMASK_CHILD").is_some() {
        let dir = tempfile::tempdir().unwrap();
        let srv = WorkerMcpServer::new(WorkspaceJail::new(dir.path()).unwrap());
        // SAFETY: isolated child test process with no concurrent file creation.
        unsafe { libc::umask(0o077) };
        let (_, wr) = srv.handle_rpc(&json!({"jsonrpc":"2.0","id":1,"method":"tools/call","params":{"name":"write_file","arguments":{"path":"secret.txt","content":"s"}}})).await;
        assert_eq!(wr["result"]["isError"], json!(false), "{wr}");
        let mode = fs::metadata(dir.path().join("secret.txt"))
            .unwrap()
            .permissions()
            .mode()
            & 0o777;
        assert_eq!(
            mode, 0o600,
            "new file must obey restrictive umask 0077, got {mode:#o}"
        );
        return;
    }
    let exe = std::env::current_exe().unwrap();
    let out = std::process::Command::new(exe)
        .args([
            "--exact",
            "tests::workspace_io::write_file_respects_restrictive_umask_in_isolated_process",
            "--nocapture",
        ])
        .env("SYMBIOTIC_HARNESS_UMASK_CHILD", "1")
        .output()
        .unwrap();
    assert!(
        out.status.success(),
        "child umask test failed:\n{}\n{}",
        String::from_utf8_lossy(&out.stdout),
        String::from_utf8_lossy(&out.stderr)
    );
}

#[tokio::test]
async fn run_command_timeout_bounds_shell_lock_wait_without_spawning() {
    let dir = tempfile::tempdir().unwrap();
    let srv = WorkerMcpServer::with_shell(WorkspaceJail::new(dir.path()).unwrap(), true);
    let sentinel = dir.path().join("should-not-exist.txt");

    let hold_req = json!({
        "jsonrpc": "2.0",
        "id": 1,
        "method": "tools/call",
        "params": {
            "name": "run_command",
            "arguments": { "command": "sleep 2", "timeout_secs": 5 }
        }
    });
    let hold_fut = srv.handle_rpc(&hold_req);
    let queued_fut = async {
        tokio::time::sleep(Duration::from_millis(100)).await;
        srv.handle_rpc(&json!({
            "jsonrpc": "2.0",
            "id": 2,
            "method": "tools/call",
            "params": {
                "name": "run_command",
                "arguments": {
                    "command": "printf late > should-not-exist.txt",
                    "timeout_secs": 1
                }
            }
        }))
        .await
    };

    let ((_, hold_resp), (_, queued_resp)) = tokio::join!(hold_fut, queued_fut);
    assert_eq!(hold_resp["result"]["isError"], json!(false), "{hold_resp}");
    assert_eq!(
        queued_resp["result"]["isError"],
        json!(true),
        "queued command must time out waiting on cmd_lock: {queued_resp}"
    );
    let msg = queued_resp["result"]["content"][0]["text"]
        .as_str()
        .unwrap();
    assert!(msg.contains("command_timed_out"), "unexpected error: {msg}");
    assert!(
        !sentinel.exists(),
        "timed-out queued command must not spawn after its worker budget expired"
    );
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn parallel_edits_on_same_file_preserve_both_mutations() {
    let dir = tempfile::tempdir().unwrap();
    let file = dir.path().join("shared.txt");
    let initial = format!("HEADER_A\n{}\nFOOTER_B\n", "x".repeat(256 * 1024));
    let srv = Arc::new(WorkerMcpServer::new(
        WorkspaceJail::new(dir.path()).unwrap(),
    ));

    for round in 0..15 {
        fs::write(&file, &initial).unwrap();
        let barrier = Arc::new(tokio::sync::Barrier::new(2));
        let s1 = Arc::clone(&srv);
        let b1 = Arc::clone(&barrier);
        let t1 = tokio::spawn(async move {
            b1.wait().await;
            s1.handle_rpc(&json!({
                "jsonrpc": "2.0",
                "id": 1,
                "method": "tools/call",
                "params": {
                    "name": "edit_file",
                    "arguments": {
                        "path": "shared.txt",
                        "target": "HEADER_A",
                        "replacement": "HEADER_A_DONE"
                    }
                }
            }))
            .await
        });
        let s2 = Arc::clone(&srv);
        let b2 = Arc::clone(&barrier);
        let t2 = tokio::spawn(async move {
            b2.wait().await;
            s2.handle_rpc(&json!({
                "jsonrpc": "2.0",
                "id": 2,
                "method": "tools/call",
                "params": {
                    "name": "edit_file",
                    "arguments": {
                        "path": "shared.txt",
                        "target": "FOOTER_B",
                        "replacement": "FOOTER_B_DONE"
                    }
                }
            }))
            .await
        });
        let (j1, j2) = tokio::join!(t1, t2);
        let (_, r1) = j1.unwrap();
        let (_, r2) = j2.unwrap();
        assert_eq!(r1["result"]["isError"], json!(false), "round {round}: {r1}");
        assert_eq!(r2["result"]["isError"], json!(false), "round {round}: {r2}");

        let final_text = fs::read_to_string(&file).unwrap();
        assert!(
            final_text.contains("HEADER_A_DONE"),
            "round {round} lost first edit"
        );
        assert!(
            final_text.contains("FOOTER_B_DONE"),
            "round {round} lost second edit"
        );
    }
}

#[tokio::test]
async fn list_dir_encodes_newline_filenames_unambiguously() {
    let dir = tempfile::tempdir().unwrap();
    fs::create_dir_all(dir.path().join("one")).unwrap();
    fs::create_dir_all(dir.path().join("two")).unwrap();
    fs::create_dir_all(dir.path().join("escaped")).unwrap();
    let srv = WorkerMcpServer::new(WorkspaceJail::new(dir.path()).unwrap());

    for (rel, body) in [
        ("one/draft\nnotes.txt", "single-file-with-newline"),
        ("two/draft", "first-file"),
        ("two/notes.txt", "second-file"),
        ("escaped/draft\\nnotes.txt", "literal-backslash-n"),
    ] {
        let (_, w) = srv
            .handle_rpc(&json!({
                "jsonrpc": "2.0",
                "id": 1,
                "method": "tools/call",
                "params": {
                    "name": "write_file",
                    "arguments": { "path": rel, "content": body }
                }
            }))
            .await;
        assert_eq!(w["result"]["isError"], json!(false), "{w}");
    }

    async fn call_list_dir(srv: &WorkerMcpServer, rel: &str) -> String {
        let (_, resp) = srv
            .handle_rpc(&json!({
                "jsonrpc": "2.0",
                "id": 2,
                "method": "tools/call",
                "params": {
                    "name": "list_dir",
                    "arguments": { "path": rel }
                }
            }))
            .await;
        assert_eq!(resp["result"]["isError"], json!(false), "{resp}");
        resp["result"]["content"][0]["text"]
            .as_str()
            .unwrap()
            .to_string()
    }

    let one_text = call_list_dir(&srv, "one").await;
    let two_text = call_list_dir(&srv, "two").await;
    let escaped_text = call_list_dir(&srv, "escaped").await;
    assert_ne!(
        one_text, two_text,
        "single file with newline must not collide with two separate files: {one_text}"
    );
    assert_ne!(
        one_text, escaped_text,
        "single file with newline must not collide with backslash-n filename: {one_text}"
    );

    let one_entries: Vec<String> = serde_json::from_str(&one_text).unwrap();
    let two_entries: Vec<String> = serde_json::from_str(&two_text).unwrap();
    let escaped_entries: Vec<String> = serde_json::from_str(&escaped_text).unwrap();
    assert_eq!(one_entries, vec!["draft\nnotes.txt"]);
    assert_eq!(two_entries, vec!["draft", "notes.txt"]);
    assert_eq!(escaped_entries, vec!["draft\\nnotes.txt"]);

    let recovered_rel = format!("one/{}", one_entries[0]);
    let (_, read_resp) = srv
        .handle_rpc(&json!({
            "jsonrpc": "2.0",
            "id": 3,
            "method": "tools/call",
            "params": {
                "name": "read_file",
                "arguments": { "path": recovered_rel }
            }
        }))
        .await;
    assert_eq!(read_resp["result"]["isError"], json!(false));
    assert_eq!(
        read_resp["result"]["content"][0]["text"].as_str(),
        Some("single-file-with-newline")
    );
}

#[tokio::test]
async fn search_files_matches_multiline_literal_patterns_and_reports_start_line() {
    let dir = tempfile::tempdir().unwrap();
    let multi_dir = dir.path().join("multi");
    let overlap_dir = dir.path().join("overlap");
    let crlf_dir = dir.path().join("crlf");
    let unterminated_cr_dir = dir.path().join("unterminated_cr");
    fs::create_dir_all(&multi_dir).unwrap();
    fs::create_dir_all(&overlap_dir).unwrap();
    fs::create_dir_all(&crlf_dir).unwrap();
    fs::create_dir_all(&unterminated_cr_dir).unwrap();
    fs::write(
        multi_dir.join("multi.txt"),
        "header\nalpha\nbeta\ngamma\nalpha\nbeta\n",
    )
    .unwrap();
    fs::write(overlap_dir.join("overlap.txt"), "a\na\na\n").unwrap();
    fs::write(crlf_dir.join("crlf.txt"), "a\r\na\r\na\r\n").unwrap();
    fs::write(unterminated_cr_dir.join("cr_eof.txt"), "needle\r").unwrap();
    let srv = WorkerMcpServer::new(WorkspaceJail::new(dir.path()).unwrap());

    let (_, resp) = srv
        .handle_rpc(&json!({
            "jsonrpc": "2.0",
            "id": 10,
            "method": "tools/call",
            "params": {
                "name": "search_files",
                "arguments": { "pattern": "alpha\nbeta", "path": "multi" }
            }
        }))
        .await;
    assert_eq!(resp["result"]["isError"], json!(false), "{resp}");
    let parsed: Value =
        serde_json::from_str(resp["result"]["content"][0]["text"].as_str().unwrap()).unwrap();
    assert_eq!(
        parsed,
        json!({
            "matches": [
                {"path": "multi/multi.txt", "line": 2, "text": "alpha"},
                {"path": "multi/multi.txt", "line": 5, "text": "alpha"}
            ]
        })
    );

    let (_, overlap_resp) = srv
        .handle_rpc(&json!({
            "jsonrpc": "2.0",
            "id": 11,
            "method": "tools/call",
            "params": {
                "name": "search_files",
                "arguments": { "pattern": "a\na", "path": "overlap" }
            }
        }))
        .await;
    assert_eq!(
        overlap_resp["result"]["isError"],
        json!(false),
        "{overlap_resp}"
    );
    let overlap_json: Value = serde_json::from_str(
        overlap_resp["result"]["content"][0]["text"]
            .as_str()
            .unwrap(),
    )
    .unwrap();
    assert_eq!(
        overlap_json,
        json!({
            "matches": [
                {"path": "overlap/overlap.txt", "line": 1, "text": "a"},
                {"path": "overlap/overlap.txt", "line": 2, "text": "a"}
            ]
        })
    );

    let (_, crlf_resp) = srv
        .handle_rpc(&json!({
            "jsonrpc": "2.0",
            "id": 12,
            "method": "tools/call",
            "params": {
                "name": "search_files",
                "arguments": { "pattern": "a\r\na", "path": "crlf" }
            }
        }))
        .await;
    assert_eq!(crlf_resp["result"]["isError"], json!(false), "{crlf_resp}");
    let crlf_json: Value =
        serde_json::from_str(crlf_resp["result"]["content"][0]["text"].as_str().unwrap()).unwrap();
    assert_eq!(
        crlf_json,
        json!({
            "matches": [
                {"path": "crlf/crlf.txt", "line": 1, "text": "a"},
                {"path": "crlf/crlf.txt", "line": 2, "text": "a"}
            ]
        })
    );

    for pattern in ["needle", "needle\r"] {
        let (_, cr_eof_resp) = srv
            .handle_rpc(&json!({
                "jsonrpc": "2.0",
                "id": 13,
                "method": "tools/call",
                "params": {
                    "name": "search_files",
                    "arguments": { "pattern": pattern, "path": "unterminated_cr" }
                }
            }))
            .await;
        assert_eq!(
            cr_eof_resp["result"]["isError"],
            json!(false),
            "{cr_eof_resp}"
        );
        let cr_eof_json: Value = serde_json::from_str(
            cr_eof_resp["result"]["content"][0]["text"]
                .as_str()
                .unwrap(),
        )
        .unwrap();
        assert_eq!(
            cr_eof_json,
            json!({
                "matches": [
                    {"path": "unterminated_cr/cr_eof.txt", "line": 1, "text": "needle\r"}
                ]
            })
        );
    }
}

#[tokio::test]
async fn search_files_encodes_newline_and_colon_paths_unambiguously() {
    let dir1 = tempfile::tempdir().unwrap();
    let dir2 = tempfile::tempdir().unwrap();
    let dir3 = tempfile::tempdir().unwrap();
    let dir4 = tempfile::tempdir().unwrap();
    let dir5 = tempfile::tempdir().unwrap();
    let srv1 = WorkerMcpServer::new(WorkspaceJail::new(dir1.path()).unwrap());
    let srv2 = WorkerMcpServer::new(WorkspaceJail::new(dir2.path()).unwrap());
    let srv3 = WorkerMcpServer::new(WorkspaceJail::new(dir3.path()).unwrap());
    let srv4 = WorkerMcpServer::new(WorkspaceJail::new(dir4.path()).unwrap());
    let srv5 = WorkerMcpServer::new(WorkspaceJail::new(dir5.path()).unwrap());

    async fn write_and_search(
        srv: &WorkerMcpServer,
        files: &[(&str, &str)],
        pattern: &str,
    ) -> (String, Value) {
        for (rel, body) in files {
            let (_, w) = srv
                .handle_rpc(&json!({
                    "jsonrpc": "2.0",
                    "id": 1,
                    "method": "tools/call",
                    "params": {
                        "name": "write_file",
                        "arguments": { "path": rel, "content": body }
                    }
                }))
                .await;
            assert_eq!(w["result"]["isError"], json!(false), "{w}");
        }
        let (_, resp) = srv
            .handle_rpc(&json!({
                "jsonrpc": "2.0",
                "id": 2,
                "method": "tools/call",
                "params": {
                    "name": "search_files",
                    "arguments": { "pattern": pattern }
                }
            }))
            .await;
        assert_eq!(resp["result"]["isError"], json!(false), "{resp}");
        let text = resp["result"]["content"][0]["text"]
            .as_str()
            .unwrap()
            .to_string();
        let parsed: Value = serde_json::from_str(&text).unwrap();
        (text, parsed)
    }

    let (nl1_raw, nl1_json) = write_and_search(&srv1, &[("a:1:q\nb", "q\n")], "q").await;
    let (nl2_raw, nl2_json) = write_and_search(&srv2, &[("a", "q\n"), ("b", "q\n")], "q").await;
    assert_ne!(nl1_raw, nl2_raw);
    assert_eq!(
        nl1_json,
        json!({"matches": [{"path": "a:1:q\nb", "line": 1, "text": "q"}]})
    );
    assert_eq!(
        nl2_json,
        json!({"matches": [
            {"path": "a", "line": 1, "text": "q"},
            {"path": "b", "line": 1, "text": "q"}
        ]})
    );

    let recovered_nl = nl1_json["matches"][0]["path"].as_str().unwrap();
    let (_, read_nl) = srv1
        .handle_rpc(&json!({
            "jsonrpc": "2.0",
            "id": 3,
            "method": "tools/call",
            "params": { "name": "read_file", "arguments": { "path": recovered_nl } }
        }))
        .await;
    assert_eq!(read_nl["result"]["isError"], json!(false));
    assert_eq!(
        read_nl["result"]["content"][0]["text"].as_str(),
        Some("q\n")
    );

    let (c1_raw, c1_json) =
        write_and_search(&srv3, &[("draft:1:notes.txt", "needle\n")], "needle").await;
    let (c2_raw, c2_json) =
        write_and_search(&srv4, &[("draft", "notes.txt:1:needle\n")], "needle").await;
    assert_ne!(c1_raw, c2_raw);
    assert_eq!(
        c1_json,
        json!({"matches": [{"path": "draft:1:notes.txt", "line": 1, "text": "needle"}]})
    );
    assert_eq!(
        c2_json,
        json!({"matches": [{"path": "draft", "line": 1, "text": "notes.txt:1:needle"}]})
    );

    let recovered_colon = c1_json["matches"][0]["path"].as_str().unwrap();
    let (_, read_colon) = srv3
        .handle_rpc(&json!({
            "jsonrpc": "2.0",
            "id": 4,
            "method": "tools/call",
            "params": { "name": "read_file", "arguments": { "path": recovered_colon } }
        }))
        .await;
    assert_eq!(read_colon["result"]["isError"], json!(false));
    assert_eq!(
        read_colon["result"]["content"][0]["text"].as_str(),
        Some("needle\n")
    );

    let special_name = "q\"\\αβγ\u{FFFD}🚀.txt";
    let special_text = "match \"\\ \t\u{0007} αβγ\n";
    let (_, special_json) = write_and_search(&srv5, &[(special_name, special_text)], "match").await;
    assert_eq!(
        special_json,
        json!({"matches": [{"path": special_name, "line": 1, "text": "match \"\\ \t\u{0007} αβγ"}]})
    );
    let (_, list_special) = srv5
        .handle_rpc(&json!({
            "jsonrpc": "2.0",
            "id": 5,
            "method": "tools/call",
            "params": { "name": "list_dir", "arguments": {} }
        }))
        .await;
    let listed: Vec<String> = serde_json::from_str(
        list_special["result"]["content"][0]["text"]
            .as_str()
            .unwrap(),
    )
    .unwrap();
    assert_eq!(listed, vec![special_name]);
    let (_, read_special) = srv5
        .handle_rpc(&json!({
            "jsonrpc": "2.0",
            "id": 6,
            "method": "tools/call",
            "params": { "name": "read_file", "arguments": { "path": listed[0] } }
        }))
        .await;
    assert_eq!(read_special["result"]["isError"], json!(false));
    assert_eq!(
        read_special["result"]["content"][0]["text"].as_str(),
        Some(special_text)
    );
}

#[cfg(target_os = "linux")]
#[tokio::test]
async fn list_dir_and_search_files_report_non_utf8_filenames_explicitly() {
    use std::ffi::OsStr;
    use std::os::unix::ffi::OsStrExt;

    let dir = tempfile::tempdir().unwrap();
    fs::write(dir.path().join("\u{FFFD}.txt"), "needle-valid-utf8\n").unwrap();
    fs::write(
        dir.path().join(OsStr::from_bytes(b"\xff.txt")),
        "needle-invalid-utf8\n",
    )
    .unwrap();
    let bad_dir = dir.path().join(OsStr::from_bytes(b"\xfe_dir"));
    fs::create_dir_all(&bad_dir).unwrap();
    fs::write(bad_dir.join("inside.txt"), "needle-inside-bad-dir\n").unwrap();

    let srv = WorkerMcpServer::new(WorkspaceJail::new(dir.path()).unwrap());
    let (_, list_resp) = srv
        .handle_rpc(&json!({
            "jsonrpc": "2.0",
            "id": 1,
            "method": "tools/call",
            "params": { "name": "list_dir", "arguments": {} }
        }))
        .await;
    assert_eq!(list_resp["result"]["isError"], json!(true), "{list_resp}");
    assert!(
        list_resp["result"]["content"][0]["text"]
            .as_str()
            .unwrap()
            .contains("non_utf8_filename"),
        "expected explicit non_utf8_filename error: {list_resp}"
    );

    let (_, search_resp) = srv
        .handle_rpc(&json!({
            "jsonrpc": "2.0",
            "id": 2,
            "method": "tools/call",
            "params": { "name": "search_files", "arguments": { "pattern": "needle" } }
        }))
        .await;
    assert_eq!(
        search_resp["result"]["isError"],
        json!(false),
        "{search_resp}"
    );
    let parsed: Value = serde_json::from_str(
        search_resp["result"]["content"][0]["text"]
            .as_str()
            .unwrap(),
    )
    .unwrap();
    assert_eq!(
        parsed,
        json!({
            "matches": [
                { "path": "\u{FFFD}.txt", "line": 1, "text": "needle-valid-utf8" }
            ],
            "incomplete": {
                "matches": 1,
                "files_scanned": 1,
                "hit_match_limit": false,
                "hit_file_limit": false,
                "hit_dir_entry_limit": false,
                "skipped_files": 0,
                "skipped_non_utf8_paths": 2,
                "excluded_dirs_skipped": 0
            }
        })
    );

    let recovered_path = parsed["matches"][0]["path"].as_str().unwrap();
    let (_, read_resp) = srv
        .handle_rpc(&json!({
            "jsonrpc": "2.0",
            "id": 3,
            "method": "tools/call",
            "params": { "name": "read_file", "arguments": { "path": recovered_path } }
        }))
        .await;
    assert_eq!(read_resp["result"]["isError"], json!(false), "{read_resp}");
    assert_eq!(
        read_resp["result"]["content"][0]["text"].as_str(),
        Some("needle-valid-utf8\n")
    );
}

#[cfg(unix)]
#[tokio::test]
async fn write_file_rejects_existing_named_pipe_without_replacing_it() {
    use std::ffi::CString;
    use std::os::unix::ffi::OsStrExt;
    use std::os::unix::fs::FileTypeExt;

    let dir = tempfile::tempdir().unwrap();
    let fifo_path = dir.path().join("gate.fifo");
    let fifo_cstr = CString::new(fifo_path.as_os_str().as_bytes()).unwrap();
    let rc = unsafe { libc::mkfifo(fifo_cstr.as_ptr(), 0o600) };
    assert_eq!(rc, 0, "mkfifo failed: {}", std::io::Error::last_os_error());
    assert!(
        fs::symlink_metadata(&fifo_path)
            .unwrap()
            .file_type()
            .is_fifo(),
        "test setup must create a named pipe"
    );

    let srv = WorkerMcpServer::new(WorkspaceJail::new(dir.path()).unwrap());
    let (_, resp) = srv
        .handle_rpc(&json!({
            "jsonrpc": "2.0",
            "id": 1,
            "method": "tools/call",
            "params": {
                "name": "write_file",
                "arguments": { "path": "gate.fifo", "content": "overwritten\n" }
            }
        }))
        .await;

    assert_eq!(resp["result"]["isError"], json!(true), "{resp}");
    assert!(
        resp["result"]["content"][0]["text"]
            .as_str()
            .unwrap_or_default()
            .contains("not_a_file"),
        "expected not_a_file rejection: {resp}"
    );
    assert!(
        fs::symlink_metadata(&fifo_path)
            .unwrap()
            .file_type()
            .is_fifo(),
        "named pipe must remain intact after rejected write_file"
    );
}

#[tokio::test]
async fn bounded_workspace_reader_stops_at_2mib_plus_one_and_tools_reject_or_skip_oversized_files()
{
    struct FiniteCountingReader {
        remaining: usize,
        byte: u8,
        bytes_read: Arc<AtomicU64>,
    }
    impl Read for FiniteCountingReader {
        fn read(&mut self, buf: &mut [u8]) -> std::io::Result<usize> {
            let n = buf.len().min(self.remaining);
            buf[..n].fill(self.byte);
            self.remaining -= n;
            self.bytes_read.fetch_add(n as u64, Ordering::Relaxed);
            Ok(n)
        }
    }

    let counter = Arc::new(AtomicU64::new(0));
    let err = read_bounded_utf8_from(
        FiniteCountingReader {
            remaining: (MAX_FILE_READ_BYTES as usize) + 64 * 1024,
            byte: b'a',
            bytes_read: counter.clone(),
        },
        MAX_FILE_READ_BYTES,
    )
    .unwrap_err();
    assert!(matches!(err, BoundedReadError::TooLarge));
    assert_eq!(counter.load(Ordering::Relaxed), MAX_FILE_READ_BYTES + 1);

    let exact_ok = read_bounded_utf8_from(
        vec![b'x'; MAX_FILE_READ_BYTES as usize].as_slice(),
        MAX_FILE_READ_BYTES,
    )
    .unwrap();
    assert_eq!(exact_ok.len(), MAX_FILE_READ_BYTES as usize);

    let dir = tempfile::tempdir().unwrap();
    let big = dir.path().join("big.txt");
    let small = dir.path().join("small.txt");
    let mut oversized = vec![b'a'; MAX_FILE_READ_BYTES as usize + 1];
    oversized[..6].copy_from_slice(b"needle");
    fs::write(&big, &oversized).unwrap();
    fs::write(&small, "needle\n").unwrap();

    let srv = WorkerMcpServer::new(WorkspaceJail::new(dir.path()).unwrap());
    let (_, read_resp) = srv
        .handle_rpc(&json!({
            "jsonrpc": "2.0",
            "id": 1,
            "method": "tools/call",
            "params": { "name": "read_file", "arguments": { "path": "big.txt" } }
        }))
        .await;
    assert_eq!(read_resp["result"]["isError"], json!(true), "{read_resp}");
    assert!(
        read_resp["result"]["content"][0]["text"]
            .as_str()
            .unwrap_or_default()
            .contains("file_too_large")
    );

    let (_, edit_resp) = srv
        .handle_rpc(&json!({
            "jsonrpc": "2.0",
            "id": 2,
            "method": "tools/call",
            "params": {
                "name": "edit_file",
                "arguments": { "path": "big.txt", "target": "needle", "replacement": "pin" }
            }
        }))
        .await;
    assert_eq!(edit_resp["result"]["isError"], json!(true), "{edit_resp}");
    assert!(
        edit_resp["result"]["content"][0]["text"]
            .as_str()
            .unwrap_or_default()
            .contains("file_too_large")
    );

    let (_, search_resp) = srv
        .handle_rpc(&json!({
            "jsonrpc": "2.0",
            "id": 3,
            "method": "tools/call",
            "params": { "name": "search_files", "arguments": { "pattern": "needle" } }
        }))
        .await;
    assert_eq!(
        search_resp["result"]["isError"],
        json!(false),
        "{search_resp}"
    );
    let parsed: Value = serde_json::from_str(
        search_resp["result"]["content"][0]["text"]
            .as_str()
            .unwrap(),
    )
    .unwrap();
    assert_eq!(
        parsed["matches"],
        json!([{ "path": "small.txt", "line": 1, "text": "needle" }])
    );
    assert_eq!(parsed["incomplete"]["skipped_files"], json!(1));
}

#[cfg(unix)]
#[tokio::test]
async fn run_command_kills_detached_background_child_after_shell_exit() {
    use std::io::Read;
    use std::os::unix::fs::OpenOptionsExt;

    async fn wait_fifo_ready_then_eof(fifo_file: &mut std::fs::File) {
        let mut saw_ready = false;
        let deadline = tokio::time::Instant::now() + Duration::from_secs(2);
        let mut buf = [0u8; 8];
        loop {
            match fifo_file.read(&mut buf) {
                Ok(0) => {
                    assert!(saw_ready, "FIFO closed before readiness byte was read");
                    break;
                }
                Ok(n) => {
                    assert!(buf[..n].iter().all(|&b| b == b'R'));
                    saw_ready = true;
                }
                Err(err) if err.kind() == std::io::ErrorKind::WouldBlock => {}
                Err(err) => panic!("unexpected FIFO read error: {err}"),
            }
            assert!(
                tokio::time::Instant::now() < deadline,
                "detached background child holding FIFO FD remained alive after run_command exit"
            );
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
    }

    let dir = tempfile::tempdir().unwrap();
    let fifo_path = dir.path().join("bg_alive.fifo");
    let c_fifo = std::ffi::CString::new(fifo_path.as_os_str().as_encoded_bytes()).unwrap();
    assert_eq!(unsafe { libc::mkfifo(c_fifo.as_ptr(), 0o600) }, 0);
    let mut fifo_file = std::fs::OpenOptions::new()
        .read(true)
        .custom_flags(libc::O_NONBLOCK)
        .open(&fifo_path)
        .unwrap();

    let srv = WorkerMcpServer::with_shell(WorkspaceJail::new(dir.path()).unwrap(), true);
    let (_, resp) = srv
        .handle_rpc(&json!({
            "jsonrpc": "2.0",
            "id": 1,
            "method": "tools/call",
            "params": {
                "name": "run_command",
                "arguments": {
                    "command": "exec 3>bg_alive.fifo; printf 'R' >&3; ( exec </dev/null >/dev/null 2>&1; sleep 5 ) &"
                }
            }
        }))
        .await;
    assert_eq!(resp["result"]["isError"], json!(false), "{resp}");
    let text = resp["result"]["content"][0]["text"].as_str().unwrap();
    assert!(text.contains("exit_code=0"), "{text}");

    // Wait briefly for kernel process teardown; EOF on the FIFO proves the detached
    // background child holding FD 3 was killed before run_command returned.
    wait_fifo_ready_then_eof(&mut fifo_file).await;

    // Also verify a background child that inherits captured stdout/stderr pipes does not
    // hang run_command until timeout_secs and is killed immediately after shell exit.
    let inherited_fifo_path = dir.path().join("bg_inherited.fifo");
    let c_inherited =
        std::ffi::CString::new(inherited_fifo_path.as_os_str().as_encoded_bytes()).unwrap();
    assert_eq!(unsafe { libc::mkfifo(c_inherited.as_ptr(), 0o600) }, 0);
    let mut inherited_fifo = std::fs::OpenOptions::new()
        .read(true)
        .custom_flags(libc::O_NONBLOCK)
        .open(&inherited_fifo_path)
        .unwrap();

    let (_, inherited_resp) = srv
        .handle_rpc(&json!({
            "jsonrpc": "2.0",
            "id": 2,
            "method": "tools/call",
            "params": {
                "name": "run_command",
                "arguments": {
                    "command": "exec 3>bg_inherited.fifo; printf 'R' >&3; printf 'shell-done\\n'; sleep 20 &",
                    "timeout_secs": 2
                }
            }
        }))
        .await;
    assert_eq!(
        inherited_resp["result"]["isError"],
        json!(false),
        "{inherited_resp}"
    );
    let inherited_text = inherited_resp["result"]["content"][0]["text"]
        .as_str()
        .unwrap();
    assert!(inherited_text.contains("exit_code=0"), "{inherited_text}");
    assert!(inherited_text.contains("shell-done"), "{inherited_text}");
    wait_fifo_ready_then_eof(&mut inherited_fifo).await;
}

#[tokio::test]
async fn write_file_rejects_directory_form_path_without_overwriting_existing_file() {
    let dir = tempfile::tempdir().unwrap();
    let notes = dir.path().join("notes");
    std::fs::write(&notes, "original").unwrap();

    let srv = WorkerMcpServer::new(WorkspaceJail::new(dir.path()).unwrap());
    for bad_path in ["notes/", "notes/."] {
        let (_, resp) = srv
            .handle_rpc(&json!({
                "jsonrpc": "2.0",
                "id": 1,
                "method": "tools/call",
                "params": {
                    "name": "write_file",
                    "arguments": { "path": bad_path, "content": "overwritten" }
                }
            }))
            .await;
        assert_eq!(
            resp["result"]["isError"],
            json!(true),
            "expected directory-form write_file({bad_path:?}) to fail: {resp}"
        );
        let msg = resp["result"]["content"][0]["text"]
            .as_str()
            .unwrap_or_default();
        assert!(
            msg.contains("not_a_file"),
            "expected not_a_file error for {bad_path:?}, got: {msg}"
        );
    }

    assert_eq!(std::fs::read_to_string(&notes).unwrap(), "original");
}

#[cfg(unix)]
#[tokio::test]
async fn workspace_jail_accepts_parent_alias_writes_and_edits_issue_291() {
    let dir = tempfile::tempdir().unwrap();
    let base = std::fs::canonicalize(dir.path()).unwrap();
    let proj = base.join("proj");
    let sub = proj.join("sub");
    let target = base.join("worktrees/topic");
    std::fs::create_dir_all(&sub).unwrap();
    std::fs::create_dir_all(&target).unwrap();
    let link = proj.join("current");
    std::os::unix::fs::symlink(&target, &link).unwrap();

    // Start via `/.../proj/sub/../current` — alias `/.../proj/current` must work for write/edit.
    let jail = WorkspaceJail::new(sub.join("../current")).unwrap();
    let srv = WorkerMcpServer::new(jail);
    let alias_note = link.join("note.txt");
    let (_, w) = srv
        .handle_rpc(&json!({
            "jsonrpc": "2.0",
            "id": 1,
            "method": "tools/call",
            "params": {
                "name": "write_file",
                "arguments": { "path": alias_note.to_str().unwrap(), "content": "hello v1" }
            }
        }))
        .await;
    assert_eq!(
        w["result"]["isError"],
        json!(false),
        "write via alias failed: {w}"
    );
    let (_, e) = srv
        .handle_rpc(&json!({
            "jsonrpc": "2.0",
            "id": 2,
            "method": "tools/call",
            "params": {
                "name": "edit_file",
                "arguments": { "path": alias_note.to_str().unwrap(), "target": "v1", "replacement": "v2" }
            }
        }))
        .await;
    assert_eq!(
        e["result"]["isError"],
        json!(false),
        "edit via alias failed: {e}"
    );
    assert_eq!(
        std::fs::read_to_string(target.join("note.txt")).unwrap(),
        "hello v2"
    );
}
