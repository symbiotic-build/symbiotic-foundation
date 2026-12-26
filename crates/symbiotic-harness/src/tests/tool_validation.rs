use super::*;

#[test]
fn workspace_jail_blocks_traversal_symlink_escape_and_invalid_paths() {
    let dir = tempfile::tempdir().unwrap();
    let ws = dir.path().join("ws");
    let outside = dir.path().join("outside");
    fs::create_dir_all(&ws).unwrap();
    fs::create_dir_all(&outside).unwrap();
    fs::write(outside.join("secret.txt"), "top-secret").unwrap();
    fs::write(ws.join("inside.txt"), "ok").unwrap();

    #[cfg(unix)]
    std::os::unix::fs::symlink(outside.join("secret.txt"), ws.join("escape.txt")).unwrap();

    let jail = WorkspaceJail::new(&ws).unwrap();
    assert!(jail.resolve_existing("inside.txt").is_ok());
    assert!(jail.resolve_existing("a\0b").is_err());
    assert!(jail.resolve_existing("../outside/secret.txt").is_err());
    assert!(jail.resolve_for_write("../outside/new.txt").is_err());
    #[cfg(unix)]
    assert!(jail.resolve_existing("escape.txt").is_err());
    #[cfg(unix)]
    assert!(jail.resolve_for_write("escape.txt").is_err());
    assert!(jail.resolve_for_write("sub/created.txt").is_ok());
}

#[tokio::test]
async fn worker_mcp_server_exercises_all_tools() {
    let dir = tempfile::tempdir().unwrap();
    fs::write(
        dir.path().join("seed.txt"),
        "seed line one\nseed line two\n",
    )
    .unwrap();
    let jail = WorkspaceJail::new(dir.path()).unwrap();
    let srv = WorkerMcpServer::new(jail);

    let seed_rpc: Value =
        serde_json::from_str(include_str!("../../testdata/edit_seed.json")).unwrap();
    let seed_resp = srv.handle_rpc(&seed_rpc).await;
    assert_eq!(seed_resp.1["result"]["isError"], json!(false));
    assert_eq!(
        fs::read_to_string(dir.path().join("seed.txt")).unwrap(),
        "updated line one\nseed line two\n"
    );

    let write_resp = srv
        .handle_rpc(&json!({
            "jsonrpc": "2.0", "id": 1, "method": "tools/call",
            "params": {"name": "write_file", "arguments": {"path": "src/a.txt", "content": "alpha\nbeta\n"}}
        }))
        .await;
    assert_eq!(write_resp.0, 200);
    assert_eq!(write_resp.1["result"]["isError"], json!(false));

    let search_resp = srv
        .handle_rpc(&json!({
            "jsonrpc": "2.0", "id": 3, "method": "tools/call",
            "params": {"name": "search_files", "arguments": {"pattern": "updated line one"}}
        }))
        .await;
    let search_json: Value = serde_json::from_str(
        search_resp.1["result"]["content"][0]["text"]
            .as_str()
            .unwrap(),
    )
    .unwrap();
    assert_eq!(
        search_json,
        json!({"matches":[{"path":"seed.txt","line":1,"text":"updated line one"}]})
    );

    let empty_search = srv
        .handle_rpc(&json!({
            "jsonrpc": "2.0", "id": 4, "method": "tools/call",
            "params": {"name": "search_files", "arguments": {"pattern": ""}}
        }))
        .await;
    assert_eq!(empty_search.1["result"]["isError"], json!(true));

    let big_write = "x".repeat(MAX_FILE_WRITE_BYTES + 1);
    let big_resp = srv
        .handle_rpc(&json!({
            "jsonrpc": "2.0", "id": 5, "method": "tools/call",
            "params": {"name": "write_file", "arguments": {"path": "big.txt", "content": big_write}}
        }))
        .await;
    assert_eq!(big_resp.1["result"]["isError"], json!(true));

    let disabled_resp = srv
        .handle_rpc(&json!({
            "jsonrpc": "2.0", "id": 6, "method": "tools/call",
            "params": {"name": "run_command", "arguments": {"command": "echo hi"}}
        }))
        .await;
    assert_eq!(disabled_resp.1["result"]["isError"], json!(true));
    assert!(
        disabled_resp.1["result"]["content"][0]["text"]
            .as_str()
            .unwrap()
            .contains("shell_tool_disabled")
    );

    let list_resp = srv
        .handle_rpc(&json!({
            "jsonrpc": "2.0", "id": 7, "method": "tools/call",
            "params": {"name": "list_dir", "arguments": {"path": "src"}}
        }))
        .await;
    assert_eq!(
        list_resp.1["result"]["content"][0]["text"].as_str(),
        Some(r#"["a.txt"]"#)
    );

    let root_list = srv
        .handle_rpc(&json!({
            "jsonrpc": "2.0", "id": 71, "method": "tools/call",
            "params": {"name": "list_dir", "arguments": {"path": "."}}
        }))
        .await;
    assert_eq!(
        root_list.1["result"]["content"][0]["text"].as_str(),
        Some(r#"["seed.txt","src/"]"#)
    );

    let trailing_resp = srv
        .handle_rpc(&json!({
            "jsonrpc": "2.0", "id": 8, "method": "tools/call",
            "params": {"name": "write_file", "arguments": {"path": "report.txt ", "content": "trailing"}}
        }))
        .await;
    assert_eq!(trailing_resp.1["result"]["isError"], json!(false));
    assert!(dir.path().join("report.txt ").is_file());
    assert!(!dir.path().join("report.txt").exists());
}

pub(super) async fn collect_pages(
    srv: &WorkerMcpServer,
    name: &str,
    args: Value,
    id: &str,
) -> String {
    let mut reply = tool_call(srv, name, args).await;
    let mut result = String::new();
    let mut total = None;
    let mut page = 1;
    loop {
        let (header, content) = reply.split_once("--- answer ---\n").unwrap();
        assert!(content.len() <= 8000);
        result.push_str(content);
        let mut lines = header.lines();
        assert_eq!(lines.next().unwrap(), format!("answer_id: {id}"));
        let (number, count) = lines
            .next()
            .unwrap()
            .strip_prefix("page: ")
            .unwrap()
            .split_once(" of ")
            .unwrap();
        assert_eq!(number.parse::<usize>().unwrap(), page);
        let count = count.parse::<usize>().unwrap();
        assert_eq!(*total.get_or_insert(count), count);
        if page == count {
            assert_eq!(lines.next(), None);
            assert!(page > 1);
            return result;
        }
        let next = lines
            .next()
            .unwrap()
            .strip_prefix("next: read_page ")
            .unwrap();
        let args: Value = serde_json::from_str(next).unwrap();
        assert_eq!(args, json!({"answer_id":id,"page":page+1}));
        assert_eq!(lines.next(), None);
        reply = tool_call(srv, "read_page", args).await;
        page += 1;
    }
}

#[tokio::test]
async fn list_dir_pages_reassemble_the_sorted_json_list() {
    let dir = tempfile::tempdir().unwrap();
    let srv = WorkerMcpServer::new(WorkspaceJail::new(dir.path()).unwrap());
    let mut names = Vec::new();
    for i in 0..300 {
        let name = format!("{i:03}{}", "🌍".repeat(20));
        fs::write(dir.path().join(&name), "").unwrap();
        names.push(name);
    }
    let actual = collect_pages(&srv, "list_dir", json!({}), "a1").await;
    assert_eq!(actual, serde_json::to_string(&names).unwrap());
}

#[tokio::test]
async fn short_answers_keep_their_exact_json() {
    let dir = tempfile::tempdir().unwrap();
    let srv = WorkerMcpServer::new(WorkspaceJail::new(dir.path()).unwrap());
    let prefix = r#"{"matches":[{"path":"file","line":1,"text":""#;
    let suffix = r#""}]}"#;
    let line = "x".repeat(8000 - prefix.len() - suffix.len());
    fs::write(dir.path().join("file"), &line).unwrap();
    assert_eq!(tool_call(&srv, "list_dir", json!({})).await, r#"["file"]"#);
    assert_eq!(
        tool_call(&srv, "search_files", json!({"pattern":"x"})).await,
        format!("{prefix}{line}{suffix}")
    );
}

#[tokio::test]
async fn read_page_keeps_only_the_last_sixteen_long_answers() {
    let dir = tempfile::tempdir().unwrap();
    let srv = WorkerMcpServer::new(WorkspaceJail::new(dir.path()).unwrap());
    for i in 1..=17 {
        fs::write(dir.path().join("file"), format!("{}{i}", "x".repeat(8000))).unwrap();
        tool_call(&srv, "search_files", json!({"pattern":"x"})).await;
    }
    for id in ["a1", "a18"] {
        let (_, reply) = srv
            .handle_rpc(&json!({"id":1,"method":"tools/call",
            "params":{"name":"read_page","arguments":{"answer_id":id,"page":2}}}))
            .await;
        assert_eq!(reply["result"]["isError"], true);
        let error = reply["result"]["content"][0]["text"].as_str().unwrap();
        assert!(
            error.contains("answer_unknown") && error.contains("16"),
            "{error}"
        );
    }
    tool_call(&srv, "list_dir", json!({})).await;
    let page = tool_call(
        &srv.clone(),
        "read_page",
        json!({"answer_id":"a2","page":2}),
    )
    .await;
    assert!(page.starts_with("answer_id: a2\npage: 2 of 2\n"));
    assert!(page.ends_with(r#"2"}]}"#));
}

#[tokio::test]
async fn search_files_reports_incomplete_when_match_bound_reached() {
    let dir = tempfile::tempdir().unwrap();
    let exact_dir = dir.path().join("exact_dir");
    fs::create_dir_all(&exact_dir).unwrap();
    let mut exact_lines = String::new();
    let mut expected_exact = Vec::with_capacity(200);
    for i in 0..200 {
        exact_lines.push_str(&format!("exact line {i}\n"));
        expected_exact.push(format!(
            r#"{{"path":"exact_dir/exact.txt","line":{},"text":"exact line {i}"}}"#,
            i + 1
        ));
    }
    fs::write(exact_dir.join("exact.txt"), exact_lines).unwrap();

    let over_dir = dir.path().join("over_dir");
    fs::create_dir_all(&over_dir).unwrap();
    let mut over_lines = String::new();
    let mut expected_over_prefix = Vec::with_capacity(200);
    for i in 0..201 {
        over_lines.push_str(&format!("needle line {i}\n"));
        if i < 200 {
            expected_over_prefix.push(json!({
                "path": "over_dir/many.txt",
                "line": i + 1,
                "text": format!("needle line {i}"),
            }));
        }
    }
    fs::write(over_dir.join("many.txt"), over_lines).unwrap();

    let srv = WorkerMcpServer::new(WorkspaceJail::new(dir.path()).unwrap());
    let exact = collect_pages(
        &srv,
        "search_files",
        json!({"pattern":"exact line","path":"exact_dir"}),
        "a1",
    )
    .await;
    assert_eq!(
        exact,
        format!(r#"{{"matches":[{}]}}"#, expected_exact.join(","))
    );

    let over = collect_pages(
        &srv,
        "search_files",
        json!({"pattern":"needle","path":"over_dir"}),
        "a2",
    )
    .await;
    let parsed: Value = serde_json::from_str(&over).unwrap();
    assert_eq!(parsed["matches"], Value::Array(expected_over_prefix));
    assert_eq!(
        parsed["incomplete"],
        json!({
            "matches": 200,
            "files_scanned": 1,
            "hit_match_limit": true,
            "hit_file_limit": false,
            "hit_dir_entry_limit": false,
            "skipped_files": 0,
            "skipped_non_utf8_paths": 0,
            "excluded_dirs_skipped": 0
        })
    );
}

#[tokio::test]
async fn search_files_searches_regular_file_named_target_and_skips_excluded_dirs() {
    let dir = tempfile::tempdir().unwrap();
    fs::create_dir_all(dir.path().join("target")).unwrap();
    fs::write(dir.path().join("target/generated.rs"), "needle inside dir").unwrap();

    let srv = WorkerMcpServer::new(WorkspaceJail::new(dir.path()).unwrap());
    fs::create_dir_all(dir.path().join("nested")).unwrap();
    let write_resp = srv
        .handle_rpc(&json!({
            "jsonrpc": "2.0", "id": 1, "method": "tools/call",
            "params": {"name": "write_file", "arguments": {"path": "nested/target", "content": "needle inside regular file"}}
        }))
        .await;
    assert_eq!(write_resp.1["result"]["isError"], json!(false));

    let resp = srv
        .handle_rpc(&json!({
            "jsonrpc": "2.0", "id": 2, "method": "tools/call",
            "params": {"name": "search_files", "arguments": {"pattern": "needle"}}
        }))
        .await;
    let text = resp.1["result"]["content"][0]["text"].as_str().unwrap();
    let parsed: Value = serde_json::from_str(text).unwrap();
    assert_eq!(
        parsed,
        json!({
            "matches": [{
                "path": "nested/target",
                "line": 1,
                "text": "needle inside regular file"
            }],
            "scope_note": {
                "excluded_dirs_skipped": 1,
                "excluded_dirs": [".git", "target"]
            }
        })
    );
}

#[tokio::test]
async fn run_command_returns_failure_first_and_all_pages_in_write_order() {
    let dir = tempfile::tempdir().unwrap();
    let srv = WorkerMcpServer::with_shell(WorkspaceJail::new(dir.path()).unwrap(), true);
    let command = "i=0; while [ $i -lt 2000 ]; do printf 'passed test %s\\n' \"$i\"; i=$((i+1)); done; printf 'failed test\\n' >&2; exit 1";
    let last = tool_call(&srv, "run_command", json!({"command":command})).await;
    assert!(last.contains("state: exit_code=1\n"), "{last}");
    assert!(output(&last).ends_with("failed test\n"));
    let pages: usize = last
        .lines()
        .nth(2)
        .unwrap()
        .split_once(" of ")
        .unwrap()
        .1
        .parse()
        .unwrap();
    assert!(pages > 1);
    let mut args = next_call(&last);
    let mut combined = String::new();
    for page in 1..pages {
        assert_eq!(args, json!({"command_id":"c1","page":page}));
        let answer = tool_call(&srv, "read_command", args).await;
        assert!(answer.contains(&format!("page: {page} of {pages}\n")));
        assert!(output(&answer).len() <= 8000);
        combined.push_str(output(&answer));
        if page + 1 < pages {
            args = next_call(&answer);
        } else {
            break;
        }
    }
    combined.push_str(output(&last));
    let expected = (0..2000)
        .map(|i| format!("passed test {i}\n"))
        .collect::<String>()
        + "failed test\n";
    assert_eq!(combined, expected);
}

#[tokio::test]
async fn command_pages_keep_utf8_and_count_invalid_bytes() {
    let dir = tempfile::tempdir().unwrap();
    let srv = WorkerMcpServer::with_shell(WorkspaceJail::new(dir.path()).unwrap(), true);
    let last = tool_call(
        &srv,
        "run_command",
        json!({
            "command":"printf '%07999d' 0; printf '🌍' >&2; printf '\\377\\300\\200Z'"
        }),
    )
    .await;
    assert_eq!(output(&last), "🌍???Z");
    assert!(last.contains("invalid_utf8_bytes: 3\n"));
    let first = tool_call(&srv, "read_command", next_call(&last)).await;
    assert_eq!(output(&first), format!("{:07999}", 0));
}

#[tokio::test]
async fn command_pages_stay_within_limit_after_a_split_character() {
    let dir = tempfile::tempdir().unwrap();
    let srv = WorkerMcpServer::with_shell(WorkspaceJail::new(dir.path()).unwrap(), true);
    let last = tool_call(
        &srv,
        "run_command",
        json!({
            "command":"printf '%07999d' 0; printf '🌍' >&2; printf '%08000d' 1"
        }),
    )
    .await;
    let first = tool_call(&srv, "read_command", next_call(&last)).await;
    let second = tool_call(&srv, "read_command", next_call(&first)).await;
    let pages = [output(&first), output(&second), output(&last)];
    assert!(pages.iter().all(|text| text.len() <= 8000));
    assert_eq!(pages.concat(), format!("{:07999}🌍{:08000}", 0, 1));
}

#[tokio::test]
async fn shell_tools_are_advertised_and_enabled_together() {
    let dir = tempfile::tempdir().unwrap();
    for enabled in [false, true] {
        let srv = WorkerMcpServer::with_shell(WorkspaceJail::new(dir.path()).unwrap(), enabled);
        let (_, body) = srv
            .handle_rpc(&json!({"jsonrpc":"2.0","id":1,"method":"tools/list"}))
            .await;
        let tools = body["result"]["tools"].as_array().unwrap();
        let names = WorkerMcpServer::tool_names_for(enabled);
        assert!(names.iter().any(|name| name == "read_page"));
        assert!(tools.iter().any(|tool| tool["name"] == "read_page"));
        for name in ["run_command", "read_command", "stop_command"] {
            assert_eq!(names.iter().any(|tool| tool == name), enabled);
            assert_eq!(tools.iter().any(|tool| tool["name"] == name), enabled);
            if !enabled {
                let (_, reply) = srv
                    .handle_rpc(&json!({"jsonrpc":"2.0","id":2,"method":"tools/call",
                    "params":{"name":name,"arguments":{"command_id":"c1"}}}))
                    .await;
                assert_eq!(reply["result"]["isError"], true);
                assert!(
                    reply["result"]["content"][0]["text"]
                        .as_str()
                        .unwrap()
                        .contains("shell_tool_disabled")
                );
            }
        }
    }
}

#[tokio::test]
async fn invoke_rejects_near_limit_request_after_attaching_default_mcp_tools_before_connect() {
    let dir = tempfile::tempdir().unwrap();
    let mut req = InvokeRequest {
        family: "agy".into(),
        model: None,
        mode: Mode::McpBridge,
        prompt: "check".into(),
        system_prompt_append: None,
        json_schema: None,
        timeout_secs: None,
        mcp_tools: vec![],
    };
    let baseline_len = serde_json::to_vec(&ClientFrame::Invoke(req.clone()))
        .unwrap()
        .len();
    let pad_len = MAX_NDJSON_FRAME_BYTES - baseline_len - 40;
    req.json_schema = Some(json!({ "pad": "x".repeat(pad_len) }));
    // Without default mcp_tools, frame fits under MAX_NDJSON_FRAME_BYTES:
    let raw_len = serde_json::to_vec(&ClientFrame::Invoke(req.clone()))
        .unwrap()
        .len();
    assert!(raw_len <= MAX_NDJSON_FRAME_BYTES, "raw_len={raw_len}");

    // Nonexistent socket proves rejection happens cleanly before UnixStream::connect.
    let missing_sock = dir.path().join("does-not-exist.sock");
    let err = HarnessClient::invoke(&missing_sock, dir.path(), None, req)
        .await
        .unwrap_err();
    assert!(
        matches!(err, HarnessError::InvalidInput(_)),
        "expected local InvalidInput before connect, got: {err}"
    );
}

#[tokio::test]
async fn search_files_aborts_early_when_reply_exceeds_frame_budget() {
    let dir = tempfile::tempdir().unwrap();
    let line_payload = format!("needle {}\n", "x".repeat(1_950_000));
    // 15 files (~29 MiB total) exceed MAX_SEARCH_ENCODED_BYTES around the 9th file.
    for i in 0..15 {
        fs::write(dir.path().join(format!("big-{i:02}.txt")), &line_payload).unwrap();
    }
    let srv = WorkerMcpServer::new(WorkspaceJail::new(dir.path()).unwrap());
    let search_args = json!({ "pattern": "needle" });
    let err = srv.tool_search_files(&search_args).unwrap_err();
    assert!(
        matches!(err, HarnessError::ResponseTooLarge),
        "expected ResponseTooLarge when search matches exceed frame budget, got: {err}"
    );

    let rpc = srv
        .handle_rpc(&json!({
            "jsonrpc": "2.0",
            "id": 91,
            "method": "tools/call",
            "params": { "name": "search_files", "arguments": { "pattern": "needle" } }
        }))
        .await;
    assert_eq!(rpc.0, 200);
    assert_eq!(
        rpc.1,
        json!({
            "jsonrpc": "2.0",
            "id": 91,
            "error": { "code": -32000, "message": "tool_response_too_large" }
        })
    );
}

#[tokio::test]
async fn edit_file_rejects_overlapping_target_ambiguity() {
    let dir = tempfile::tempdir().unwrap();
    let file = dir.path().join("blank.txt");
    fs::write(&file, "a\n\n\nb").unwrap();
    let multi = dir.path().join("utf8.txt");
    fs::write(&multi, "ééé").unwrap();
    let srv = WorkerMcpServer::new(WorkspaceJail::new(dir.path()).unwrap());

    let blank_resp = srv
        .handle_rpc(&json!({
            "jsonrpc": "2.0",
            "id": 1,
            "method": "tools/call",
            "params": {
                "name": "edit_file",
                "arguments": { "path": "blank.txt", "target": "\n\n", "replacement": "\n" }
            }
        }))
        .await;
    assert_eq!(blank_resp.1["result"]["isError"], json!(true));
    assert!(
        blank_resp.1["result"]["content"][0]["text"]
            .as_str()
            .unwrap()
            .contains("target_ambiguous")
    );
    assert_eq!(fs::read_to_string(&file).unwrap(), "a\n\n\nb");

    let utf8_resp = srv
        .handle_rpc(&json!({
            "jsonrpc": "2.0",
            "id": 2,
            "method": "tools/call",
            "params": {
                "name": "edit_file",
                "arguments": { "path": "utf8.txt", "target": "éé", "replacement": "x" }
            }
        }))
        .await;
    assert_eq!(utf8_resp.1["result"]["isError"], json!(true));
    assert!(
        utf8_resp.1["result"]["content"][0]["text"]
            .as_str()
            .unwrap()
            .contains("target_ambiguous")
    );
    assert_eq!(fs::read_to_string(&multi).unwrap(), "ééé");
}

#[tokio::test]
async fn parse_run_command_args_rejects_invalid_waits_and_old_arguments() {
    for (args, wait) in [
        (json!({"command":"echo ok"}), 30),
        (json!({"command":"echo ok","wait_secs":0}), 0),
        (json!({"command":"echo ok","wait_secs":50}), 50),
    ] {
        assert_eq!(parse_run_command_args(&args).unwrap(), ("echo ok", wait));
    }
    for bad in [
        json!(51),
        json!(-1),
        json!("30"),
        json!(1.5),
        json!(true),
        json!(null),
    ] {
        assert!(parse_run_command_args(&json!({"command":"echo ok","wait_secs":bad})).is_err());
    }
    let dir = tempfile::tempdir().unwrap();
    let srv = WorkerMcpServer::with_shell(WorkspaceJail::new(dir.path()).unwrap(), true);
    let (_, resp) = srv
        .handle_rpc(&json!({
            "jsonrpc":"2.0", "id":1, "method":"tools/call",
            "params":{"name":"run_command","arguments":{"command":"touch marker","timeout_secs":1}}
        }))
        .await;
    assert_eq!(resp["result"]["isError"], true);
    assert!(
        resp["result"]["content"][0]["text"]
            .as_str()
            .unwrap()
            .contains("wait_secs")
    );
    assert!(!dir.path().join("marker").exists());
}

#[tokio::test]
async fn search_files_bounds_large_directory_enumeration() {
    let dir = tempfile::tempdir().unwrap();
    for i in 0..(MAX_SEARCH_DIR_ENTRIES + 5) {
        fs::write(dir.path().join(format!("f-{i:04}.txt")), "needle").unwrap();
    }
    let srv = WorkerMcpServer::new(WorkspaceJail::new(dir.path()).unwrap());
    let resp = srv
        .handle_rpc(&json!({
            "jsonrpc": "2.0",
            "id": 1,
            "method": "tools/call",
            "params": { "name": "search_files", "arguments": { "pattern": "needle" } }
        }))
        .await;
    assert_eq!(resp.1["result"]["isError"], json!(false));
    let text = resp.1["result"]["content"][0]["text"].as_str().unwrap();
    let parsed: Value = serde_json::from_str(text).unwrap();
    assert_eq!(
        parsed,
        json!({
            "matches": [],
            "incomplete": {
                "matches": 0,
                "files_scanned": 0,
                "hit_match_limit": false,
                "hit_file_limit": false,
                "hit_dir_entry_limit": true,
                "skipped_files": 0,
                "skipped_non_utf8_paths": 0,
                "excluded_dirs_skipped": 0
            }
        })
    );
}

#[tokio::test]
async fn read_file_validates_line_bounds_through_tool_handler() {
    let dir = tempfile::tempdir().unwrap();
    fs::write(dir.path().join("sample.txt"), "l1\nl2\nl3\nl4\n").unwrap();
    let srv = WorkerMcpServer::new(WorkspaceJail::new(dir.path()).unwrap());
    let srv_ref = &srv;
    let call = |args: Value| async move {
        srv_ref
            .handle_rpc(&json!({
                "jsonrpc": "2.0",
                "id": 1,
                "method": "tools/call",
                "params": { "name": "read_file", "arguments": args }
            }))
            .await
    };

    let (_, full) = call(json!({ "path": "sample.txt" })).await;
    assert_eq!(full["result"]["isError"], json!(false));
    assert_eq!(
        full["result"]["content"][0]["text"],
        json!("l1\nl2\nl3\nl4\n")
    );

    let (_, slice) = call(json!({ "path": "sample.txt", "start_line": 2, "end_line": 3 })).await;
    assert_eq!(slice["result"]["isError"], json!(false));
    assert_eq!(slice["result"]["content"][0]["text"], json!("l2\nl3"));

    for bad in [
        json!({ "path": "sample.txt", "start_line": "20" }),
        json!({ "path": "sample.txt", "start_line": 0 }),
        json!({ "path": "sample.txt", "end_line": -1 }),
        json!({ "path": "sample.txt", "end_line": null }),
        json!({ "path": "sample.txt", "start_line": 3, "end_line": 2 }),
    ] {
        let (_, resp) = call(bad.clone()).await;
        assert_eq!(
            resp["result"]["isError"],
            json!(true),
            "expected validation error for {bad}, got: {resp}"
        );
        let msg = resp["result"]["content"][0]["text"].as_str().unwrap();
        assert!(!msg.contains("l4"), "must not return full file for {bad}");
    }
}

#[tokio::test]
async fn directory_tools_reject_non_string_path_and_default_only_when_omitted() {
    let dir = tempfile::tempdir().unwrap();
    let sub = dir.path().join("sub");
    fs::create_dir_all(&sub).unwrap();
    fs::write(dir.path().join("root.txt"), "needle\n").unwrap();
    fs::write(sub.join("nested.txt"), "needle\n").unwrap();
    let srv = WorkerMcpServer::new(WorkspaceJail::new(dir.path()).unwrap());

    for (tool, extra_args) in [
        ("list_dir", json!({})),
        ("search_files", json!({"pattern": "needle"})),
    ] {
        let mut omitted = extra_args.as_object().unwrap().clone();
        let (_, resp) = srv
            .handle_rpc(&json!({
                "jsonrpc": "2.0",
                "id": 1,
                "method": "tools/call",
                "params": { "name": tool, "arguments": Value::Object(omitted.clone()) }
            }))
            .await;
        assert_eq!(
            resp["result"]["isError"],
            json!(false),
            "{tool} omitted failed: {resp}"
        );
        let text = resp["result"]["content"][0]["text"].as_str().unwrap();
        assert!(
            text.contains("root.txt"),
            "expected root scope for {tool}, got: {text}"
        );

        omitted.insert("path".into(), json!("sub"));
        let (_, sub_resp) = srv
            .handle_rpc(&json!({
                "jsonrpc": "2.0",
                "id": 2,
                "method": "tools/call",
                "params": { "name": tool, "arguments": Value::Object(omitted.clone()) }
            }))
            .await;
        assert_eq!(
            sub_resp["result"]["isError"],
            json!(false),
            "{tool} sub failed: {sub_resp}"
        );
        let sub_text = sub_resp["result"]["content"][0]["text"].as_str().unwrap();
        assert!(
            !sub_text.contains("root.txt"),
            "{tool} sub leaked root: {sub_text}"
        );

        for bad_path in [
            json!(["sub"]),
            json!(123),
            json!(true),
            json!({}),
            json!(null),
        ] {
            let mut bad_args = extra_args.as_object().unwrap().clone();
            bad_args.insert("path".into(), bad_path.clone());
            let (_, err_resp) = srv
                .handle_rpc(&json!({
                    "jsonrpc": "2.0",
                    "id": 3,
                    "method": "tools/call",
                    "params": { "name": tool, "arguments": Value::Object(bad_args) }
                }))
                .await;
            assert_eq!(
                err_resp["result"]["isError"],
                json!(true),
                "{tool} must reject non-string path {bad_path}, got: {err_resp}"
            );
            let err_msg = err_resp["result"]["content"][0]["text"].as_str().unwrap();
            assert!(
                err_msg.contains("'path' must be a string"),
                "unexpected message for {tool} with {bad_path}: {err_msg}"
            );
        }
    }
}
