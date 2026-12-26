use super::{tool_validation::collect_pages, *};
use tokio::io::AsyncReadExt;

async fn worker(
    root: &Path,
    dirs: &[&Path],
    read_only: bool,
    config: Value,
) -> Result<WorkerMcpServer> {
    WorkerMcpServer::with_options(
        WorkspaceJail::new(root)?,
        false,
        read_only,
        dirs.iter().map(WorkspaceJail::new).collect::<Result<_>>()?,
        Some(&config.to_string()),
        std::future::pending(),
    )
    .await
}

async fn call(worker: &WorkerMcpServer, name: &str, args: Value) -> Value {
    worker
        .handle_rpc(&json!({"jsonrpc":"2.0","id":"client","method":"tools/call",
        "params":{"name":name,"arguments":args}}))
        .await
        .1["result"]
        .clone()
}

async fn tools(worker: &WorkerMcpServer) -> Value {
    worker
        .handle_rpc(&json!({"jsonrpc":"2.0","id":1,"method":"tools/list"}))
        .await
        .1["result"]["tools"]
        .clone()
}

#[tokio::test]
async fn read_only_hides_and_refuses_both_writes() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("note");
    fs::write(&path, "old").unwrap();
    let server = worker(dir.path(), &[], true, json!({"mcpServers":{}}))
        .await
        .unwrap();
    assert_eq!(
        tool_names(tools(&server).await.as_array().unwrap()),
        ["read_file", "list_dir", "search_files", "read_page"]
    );
    for (name, args) in [
        ("write_file", json!({"path":"note","content":"new"})),
        (
            "edit_file",
            json!({"path":"note","target":"old","replacement":"new"}),
        ),
    ] {
        assert_eq!(
            call(&server, name, args).await,
            json!({"isError":true,"content":[{"type":"text","text":"read_only"}]})
        );
    }
    assert_eq!(fs::read_to_string(path).unwrap(), "old");
}

#[tokio::test]
async fn read_dirs_return_reusable_paths_and_confine_links_and_writes() {
    let root = tempfile::tempdir().unwrap();
    let inputs = tempfile::tempdir().unwrap();
    let other = tempfile::tempdir().unwrap();
    let dir = inputs.path().canonicalize().unwrap();
    let note = dir.join("note");
    fs::write(&note, "outside").unwrap();
    fs::write(root.path().join("note"), "inside").unwrap();
    fs::create_dir(root.path().join("src")).unwrap();
    fs::write(root.path().join("src/file"), "source").unwrap();
    fs::write(other.path().join("note"), "second").unwrap();
    let server = worker(
        root.path(),
        &[other.path(), &dir],
        false,
        json!({"mcpServers":{}}),
    )
    .await
    .unwrap();
    let listed: Value =
        serde_json::from_str(&tool_call(&server, "list_dir", json!({"path":dir})).await).unwrap();
    let found: Value = serde_json::from_str(
        &tool_call(
            &server,
            "search_files",
            json!({"path":dir,"pattern":"outside"}),
        )
        .await,
    )
    .unwrap();
    assert_eq!(listed, json!([note]));
    let workspace: Value =
        serde_json::from_str(&tool_call(&server, "list_dir", json!({"path":"src"})).await).unwrap();
    assert_eq!(workspace, json!(["src/file"]));
    assert_eq!(
        tool_call(&server, "read_file", json!({"path":workspace[0]})).await,
        "source"
    );
    assert_eq!(found["matches"][0]["path"], json!(note));
    for path in [&listed[0], &found["matches"][0]["path"]] {
        assert_eq!(
            tool_call(&server, "read_file", json!({"path":path})).await,
            "outside"
        );
    }
    assert_eq!(
        tool_call(&server, "read_file", json!({"path":"note"})).await,
        "inside"
    );
    assert_eq!(
        tool_call(
            &server,
            "read_file",
            json!({"path":other.path().join("note")})
        )
        .await,
        "second"
    );
    std::os::unix::fs::symlink(root.path(), dir.join("escape")).unwrap();
    for (name, args) in [
        ("read_file", json!({"path":dir.join("escape/note")})),
        ("list_dir", json!({"path":dir.join("escape")})),
        (
            "search_files",
            json!({"path":dir.join("escape"),"pattern":"inside"}),
        ),
        ("read_file", json!({"path":dir.join("../note")})),
        ("write_file", json!({"path":note,"content":"new"})),
        (
            "edit_file",
            json!({"path":note,"target":"outside","replacement":"new"}),
        ),
    ] {
        assert_eq!(call(&server, name, args).await["isError"], true);
    }
    assert_eq!(fs::read_to_string(note).unwrap(), "outside");
}

const SCRIPT: &str = r#"
set -eu
read_line() { IFS= read -r line; }
request() {
    read_line
    case "$line" in *"\"method\":\"$1\""*) ;; *) exit 1;; esac
    id=$(printf '%s' "$line" | sed 's/.*"id":\([0-9]*\).*/\1/')
}
reply() { printf '{"jsonrpc":"2.0","id":%s,"result":%s}\n' "$id" "$1"; }
test "$PWD" = "$ROOT"
test -z "$(printenv | grep -vE '^(HOME|PATH|TMPDIR|ROOT|PWD|SHLVL|_|OLDPWD)=')"
request initialize
case "$line" in *'"protocolVersion":"2024-11-05"'*) ;; *) exit 1;; esac
printf '%s\n' '{"jsonrpc":"2.0","id":"p","method":"ping"}'
read_line
case "$line" in *'"id":"p"'*'"result":{}'*) ;; *) exit 1;; esac
printf '%s\n' '{"jsonrpc":"2.0","id":"q","method":"other"}'
read_line
case "$line" in *'"code":-32601'*'"id":"q"'*) ;; *) exit 1;; esac
reply '{}'
read_line
case "$line" in *'"method":"notifications/initialized"'*) ;; *) exit 1;; esac
request tools/list
reply "{\"tools\":[{\"name\":\"$1\",\"description\":\"lookup\",\"inputSchema\":{\"type\":\"object\"}}],\"nextCursor\":\"next\"}"
request tools/list
case "$line" in *'"cursor":"next"'*) ;; *) exit 1;; esac
reply '{"tools":[{"name":"more","inputSchema":{}}]}'
while request tools/call; do
    case "$line" in
        *'"mode":"pair"'*) first=$id; request tools/call; reply '{"value":2}'; id=$first; reply '{"value":1}';;
        *'"mode":"long"'*) reply "{\"isError\":false,\"content\":[{\"type\":\"text\",\"text\":\"$(printf '%08000d' 0)\"},{\"type\":\"text\",\"text\":\"tail\"}]}";;
        *'"mode":"mixed"'*) reply "{\"content\":[{\"type\":\"text\",\"text\":\"$(printf '%08001d' 0)\"},{\"type\":\"image\",\"data\":\"AA==\"}]}";;
        *'"mode":"end"'*) exit 0;;
        *'"mode":"last"'*) reply '{"value":"last"}'; exit 0;;
        *'"mode":"oversize"'*) printf '%016777217d' 0; read_line;;
        *) reply '{"content":[{"type":"text","text":"ok"}],"extra":42}';;
    esac
done
"#;

fn spec(root: &Path, name: &str) -> Value {
    json!({"type":"stdio","command":"/bin/sh","args":["-c",SCRIPT,"fixture",name],
        "env":{"ROOT":root.canonicalize().unwrap()}})
}

#[tokio::test]
async fn stdio_discovery_reverse_replies_pages_and_server_exit() {
    let dir = tempfile::tempdir().unwrap();
    let server = worker(
        dir.path(),
        &[],
        true,
        json!({"mcpServers":{"fathom":spec(dir.path(),"find")}}),
    )
    .await
    .unwrap();
    let definitions = tools(&server).await;
    assert_eq!(
        definitions[4],
        json!({"name":"find","description":"lookup","inputSchema":{"type":"object"}})
    );
    assert_eq!(definitions[5]["name"], "more");
    assert_eq!(
        tool_names(&server.definitions()),
        [
            "read_file",
            "list_dir",
            "search_files",
            "read_page",
            "find",
            "more"
        ]
    );
    assert_eq!(
        call(&server, "find", json!({})).await,
        json!({"content":[{"type":"text","text":"ok"}],"extra":42})
    );
    let pair = tokio::time::timeout(Duration::from_secs(5), async {
        tokio::join!(
            call(&server, "find", json!({"mode":"pair"})),
            call(&server, "more", json!({"mode":"pair"}))
        )
    })
    .await
    .unwrap();
    assert_eq!(pair, (json!({"value":1}), json!({"value":2})));
    assert_eq!(
        collect_pages(&server, "more", json!({"mode":"long"}), "a1").await,
        format!("{}\ntail", "0".repeat(8000))
    );
    assert_eq!(
        call(&server, "find", json!({"mode":"mixed"})).await,
        json!({"content":[{"type":"text","text":"0".repeat(8001)},{"type":"image","data":"AA=="}]})
    );
    for mode in ["end", "again"] {
        assert_eq!(
            call(&server, "find", json!({"mode":mode})).await,
            json!({"isError":true,"content":[{"type":"text","text":"tool_server_ended: fathom"}]})
        );
    }
    assert_eq!(tool_call(&server, "list_dir", json!({})).await, "[]");
}

#[tokio::test]
async fn oversized_line_ends_only_its_server() {
    let dir = tempfile::tempdir().unwrap();
    let server = worker(
        dir.path(),
        &[],
        true,
        json!({"mcpServers":{"fathom":spec(dir.path(),"find")}}),
    )
    .await
    .unwrap();
    let result = tokio::time::timeout(
        Duration::from_secs(5),
        call(&server, "find", json!({"mode":"oversize"})),
    )
    .await
    .unwrap();
    assert_eq!(result["content"][0]["text"], "tool_server_ended: fathom");
    assert_eq!(tool_call(&server, "list_dir", json!({})).await, "[]");
}

#[tokio::test]
async fn server_exit_preserves_its_last_reply() {
    let dir = tempfile::tempdir().unwrap();
    let server = worker(
        dir.path(),
        &[],
        true,
        json!({"mcpServers":{"fathom":spec(dir.path(),"find")}}),
    )
    .await
    .unwrap();
    assert_eq!(
        call(&server, "find", json!({"mode":"last"})).await,
        json!({"value":"last"})
    );
    assert_eq!(
        call(&server, "find", json!({})).await["content"][0]["text"],
        "tool_server_ended: fathom"
    );
}

#[tokio::test]
async fn config_rejects_invalid_servers_and_names_both_duplicate_owners() {
    let dir = tempfile::tempdir().unwrap();
    let root = dir.path();
    for (servers, expected) in [
        (
            json!({"a":spec(root,"read_file")}),
            "read_file from worker and a",
        ),
        (
            json!({"a":spec(root,"find"),"b":spec(root,"find")}),
            "find from a and b",
        ),
        (
            json!({"a":{"command":"/missing/fixture"}}),
            "cannot start a",
        ),
        (json!({"a":{"command":"x","type":"http"}}), "http"),
        (json!({"a":{"command":"x","extra":1}}), "extra"),
        (json!({"a":{"command":"x","type":null}}), "--mcp-config"),
        (
            Value::Object(
                (0..9)
                    .map(|i| (i.to_string(), json!({"command":"x"})))
                    .collect(),
            ),
            "at most 8",
        ),
        (json!({"a":{},"b":{}}), "command"),
    ] {
        let err = worker(root, &[], true, json!({"mcpServers":servers}))
            .await
            .err()
            .unwrap();
        assert!(
            matches!(err, HarnessError::InvalidInput(_)) && err.to_string().contains(expected),
            "{err}"
        );
    }
}

#[tokio::test]
async fn session_end_closes_server_descendant_fifo() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("alive");
    for path in [&path, &dir.path().join("gate")] {
        let fifo = std::ffi::CString::new(path.as_os_str().as_encoded_bytes()).unwrap();
        // SAFETY: the path is a live NUL-terminated string.
        assert_eq!(unsafe { libc::mkfifo(fifo.as_ptr(), 0o600) }, 0);
    }
    let mut reader = tokio::net::unix::pipe::OpenOptions::new()
        .open_receiver(&path)
        .unwrap();
    let mut fixture = spec(dir.path(), "find");
    fixture["args"][1] = json!(format!(
        "exec 3>alive; (printf R >&3; read x <gate) &\n{SCRIPT}"
    ));
    let server = worker(
        dir.path(),
        &[],
        true,
        json!({"mcpServers":{"fathom":fixture}}),
    )
    .await
    .unwrap();
    let mut byte = [0];
    tokio::time::timeout(Duration::from_secs(3), reader.read_exact(&mut byte))
        .await
        .unwrap()
        .unwrap();
    assert_eq!(byte, *b"R");
    let (tx, _rx) = mpsc::channel(1);
    ToolAnswers::new(server, tx).stop().await;
    assert_eq!(
        tokio::time::timeout(Duration::from_secs(3), reader.read(&mut byte))
            .await
            .unwrap()
            .unwrap(),
        0
    );
}
