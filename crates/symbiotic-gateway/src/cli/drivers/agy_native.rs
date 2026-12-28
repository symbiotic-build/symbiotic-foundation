//! `agy --input-format stream-json --output-format stream-json` driver. The caller gets the program's output byte
//! by byte. The gateway reads a copy of it for the usage and for the name of the stored session.

use super::{
    DriverContext, DriverOutcome, LatestUsage, NativeExit,
    agy_acp::StoredSession,
    agy_print::{AgyPrintEvent, parse_snake_usage, parse_stream_line},
    apply_isolated_env, prepare_agy_cwd, record_latest_usage, wait_cancelled, write_private_file,
};
use crate::records::CliUsage;
use serde_json::{Map, Value, json};
#[cfg(unix)]
use std::os::unix::process::ExitStatusExt;
use std::{collections::BTreeMap, path::Path, process::Stdio, time::Instant};
use symbiotic_harness::protocol::{InvokeRequest, Mode, ServerFrame, UsageReport};
use tokio::{
    io::{AsyncReadExt, AsyncWriteExt},
    process::{Child, ChildStderr, ChildStdin, ChildStdout, Command},
    sync::watch,
};

/// Switches of every call, also for `scripts/agy-marker-test.py`. The prompt goes to standard input: a command
/// line may hold 128 KiB on Linux, and every user of the host can read it.
const ARGS: &str = include_str!("agy_native.args");

/// Session settings of every call, also for the marker test. `agy` asks nobody in this mode, so the worker's tools
/// need an allow rule. The deny rules are the second line behind the agent without own tools: `agy` otherwise
/// follows the settings of the host, which may allow its own tools, and a deny rule wins over them.
const SETTINGS: &str = include_str!("agy_native_settings.json");

/// Maximum raw byte slice per `ServerFrame::Stdout` / `ServerFrame::Stderr` frame.
/// 64 KiB raw encodes to ~85 KiB base64 JSON, well below `MAX_NDJSON_FRAME_BYTES` (16 MiB).
pub(crate) const NATIVE_STREAM_CHUNK_BYTES: usize = 64 * 1024;

/// Longest output line that the gateway reads for itself. The caller gets longer lines as well.
pub(crate) const MAX_READ_LINE_BYTES: usize = 1024 * 1024;

fn build_command(
    ctx: &DriverContext,
    req: &InvokeRequest,
    cwd: &Path,
    schema_path: Option<&Path>,
) -> Command {
    let mut cmd = Command::new(&ctx.binary);
    cmd.args(ARGS.lines())
        .arg("--settings")
        .arg(SETTINGS.trim())
        .arg("--log-file")
        .arg(ctx.runtime_dir.join("agy-native.log"));
    if let Some(model) = req.model.as_deref().or(ctx.default_model.as_deref()) {
        cmd.arg("--model").arg(model);
    }
    if let Some(schema) = schema_path {
        cmd.arg("--json-schema").arg(schema);
    }
    cmd.current_dir(cwd)
        .stdin(Stdio::piped())
        .stdout(Stdio::piped())
        .stderr(Stdio::piped())
        .kill_on_drop(true);
    apply_isolated_env(&mut cmd, ctx, &[]);
    #[cfg(unix)]
    cmd.process_group(0);
    cmd
}

/// Give the worker's tools to the session. `eager` puts their descriptions into the model's context. By default
/// the model gets only their names and must open a file for the rest, which the agent here cannot do.
fn write_tool_config(ctx: &DriverContext, req: &InvokeRequest, cwd: &Path) -> Result<(), String> {
    let Some(endpoint) = &ctx.mcp_endpoint else {
        return Ok(());
    };
    let tools: Map<String, Value> = req
        .mcp_tools
        .iter()
        .map(|name| (name.clone(), json!({ "eager": true })))
        .collect();
    let config = json!({ "mcpServers": { "worker": {
        "serverUrl": endpoint.url,
        "headers": { "Authorization": format!("Bearer {}", endpoint.bearer_token) },
        "tools": tools,
    }}});
    write_private_file(
        &cwd.join(".agents/mcp_config.json"),
        config.to_string().as_bytes(),
    )
}

/// Start `agy` for one call, with its working folder, the worker's tools and the schema.
pub(crate) fn start(ctx: &DriverContext, req: &InvokeRequest) -> Result<Child, String> {
    let cwd = prepare_agy_cwd(&ctx.runtime_dir)?;
    write_tool_config(ctx, req, &cwd)?;
    let schema = ctx.runtime_dir.join("agy-output-schema.json");
    if let Some(content) = &req.json_schema {
        write_private_file(&schema, content.to_string().as_bytes())?;
    }
    build_command(
        ctx,
        req,
        &cwd,
        req.json_schema.as_ref().map(|_| schema.as_path()),
    )
    .spawn()
    .map_err(|e| format!("spawn {}: {e}", ctx.binary.display()))
}

/// The prompt as `agy` reads it. These modes have no switch for an addition to the system prompt, so it stands
/// before the prompt.
pub(crate) fn prompt_message(req: &InvokeRequest) -> String {
    let prompt = match &req.system_prompt_append {
        Some(sys) if !sys.is_empty() => format!("{sys}\n\n{}", req.prompt),
        _ => req.prompt.clone(),
    };
    json!({ "event": "user", "message": { "content": prompt } }).to_string() + "\n"
}

/// Write the prompt and close the stream, so `agy` ends after this one turn. A failure needs no report here: `agy`
/// has then ended, and its exit code tells the caller.
pub(crate) async fn send_prompt(stdin: Option<ChildStdin>, message: String) {
    if let Some(mut stdin) = stdin {
        let _ = stdin.write_all(message.as_bytes()).await;
    }
}

/// What the gateway reads from its copy of the output: the name of the stored session from the first line and the
/// usage. A final line holds the sum of the whole call. Without one, the finished steps count.
struct OutputReader<'a> {
    line: Vec<u8>,
    too_long: bool,
    stored: &'a mut StoredSession,
    latest: &'a LatestUsage,
    steps: BTreeMap<String, u64>,
    usage: CliUsage,
}

impl OutputReader<'_> {
    fn read(&mut self, chunk: &[u8]) {
        for part in chunk.split_inclusive(|byte| *byte == b'\n') {
            self.too_long |= self.line.len() + part.len() > MAX_READ_LINE_BYTES;
            if self.too_long {
                self.line = Vec::new();
            } else {
                self.line.extend_from_slice(part);
            }
            if part.ends_with(b"\n") {
                self.end_line();
            }
        }
    }

    fn end_line(&mut self) {
        self.too_long = false;
        let line = std::mem::take(&mut self.line);
        match std::str::from_utf8(&line).ok().and_then(parse_stream_line) {
            Some(AgyPrintEvent::Session(id)) => self.stored.id = Some(id),
            Some(AgyPrintEvent::Usage(_, step)) => {
                let mut overflowed = false;
                for (name, value) in step.raw_provider.as_object().into_iter().flatten() {
                    let entry = self.steps.entry(name.clone()).or_default();
                    match entry.checked_add(value.as_u64().unwrap_or(0)) {
                        Some(next) => *entry = next,
                        None => {
                            overflowed = true;
                            break;
                        }
                    }
                }
                if overflowed {
                    return;
                }
                if let Some((_, sum)) = parse_snake_usage(&json!(self.steps)) {
                    self.usage = sum;
                }
            }
            Some(AgyPrintEvent::Result {
                usage: Some((_, sum)),
                ..
            }) => self.usage = sum,
            _ => return,
        }
        record_latest_usage(self.latest, &self.usage);
    }
}

struct ManagedChild {
    #[cfg(unix)]
    pgid: Option<i32>,
    child: Child,
}

impl ManagedChild {
    fn new(child: Child) -> Self {
        #[cfg(unix)]
        let pgid = child
            .id()
            .and_then(|pid| i32::try_from(pid).ok())
            .filter(|&pid| pid > 0);
        Self {
            #[cfg(unix)]
            pgid,
            child,
        }
    }

    fn kill_group_now(&mut self) {
        #[cfg(unix)]
        if let Some(pgid) = self.pgid.take() {
            // SAFETY: the child leads the group `pgid`. While it is not reaped, or while a
            // descendant still holds an output stream, the group exists and its id is not reused.
            unsafe {
                libc::kill(-pgid, libc::SIGKILL);
            }
        }
    }

    async fn wait(&mut self) -> std::io::Result<std::process::ExitStatus> {
        self.child.wait().await
    }

    /// Both output streams ended, so no process of the group holds them any more.
    fn finished(&mut self) {
        #[cfg(unix)]
        {
            self.pgid = None;
        }
    }

    async fn kill_and_wait(&mut self) {
        self.kill_group_now();
        let _ = self.child.kill().await;
        let _ = self.child.wait().await;
    }
}

impl Drop for ManagedChild {
    fn drop(&mut self) {
        self.kill_group_now();
    }
}

async fn copy_stdout(
    mut stdout: ChildStdout,
    tx: &crate::cli::FrameSender,
    mut reader: OutputReader<'_>,
) -> Result<CliUsage, String> {
    let mut buf = vec![0u8; NATIVE_STREAM_CHUNK_BYTES];
    loop {
        let n = stdout
            .read(&mut buf)
            .await
            .map_err(|e| format!("read child stdout: {e}"))?;
        if n == 0 {
            reader.end_line();
            return Ok(reader.usage);
        }
        reader.read(&buf[..n]);
        if tx
            .send(ServerFrame::Stdout {
                data: buf[..n].to_vec(),
            })
            .await
            .is_err()
        {
            return Err("cancelled".into());
        }
    }
}

async fn copy_stderr(mut stderr: ChildStderr, tx: &crate::cli::FrameSender) -> Result<(), String> {
    let mut buf = vec![0u8; NATIVE_STREAM_CHUNK_BYTES];
    loop {
        let n = stderr
            .read(&mut buf)
            .await
            .map_err(|e| format!("read child stderr: {e}"))?;
        if n == 0 {
            break;
        }
        if tx
            .send(ServerFrame::Stderr {
                data: buf[..n].to_vec(),
            })
            .await
            .is_err()
        {
            return Err("cancelled".into());
        }
    }
    Ok(())
}

pub(crate) async fn run(
    ctx: &DriverContext,
    req: &InvokeRequest,
    tx: crate::cli::FrameSender,
    mut cancel: watch::Receiver<bool>,
    latest_usage: LatestUsage,
) -> Result<DriverOutcome, String> {
    if req.mode != Mode::Native {
        return Err("agy-native driver only supports native mode".into());
    }
    if *cancel.borrow() {
        return Err("cancelled".into());
    }
    let started = Instant::now();
    let mut stored = StoredSession::of(ctx);
    let mut child = start(ctx, req)?;
    let missing = |name: &str| format!("missing child {name}");
    let stdin = child.stdin.take();
    let stdout = child.stdout.take().ok_or_else(|| missing("stdout"))?;
    let stderr = child.stderr.take().ok_or_else(|| missing("stderr"))?;
    let mut managed = ManagedChild::new(child);
    let reader = OutputReader {
        line: Vec::new(),
        too_long: false,
        stored: &mut stored,
        latest: &latest_usage,
        steps: BTreeMap::new(),
        usage: CliUsage::default(),
    };

    let finished = tokio::select! {
        biased;
        _ = wait_cancelled(&mut cancel) => None,
        ended = async {
            tokio::join!(
                managed.wait(),
                copy_stdout(stdout, &tx, reader),
                copy_stderr(stderr, &tx),
                send_prompt(stdin, prompt_message(req)),
            )
        } => Some(ended),
    };
    let Some((status, cli_usage, stderr, ())) = finished else {
        managed.kill_and_wait().await;
        return Err("cancelled".into());
    };

    managed.finished();

    let status = status.map_err(|e| e.to_string())?;
    let cli_usage = cli_usage?;
    stderr?;

    let code = status.code();
    #[cfg(unix)]
    let signal = status.signal();
    #[cfg(not(unix))]
    let signal = None;

    Ok(DriverOutcome {
        status: "success".into(),
        response: String::new(),
        structured_output: None,
        usage: UsageReport {
            cost_basis: "token_only_oauth".into(),
            duration_ms: started.elapsed().as_millis() as u64,
            num_turns: 1,
            ..Default::default()
        },
        cli_usage,
        native_exit: Some(NativeExit { code, signal }),
    })
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::cli::OutboundFrame;
    use crate::cli::make_program::make_program;
    use std::{
        os::unix::fs::PermissionsExt,
        sync::{Arc, Mutex},
        time::Duration,
    };

    fn test_ctx(binary: std::path::PathBuf, runtime_dir: std::path::PathBuf) -> DriverContext {
        DriverContext {
            binary,
            runtime_dir,
            home_dir: None,
            api_key: None,
            env: BTreeMap::new(),
            egress_proxy: None,
            mcp_endpoint: None,
            default_model: None,
            claude_json_schema: None,
        }
    }

    fn native_req(prompt: &str) -> InvokeRequest {
        InvokeRequest {
            family: "agy".into(),
            model: None,
            mode: Mode::Native,
            prompt: prompt.into(),
            system_prompt_append: None,
            json_schema: None,
            timeout_secs: None,
            mcp_tools: vec![],
        }
    }

    fn program(dir: &Path, script: &str) -> std::path::PathBuf {
        let path = dir.join("fake-agy.sh");
        std::fs::write(&path, format!("#!/bin/sh\n{script}\n")).unwrap();
        make_program(&path);
        path
    }

    #[test]
    fn only_the_worker_is_allowed_and_the_prompt_is_not_on_the_command_line() {
        let dir = tempfile::tempdir().unwrap();
        let mut ctx = test_ctx("/bin/true".into(), dir.path().to_path_buf());
        ctx.egress_proxy = Some("http://sp:secret@127.0.0.1:4321".into());
        ctx.default_model = Some("gemini-4-carbon-low".into());
        let cmd = build_command(&ctx, &native_req("hello"), dir.path(), None);
        let args: Vec<String> = cmd
            .as_std()
            .get_args()
            .map(|a| a.to_string_lossy().into_owned())
            .collect();
        for pair in [
            ["--agent", super::super::AGY_AGENT],
            ["--input-format", "stream-json"],
            ["--output-format", "stream-json"],
            ["--model", "gemini-4-carbon-low"],
        ] {
            assert!(args.windows(2).any(|w| w == pair), "{pair:?}");
        }
        assert!(args.contains(&"--no-server".to_string()));
        assert!(!args.iter().any(|a| a.contains("hello")));
        let settings: Value =
            serde_json::from_str(&args[args.iter().position(|a| a == "--settings").unwrap() + 1])
                .unwrap();
        assert_eq!(settings["permissions"]["allow"], json!(["mcp(worker/*)"]));
        let deny = settings["permissions"]["deny"].as_array().unwrap();
        for tool in [
            "read_file",
            "write_file",
            "command",
            "read_url",
            "execute_url",
            "download_url",
        ] {
            assert!(deny.contains(&Value::from(format!("{tool}(*)"))), "{tool}");
        }
        let proxy = cmd
            .as_std()
            .get_envs()
            .find(|(name, _)| *name == "HTTPS_PROXY");
        assert_eq!(
            proxy.unwrap().1.unwrap().to_str(),
            Some("http://sp:secret@127.0.0.1:4321")
        );
    }

    #[test]
    fn the_worker_is_the_only_tool_server_and_its_token_is_private() {
        let dir = tempfile::tempdir().unwrap();
        let cwd = prepare_agy_cwd(dir.path()).unwrap();
        let file = cwd.join(".agents/mcp_config.json");
        let mut ctx = test_ctx("/bin/true".into(), dir.path().to_path_buf());
        let mut req = native_req("hello");
        write_tool_config(&ctx, &req, &cwd).unwrap();
        assert!(!file.exists());

        ctx.mcp_endpoint = Some(crate::cli::mcp_relay::McpEndpoint {
            url: "http://127.0.0.1:9999/mcp".into(),
            bearer_token: "tok".into(),
        });
        req.mcp_tools = vec!["read_file".into()];
        write_tool_config(&ctx, &req, &cwd).unwrap();
        let config: Value = serde_json::from_slice(&std::fs::read(&file).unwrap()).unwrap();
        assert_eq!(
            config,
            json!({ "mcpServers": { "worker": {
                "serverUrl": "http://127.0.0.1:9999/mcp",
                "headers": { "Authorization": "Bearer tok" },
                "tools": { "read_file": { "eager": true } },
            }}})
        );
        let mode = std::fs::metadata(&file).unwrap().permissions().mode();
        assert_eq!(mode & 0o777, 0o600);
    }

    const ID: &str = "0a1088e4-711e-421f-9f26-ca8b2c2c0283";

    /// The lines of a real call with one tool, shortened. The last line holds the sum of both steps.
    fn output_lines() -> [String; 4] {
        let step = |input: u32, output: u32| {
            format!(
                r#"{{"event":"step_update","step_update":{{"conversation_id":"{ID}","state":"DONE","usage":{{"input_tokens":{input},"output_tokens":{output}}}}}}}"#
            )
        };
        [
            format!(r#"{{"event":"init","conversation_id":"{ID}","init":{{"cwd":"/work"}}}}"#),
            step(843, 92),
            step(2464, 28),
            format!(
                r#"{{"event":"result","result":{{"conversation_id":"{ID}","status":"SUCCESS","response":"OK","usage":{{"input_tokens":3307,"output_tokens":120}}}}}}"#
            ),
        ]
    }

    async fn call(ctx: &DriverContext, prompt: &str) -> (DriverOutcome, Vec<u8>) {
        let (tx, mut rx) = crate::cli::frame_channel(16);
        let (_cancel_tx, cancel_rx) = watch::channel(false);
        let drain = tokio::spawn(async move {
            let mut out = Vec::new();
            while let Some(OutboundFrame::Frame(frame)) = rx.recv().await {
                match frame {
                    ServerFrame::Stdout { data } => out.extend_from_slice(&data),
                    other => panic!("unexpected frame: {other:?}"),
                }
            }
            out
        });
        let outcome = run(ctx, &native_req(prompt), tx, cancel_rx, Default::default())
            .await
            .unwrap();
        (outcome, drain.await.unwrap())
    }

    #[tokio::test]
    async fn the_whole_prompt_arrives_and_the_final_line_gives_the_usage() {
        let dir = tempfile::tempdir().unwrap();
        let prompt = "a \"quoted\" line\n".repeat(9_000);
        let output = output_lines().join("\n");
        let script = format!(
            "cat > '{}'\ncat <<'END'\n{output}\nEND",
            dir.path().join("prompt.json").display()
        );
        let runtime_dir = dir.path().join("run");
        let ctx = test_ctx(program(dir.path(), &script), runtime_dir);
        let (outcome, got) = call(&ctx, &prompt).await;
        assert_eq!(got, format!("{output}\n").as_bytes());
        assert_eq!(outcome.cli_usage.input_tokens, Some(3307));
        assert_eq!(outcome.cli_usage.output_tokens, Some(120));
        let sent: Value =
            serde_json::from_slice(&std::fs::read(dir.path().join("prompt.json")).unwrap())
                .unwrap();
        assert_eq!(
            sent,
            json!({ "event": "user", "message": { "content": prompt } })
        );
    }

    #[tokio::test]
    async fn broken_and_very_long_lines_reach_the_caller_and_leave_the_usage_unknown() {
        for output in [
            b"{\"usage\": {broken\x00\xff".to_vec(),
            [
                br#"{"event":"result","result":{"usage":{"input_tokens":1},"response":""#.to_vec(),
                vec![b'x'; MAX_READ_LINE_BYTES],
                br#""}}"#.to_vec(),
            ]
            .concat(),
        ] {
            let dir = tempfile::tempdir().unwrap();
            let file = dir.path().join("output");
            std::fs::write(&file, &output).unwrap();
            let fake_agy = program(dir.path(), &format!("cat '{}'", file.display()));
            let ctx = test_ctx(fake_agy, dir.path().join("run"));
            let (outcome, got) = call(&ctx, "hello").await;
            assert!(got == output);
            assert!(outcome.cli_usage.is_empty());
            assert_eq!(outcome.native_exit.unwrap().code, Some(0));
        }
    }

    #[tokio::test]
    async fn a_dropped_call_keeps_its_usage_and_leaves_no_session_behind() {
        let dir = tempfile::tempdir().unwrap();
        let home = dir.path().join("home");
        let data = home.join(".gemini/antigravity-cli");
        std::fs::create_dir_all(data.join("conversations")).unwrap();
        let session = data.join(format!("conversations/{ID}.db"));
        let script = format!(
            "echo code > '{}'\ncat <<'END'\n{}\nEND\nsleep 30",
            session.display(),
            output_lines()[..3].join("\n"),
        );
        let mut ctx = test_ctx(program(dir.path(), &script), dir.path().join("run"));
        ctx.home_dir = Some(home);
        let (tx, mut rx) = crate::cli::frame_channel(16);
        let (_cancel_tx, cancel_rx) = watch::channel(false);
        let latest: LatestUsage = Default::default();
        let request = native_req("hang");
        tokio::select! {
            _ = run(&ctx, &request, tx, cancel_rx, latest.clone()) => panic!("the call ended"),
            _ = rx.recv() => {}
        }
        let usage = latest.lock().unwrap().clone().unwrap();
        assert_eq!(usage.input_tokens, Some(3307));
        tokio::time::sleep(Duration::from_millis(1500)).await;
        assert!(!session.exists());
    }

    /// The program itself has ended, but its child still holds the output streams.
    #[tokio::test]
    async fn cancel_kills_a_child_that_outlives_the_program() {
        struct PidCleanup(Option<i32>);
        impl Drop for PidCleanup {
            fn drop(&mut self) {
                if let Some(pid) = self.0 {
                    unsafe {
                        libc::kill(-pid, libc::SIGKILL);
                        libc::kill(pid, libc::SIGKILL);
                    }
                }
            }
        }

        let dir = tempfile::tempdir().unwrap();
        let runtime_dir = dir.path().join("run");
        std::fs::create_dir_all(&runtime_dir).unwrap();
        let pid_file = dir.path().join("child.pid");
        let fake_agy = dir.path().join("fake-slow.sh");
        let script = format!(
            "#!/bin/sh\nsleep 30 &\necho $! > \"{}\"\n",
            pid_file.display()
        );
        std::fs::write(&fake_agy, script).unwrap();
        make_program(&fake_agy);

        let ctx = test_ctx(fake_agy, runtime_dir);
        let (tx, mut rx) = crate::cli::frame_channel(16);
        let (cancel_tx, cancel_rx) = watch::channel(false);
        let drain = tokio::spawn(async move { while rx.recv().await.is_some() {} });

        let driver_task = tokio::spawn(async move {
            run(
                &ctx,
                &native_req("slow"),
                tx,
                cancel_rx,
                Arc::new(Mutex::new(None)),
            )
            .await
        });

        let deadline = Instant::now() + Duration::from_secs(5);
        let child_pid = loop {
            if let Ok(raw) = std::fs::read_to_string(&pid_file)
                && let Some(line) = raw.lines().next()
                && let Ok(pid) = line.trim().parse::<i32>()
            {
                break pid;
            }
            assert!(Instant::now() < deadline, "timed out waiting for child.pid");
            tokio::time::sleep(Duration::from_millis(20)).await;
        };
        let mut cleanup = PidCleanup(Some(child_pid));
        // Let the program end first.
        tokio::time::sleep(Duration::from_millis(200)).await;

        let _ = cancel_tx.send(true);
        let err = tokio::time::timeout(Duration::from_secs(5), driver_task)
            .await
            .expect("cancel must return promptly")
            .unwrap()
            .unwrap_err();
        assert_eq!(err, "cancelled");
        let _ = tokio::time::timeout(Duration::from_secs(2), drain).await;

        let kill_deadline = Instant::now() + Duration::from_secs(2);
        loop {
            let rc = unsafe { libc::kill(child_pid, 0) };
            if rc == -1 && std::io::Error::last_os_error().raw_os_error() == Some(libc::ESRCH) {
                cleanup.0 = None;
                break;
            }
            assert!(
                Instant::now() < kill_deadline,
                "descendant pid {child_pid} stayed alive after cancel"
            );
            tokio::time::sleep(Duration::from_millis(20)).await;
        }
    }
}
