//! `agy --disable-slash-commands --output-format json -p <prompt>` native
//! byte-passthrough driver (no MCP bridge).

use super::{
    DriverContext, DriverOutcome, LatestUsage, NativeExit, prepare_agy_cwd, wait_cancelled,
    write_private_file,
};
use crate::records::CliUsage;
use serde_json::Value;
#[cfg(unix)]
use std::os::unix::process::ExitStatusExt;
use std::{path::Path, time::Instant};
use symbiotic_harness::protocol::{InvokeRequest, Mode, ServerFrame, UsageReport};
use tokio::{
    io::AsyncReadExt,
    process::{Child, ChildStderr, ChildStdout, Command},
    sync::watch,
    task::JoinHandle,
};

/// Maximum raw byte slice per `ServerFrame::Stdout` / `ServerFrame::Stderr` frame.
/// 64 KiB raw encodes to ~85 KiB base64 JSON, well below `MAX_NDJSON_FRAME_BYTES` (16 MiB).
pub(crate) const NATIVE_STREAM_CHUNK_BYTES: usize = 64 * 1024;

/// Upper bound on the stdout copy retained for post-exit gateway usage parsing.
/// Larger outputs still stream byte-for-byte to the caller while usage stays unknown.
pub(crate) const MAX_USAGE_CAPTURE_BYTES: usize = 1024 * 1024;

/// Session settings of every native call, the second line behind the agent without own tools.
/// `agy` otherwise follows the settings of the host, which may allow its own tools; a deny rule
/// wins over them.
pub(crate) const NATIVE_SETTINGS: &str = r#"{"useG1Credits":false,"permissions":{"deny":["read_file(*)","write_file(*)","command(*)","read_url(*)","execute_url(*)","download_url(*)"]}}"#;

pub(crate) fn build_command(
    ctx: &DriverContext,
    req: &InvokeRequest,
    empty_cwd: &Path,
    schema_path: Option<&Path>,
) -> Result<Command, String> {
    let mut cmd = super::agy_print::build_command_with_format(
        ctx,
        req,
        empty_cwd,
        schema_path,
        "json",
        "agy-native",
    )?;
    cmd.arg("--settings").arg(NATIVE_SETTINGS);
    #[cfg(unix)]
    cmd.process_group(0);
    Ok(cmd)
}

/// Best-effort post-exit extraction of `agy --output-format json` usage for gateway records.
pub(crate) fn parse_native_usage(bytes: &[u8]) -> Option<CliUsage> {
    let v: Value = serde_json::from_slice(bytes).ok()?;
    let usage_val = v.get("usage").or_else(|| v.pointer("/result/usage"))?;
    let (_, cli_usage) = super::agy_print::parse_snake_usage(usage_val)?;
    (!cli_usage.is_empty()).then_some(cli_usage)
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

struct AbortOnDrop<T>(Option<JoinHandle<T>>);

impl<T> AbortOnDrop<T> {
    fn new(handle: JoinHandle<T>) -> Self {
        Self(Some(handle))
    }

    async fn join(&mut self) -> Result<T, tokio::task::JoinError> {
        let handle = self.0.as_mut().expect("join called once");
        let res = handle.await;
        self.0 = None;
        res
    }

    fn abort(&mut self) {
        if let Some(handle) = self.0.take() {
            handle.abort();
        }
    }
}

impl<T> Drop for AbortOnDrop<T> {
    fn drop(&mut self) {
        self.abort();
    }
}

struct StdoutCapture {
    bytes: Vec<u8>,
    overflowed: bool,
}

async fn copy_stdout(
    mut stdout: ChildStdout,
    tx: crate::cli::FrameSender,
) -> Result<StdoutCapture, String> {
    let mut buf = vec![0u8; NATIVE_STREAM_CHUNK_BYTES];
    let mut capture = Vec::new();
    let mut overflowed = false;
    loop {
        let n = stdout
            .read(&mut buf)
            .await
            .map_err(|e| format!("read child stdout: {e}"))?;
        if n == 0 {
            break;
        }
        let chunk = &buf[..n];
        if !overflowed {
            if capture.len().saturating_add(n) <= MAX_USAGE_CAPTURE_BYTES {
                capture.extend_from_slice(chunk);
            } else {
                overflowed = true;
                capture.clear();
                capture.shrink_to_fit();
            }
        }
        if tx
            .send(ServerFrame::Stdout {
                data: chunk.to_vec(),
            })
            .await
            .is_err()
        {
            return Err("cancelled".into());
        }
    }
    Ok(StdoutCapture {
        bytes: capture,
        overflowed,
    })
}

async fn copy_stderr(mut stderr: ChildStderr, tx: crate::cli::FrameSender) -> Result<(), String> {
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
    _latest_usage: LatestUsage,
) -> Result<DriverOutcome, String> {
    if req.mode != Mode::Native {
        return Err("agy-native driver only supports native mode".into());
    }
    if *cancel.borrow() {
        return Err("cancelled".into());
    }
    let started = Instant::now();
    let empty_cwd = prepare_agy_cwd(&ctx.runtime_dir)?;
    let schema_path = if let Some(schema) = &req.json_schema {
        let p = ctx.runtime_dir.join("agy-output-schema.json");
        let bytes = serde_json::to_vec(schema).map_err(|e| e.to_string())?;
        write_private_file(&p, &bytes)?;
        Some(p)
    } else {
        None
    };

    let binary = if ctx.binary.as_os_str().is_empty() {
        std::path::PathBuf::from("agy")
    } else {
        ctx.binary.clone()
    };
    let mut cmd = build_command(ctx, req, &empty_cwd, schema_path.as_deref())?;
    let mut child = cmd
        .spawn()
        .map_err(|e| format!("spawn {}: {e}", binary.display()))?;
    let stdout = child
        .stdout
        .take()
        .ok_or_else(|| "missing child stdout".to_string())?;
    let stderr = child
        .stderr
        .take()
        .ok_or_else(|| "missing child stderr".to_string())?;

    let mut managed = ManagedChild::new(child);
    let mut stdout_task = AbortOnDrop::new(tokio::spawn(copy_stdout(stdout, tx.clone())));
    let mut stderr_task = AbortOnDrop::new(tokio::spawn(copy_stderr(stderr, tx)));

    if *cancel.borrow() {
        managed.kill_and_wait().await;
        stdout_task.abort();
        stderr_task.abort();
        return Err("cancelled".into());
    }

    let finished = tokio::select! {
        biased;
        _ = wait_cancelled(&mut cancel) => None,
        res = async {
            tokio::join!(managed.wait(), stdout_task.join(), stderr_task.join())
        } => Some(res),
    };
    let Some((status_res, stdout_res, stderr_res)) = finished else {
        managed.kill_and_wait().await;
        stdout_task.abort();
        stderr_task.abort();
        return Err("cancelled".into());
    };

    managed.finished();

    let status = status_res.map_err(|e| e.to_string())?;
    let capture = stdout_res.map_err(|e| format!("stdout task failed: {e}"))??;
    stderr_res.map_err(|e| format!("stderr task failed: {e}"))??;

    let cli_usage = if capture.overflowed {
        CliUsage::default()
    } else {
        parse_native_usage(&capture.bytes).unwrap_or_default()
    };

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
    use std::{
        collections::BTreeMap,
        os::unix::fs::PermissionsExt,
        sync::{Arc, Mutex},
        time::Duration,
    };
    use symbiotic_harness::protocol::MAX_NDJSON_FRAME_BYTES;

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

    #[test]
    fn build_command_uses_json_format_isolated_env_and_prompt_limit() {
        let dir = tempfile::tempdir().unwrap();
        let mut ctx = test_ctx(
            std::path::PathBuf::from("/bin/true"),
            dir.path().to_path_buf(),
        );
        ctx.egress_proxy = Some("http://sp:secret@127.0.0.1:4321".into());
        ctx.default_model = Some("gemini-4-carbon-low".into());

        let req = native_req("hello");
        let cmd = build_command(&ctx, &req, dir.path(), None).unwrap();
        let args: Vec<String> = cmd
            .as_std()
            .get_args()
            .map(|a| a.to_string_lossy().into_owned())
            .collect();
        assert!(args.contains(&"--disable-slash-commands".to_string()));
        assert!(args.windows(2).any(|w| w == ["--output-format", "json"]));
        assert!(
            args.windows(2)
                .any(|w| w == ["--model", "gemini-4-carbon-low"])
        );
        assert!(args.windows(2).any(|w| w == ["-p", "hello"]));
        assert!(
            args.windows(2)
                .any(|w| w == ["--agent", super::super::AGY_AGENT])
        );
        let settings: Value =
            serde_json::from_str(&args[args.iter().position(|a| a == "--settings").unwrap() + 1])
                .unwrap();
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
        assert_eq!(settings["permissions"].get("allow"), None);

        let envs: BTreeMap<String, String> = cmd
            .as_std()
            .get_envs()
            .filter_map(|(k, v)| Some((k.to_str()?.to_owned(), v?.to_str()?.to_owned())))
            .collect();
        assert_eq!(
            envs.get("HTTPS_PROXY").map(String::as_str),
            Some("http://sp:secret@127.0.0.1:4321")
        );

        let oversized = native_req(&"a".repeat(super::super::MAX_ARGV_ELEMENT_BYTES + 1));
        assert!(build_command(&ctx, &oversized, dir.path(), None).is_err());
    }

    #[test]
    fn parse_native_usage_handles_valid_nested_and_broken_inputs() {
        let valid = br#"{"status":"SUCCESS","response":"OK","usage":{"input_tokens":10,"output_tokens":2,"thinking_tokens":4,"cache_read_tokens":1,"cache_creation_tokens":3,"total_tokens":20}}"#;
        let cu = parse_native_usage(valid).expect("valid JSON usage must parse");
        assert_eq!(cu.input_tokens, Some(14));
        assert_eq!(cu.cached_input_tokens, Some(1));
        assert_eq!(cu.cache_write_tokens, Some(3));
        assert_eq!(cu.output_tokens, Some(6));
        assert_eq!(cu.reasoning_tokens, Some(4));

        let nested = br#"{"result":{"usage":{"input_tokens":5,"output_tokens":7}}}"#;
        let cu_nested = parse_native_usage(nested).expect("nested result.usage must parse");
        assert_eq!(cu_nested.input_tokens, Some(5));
        assert_eq!(cu_nested.output_tokens, Some(7));

        assert!(parse_native_usage(b"{\"usage\":").is_none());
        assert!(parse_native_usage(b"\xff\xfe\x00not-json").is_none());
        assert!(parse_native_usage(b"{\"status\":\"SUCCESS\"}").is_none());
        assert!(parse_native_usage(b"{\"usage\":{}}").is_none());
    }

    #[tokio::test]
    async fn streams_binary_invalid_utf8_nul_no_newline_over_1mib_on_both_streams() {
        let dir = tempfile::tempdir().unwrap();
        let runtime_dir = dir.path().join("run");
        std::fs::create_dir_all(&runtime_dir).unwrap();

        let len = 1024 * 1024 + 131_077;
        let mut expected_out = Vec::with_capacity(len);
        let mut expected_err = Vec::with_capacity(len);
        for i in 0..len {
            // Mix NUL bytes, invalid UTF-8 lead/continuation bytes, and arbitrary bytes; end without '\n'.
            expected_out.push(match i % 7 {
                0 => 0x00,
                1 => 0xff,
                2 => 0xfe,
                3 => 0x80,
                _ => ((i * 31) & 0xff) as u8,
            });
            expected_err.push(match i % 5 {
                0 => 0xff,
                1 => 0x00,
                2 => 0xc3,
                _ => ((i * 17 + 9) & 0xff) as u8,
            });
        }
        *expected_out.last_mut().unwrap() = 0xff;
        *expected_err.last_mut().unwrap() = 0x00;

        let out_file = dir.path().join("stdout.bin");
        let err_file = dir.path().join("stderr.bin");
        std::fs::write(&out_file, &expected_out).unwrap();
        std::fs::write(&err_file, &expected_err).unwrap();

        let fake_agy = dir.path().join("fake-agy-bin.sh");
        let script = format!(
            "#!/bin/sh\ncat \"{out}\" &\np1=$!\ncat \"{err}\" >&2 &\np2=$!\nwait \"$p1\" && wait \"$p2\"\n",
            out = out_file.display(),
            err = err_file.display(),
        );
        std::fs::write(&fake_agy, script).unwrap();
        std::fs::set_permissions(&fake_agy, std::fs::Permissions::from_mode(0o755)).unwrap();

        let ctx = test_ctx(fake_agy, runtime_dir);
        let req = native_req("stream binary");
        let (tx, mut rx) = crate::cli::frame_channel(64);
        let (_cancel_tx, cancel_rx) = watch::channel(false);
        let latest = Arc::new(Mutex::new(None));

        let drain = tokio::spawn(async move {
            let mut got_out = Vec::new();
            let mut got_err = Vec::new();
            let mut max_frame_bytes = 0usize;
            while let Some(outbound) = rx.recv().await {
                let OutboundFrame::Frame(frame) = outbound else {
                    panic!("unexpected pre-encoded frame");
                };
                let encoded = symbiotic_harness::encode_ndjson_line(&frame).unwrap();
                max_frame_bytes = max_frame_bytes.max(encoded.len());
                match frame {
                    ServerFrame::Stdout { data } => got_out.extend_from_slice(&data),
                    ServerFrame::Stderr { data } => got_err.extend_from_slice(&data),
                    other => panic!("unexpected frame in native driver: {other:?}"),
                }
            }
            (got_out, got_err, max_frame_bytes)
        });

        let outcome = run(&ctx, &req, tx, cancel_rx, latest).await.unwrap();
        let (got_out, got_err, max_frame_bytes) = drain.await.unwrap();

        assert_eq!(got_out, expected_out);
        assert_eq!(got_err, expected_err);
        assert!(
            max_frame_bytes < MAX_NDJSON_FRAME_BYTES / 16,
            "chunk frame must stay well below MAX_NDJSON_FRAME_BYTES, got {max_frame_bytes}"
        );
        assert_eq!(
            outcome.native_exit,
            Some(NativeExit {
                code: Some(0),
                signal: None,
            })
        );
        assert!(
            outcome.cli_usage.is_empty(),
            "output exceeding usage capture bound must leave usage unknown"
        );
    }

    #[tokio::test]
    async fn preserves_exit_codes_and_signal_termination_as_normal_outcomes() {
        let dir = tempfile::tempdir().unwrap();
        for exit_code in [0, 1, 42] {
            let runtime_dir = dir.path().join(format!("run-exit-{exit_code}"));
            std::fs::create_dir_all(&runtime_dir).unwrap();
            let fake_agy = dir.path().join(format!("fake-exit-{exit_code}.sh"));
            std::fs::write(&fake_agy, format!("#!/bin/sh\nexit {exit_code}\n")).unwrap();
            std::fs::set_permissions(&fake_agy, std::fs::Permissions::from_mode(0o755)).unwrap();

            let ctx = test_ctx(fake_agy, runtime_dir);
            let (tx, mut rx) = crate::cli::frame_channel(16);
            let (_cancel_tx, cancel_rx) = watch::channel(false);
            let latest = Arc::new(Mutex::new(None));
            let drain = tokio::spawn(async move { while rx.recv().await.is_some() {} });

            let outcome = run(&ctx, &native_req("exit"), tx, cancel_rx, latest)
                .await
                .expect("non-zero exit must be a normal outcome in native mode");
            drain.await.unwrap();
            assert_eq!(
                outcome.native_exit,
                Some(NativeExit {
                    code: Some(exit_code),
                    signal: None,
                })
            );
        }

        let runtime_dir = dir.path().join("run-signal");
        std::fs::create_dir_all(&runtime_dir).unwrap();
        let fake_sig = dir.path().join("fake-signal.sh");
        std::fs::write(&fake_sig, "#!/bin/sh\nkill -KILL $$\n").unwrap();
        std::fs::set_permissions(&fake_sig, std::fs::Permissions::from_mode(0o755)).unwrap();

        let ctx = test_ctx(fake_sig, runtime_dir);
        let (tx, mut rx) = crate::cli::frame_channel(16);
        let (_cancel_tx, cancel_rx) = watch::channel(false);
        let latest = Arc::new(Mutex::new(None));
        let drain = tokio::spawn(async move { while rx.recv().await.is_some() {} });

        let outcome = run(&ctx, &native_req("signal"), tx, cancel_rx, latest)
            .await
            .expect("signal termination must be a normal outcome in native mode");
        drain.await.unwrap();
        assert_eq!(
            outcome.native_exit,
            Some(NativeExit {
                code: None,
                signal: Some(libc::SIGKILL),
            })
        );
    }

    #[tokio::test]
    async fn records_usage_from_valid_json_and_ignores_broken_json() {
        let dir = tempfile::tempdir().unwrap();

        // 1. Valid JSON: usage recorded in DriverOutcome.cli_usage, raw bytes unchanged, no Usage frame sent.
        let valid_payload = br#"{"status":"SUCCESS","response":"hi","usage":{"input_tokens":12,"output_tokens":5,"thinking_tokens":3,"cache_read_tokens":2,"total_tokens":22}}"#;
        let valid_file = dir.path().join("valid.json");
        std::fs::write(&valid_file, valid_payload).unwrap();
        let fake_valid = dir.path().join("fake-valid.sh");
        std::fs::write(
            &fake_valid,
            format!("#!/bin/sh\ncat \"{}\"\n", valid_file.display()),
        )
        .unwrap();
        std::fs::set_permissions(&fake_valid, std::fs::Permissions::from_mode(0o755)).unwrap();

        let rt_valid = dir.path().join("rt-valid");
        std::fs::create_dir_all(&rt_valid).unwrap();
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
        let outcome = run(
            &test_ctx(fake_valid, rt_valid),
            &native_req("valid"),
            tx,
            cancel_rx,
            Arc::new(Mutex::new(None)),
        )
        .await
        .unwrap();
        let got_valid = drain.await.unwrap();
        assert_eq!(got_valid, valid_payload);
        assert_eq!(outcome.cli_usage.input_tokens, Some(14));
        assert_eq!(outcome.cli_usage.cached_input_tokens, Some(2));
        assert_eq!(outcome.cli_usage.output_tokens, Some(8));
        assert_eq!(outcome.cli_usage.reasoning_tokens, Some(3));

        // 2. Broken JSON: caller still receives exact bytes and exit 0, usage stays empty/unknown.
        let broken_payload = b"{\"usage\": {broken\x00\xff";
        let broken_file = dir.path().join("broken.bin");
        std::fs::write(&broken_file, broken_payload).unwrap();
        let fake_broken = dir.path().join("fake-broken.sh");
        std::fs::write(
            &fake_broken,
            format!("#!/bin/sh\ncat \"{}\"\n", broken_file.display()),
        )
        .unwrap();
        std::fs::set_permissions(&fake_broken, std::fs::Permissions::from_mode(0o755)).unwrap();

        let rt_broken = dir.path().join("rt-broken");
        std::fs::create_dir_all(&rt_broken).unwrap();
        let (tx2, mut rx2) = crate::cli::frame_channel(16);
        let (_cancel_tx2, cancel_rx2) = watch::channel(false);
        let drain2 = tokio::spawn(async move {
            let mut out = Vec::new();
            while let Some(OutboundFrame::Frame(frame)) = rx2.recv().await {
                match frame {
                    ServerFrame::Stdout { data } => out.extend_from_slice(&data),
                    other => panic!("unexpected frame: {other:?}"),
                }
            }
            out
        });
        let outcome2 = run(
            &test_ctx(fake_broken, rt_broken),
            &native_req("broken"),
            tx2,
            cancel_rx2,
            Arc::new(Mutex::new(None)),
        )
        .await
        .unwrap();
        let got_broken = drain2.await.unwrap();
        assert_eq!(got_broken, broken_payload);
        assert_eq!(
            outcome2.native_exit,
            Some(NativeExit {
                code: Some(0),
                signal: None,
            })
        );
        assert!(outcome2.cli_usage.is_empty());
    }

    #[tokio::test]
    async fn cancel_kills_program_and_child_processes() {
        cancel_ends_the_child_of("wait").await;
    }

    /// The program itself has ended, but its child still holds the output streams.
    #[tokio::test]
    async fn cancel_kills_a_child_that_outlives_the_program() {
        cancel_ends_the_child_of("exit 0").await;
    }

    async fn cancel_ends_the_child_of(last_line: &str) {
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
            "#!/bin/sh\nsleep 30 &\necho $! > \"{}\"\n{last_line}\n",
            pid_file.display()
        );
        std::fs::write(&fake_agy, script).unwrap();
        std::fs::set_permissions(&fake_agy, std::fs::Permissions::from_mode(0o755)).unwrap();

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
        // Let the program end first when its last line is `exit 0`.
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
