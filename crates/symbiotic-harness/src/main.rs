//! Thin worker-side sandboxed harness serving local workspace tools over
//! `/agent/streams/harness` (`harness.sock` or `symbiotic-gateway` CLI socket).

#[cfg(unix)]
#[tokio::main]
async fn main() -> std::process::ExitCode {
    match execute().await {
        Ok(Some((output, succeeded))) => {
            println!("{output}");
            if succeeded {
                std::process::ExitCode::SUCCESS
            } else {
                std::process::ExitCode::FAILURE
            }
        }
        Ok(None) => std::process::ExitCode::SUCCESS,
        Err(err) => {
            eprintln!("error: {err}");
            std::process::ExitCode::FAILURE
        }
    }
}

#[cfg(not(unix))]
fn main() -> std::process::ExitCode {
    eprintln!("error: symbiotic-harness requires Unix domain sockets");
    std::process::ExitCode::FAILURE
}

#[cfg(unix)]
async fn execute() -> symbiotic_harness::Result<Option<(String, bool)>> {
    use std::{env, ffi::OsString, path::PathBuf};
    use symbiotic_harness::{
        HarnessClient, HarnessError,
        protocol::{InvokeRequest, MAX_NDJSON_FRAME_BYTES, MAX_PROMPT_BYTES, Mode},
    };

    let to_utf8 = |label: &str, raw: OsString| {
        raw.into_string()
            .map_err(|_| HarnessError::InvalidInput(format!("{label} must be valid UTF-8")))
    };
    let next_os = |flag: &str, it: &mut dyn Iterator<Item = OsString>| {
        it.next()
            .ok_or_else(|| HarnessError::InvalidInput(format!("{flag} requires a value")))
    };
    let next_str =
        |flag: &str, it: &mut dyn Iterator<Item = OsString>| to_utf8(flag, next_os(flag, it)?);

    let mut args = env::args_os().skip(1);
    let Some(raw_cmd) = args.next() else {
        print_usage();
        return Err(HarnessError::InvalidInput("missing subcommand".into()));
    };
    let cmd = to_utf8("subcommand", raw_cmd)?;
    if matches!(cmd.as_str(), "-h" | "--help" | "help") {
        print_usage();
        return Ok(None);
    }
    if cmd == "--version" {
        return Ok(Some((
            format!("symbiotic-harness {}", env!("CARGO_PKG_VERSION")),
            true,
        )));
    }
    if cmd != "run" {
        return Err(HarnessError::InvalidInput(format!(
            "unknown subcommand '{cmd}'"
        )));
    }

    let mut socket: Option<PathBuf> = None;
    let mut workspace: Option<PathBuf> = None;
    let mut family: Option<String> = None;
    let mut model: Option<String> = None;
    let mut mode = Mode::McpBridge;
    let mut prompt: Option<String> = None;
    let mut prompt_file: Option<PathBuf> = None;
    let mut system_prompt_append: Option<String> = None;
    let mut json_schema: Option<PathBuf> = None;
    let mut run_id: Option<String> = None;
    let mut timeout_secs: Option<u64> = None;
    let mut allow_shell = false;
    let mut json_out = false;

    while let Some(raw_flag) = args.next() {
        let flag = to_utf8("flag", raw_flag)?;
        match flag.as_str() {
            "--socket" => socket = Some(PathBuf::from(next_os(&flag, &mut args)?)),
            "--workspace" => workspace = Some(PathBuf::from(next_os(&flag, &mut args)?)),
            "--family" => family = Some(next_str(&flag, &mut args)?),
            "--model" => model = Some(next_str(&flag, &mut args)?),
            "--mode" => {
                mode = match next_str(&flag, &mut args)?.as_str() {
                    "mcp-bridge" => Mode::McpBridge,
                    "stateless" => Mode::Stateless,
                    other => {
                        return Err(HarnessError::InvalidInput(format!(
                            "invalid mode '{other}'"
                        )));
                    }
                };
            }
            "--prompt" => prompt = Some(next_str(&flag, &mut args)?),
            "--prompt-file" => prompt_file = Some(PathBuf::from(next_os(&flag, &mut args)?)),
            "--system-prompt-append" => {
                system_prompt_append = Some(next_str(&flag, &mut args)?);
            }
            "--json-schema" => json_schema = Some(PathBuf::from(next_os(&flag, &mut args)?)),
            "--run-id" => run_id = Some(next_str(&flag, &mut args)?),
            "--timeout-secs" => {
                let raw = next_str(&flag, &mut args)?;
                timeout_secs = Some(raw.parse::<u64>().map_err(|e| {
                    HarnessError::InvalidInput(format!("invalid --timeout-secs: {e}"))
                })?);
            }
            "--allow-shell" => allow_shell = true,
            "--json" => json_out = true,
            "-h" | "--help" => {
                print_usage();
                return Ok(None);
            }
            other => return Err(HarnessError::InvalidInput(format!("unknown flag {other}"))),
        }
    }

    let socket = socket.ok_or_else(|| HarnessError::InvalidInput("--socket is required".into()))?;
    let workspace =
        workspace.ok_or_else(|| HarnessError::InvalidInput("--workspace is required".into()))?;
    let family = family.ok_or_else(|| HarnessError::InvalidInput("--family is required".into()))?;
    let prompt_text = match (prompt, prompt_file) {
        (Some(p), None) => p,
        (None, Some(path)) => read_bounded_utf8_file(
            std::path::Path::new(&path),
            MAX_PROMPT_BYTES,
            "prompt exceeds 4 MiB limit",
        )?,
        (None, None) => {
            return Err(HarnessError::InvalidInput(
                "either --prompt or --prompt-file is required".into(),
            ));
        }
        (Some(_), Some(_)) => {
            return Err(HarnessError::InvalidInput(
                "--prompt and --prompt-file are mutually exclusive".into(),
            ));
        }
    };
    let schema = match json_schema {
        Some(path) => {
            let raw = read_bounded_utf8_file(
                std::path::Path::new(&path),
                MAX_NDJSON_FRAME_BYTES,
                "json_schema file exceeds 16 MiB limit",
            )?;
            let parsed: serde_json::Value = serde_json::from_str(&raw)?;
            if parsed.is_null() {
                return Err(HarnessError::InvalidInput(
                    "json_schema must not be null".into(),
                ));
            }
            Some(parsed)
        }
        None => None,
    };

    let mut sigint = tokio::signal::unix::signal(tokio::signal::unix::SignalKind::interrupt())?;
    let mut sigterm = tokio::signal::unix::signal(tokio::signal::unix::SignalKind::terminate())?;
    let cancel = async {
        tokio::select! {
            _ = sigint.recv() => {}
            _ = sigterm.recv() => {}
        }
    };

    let result = HarnessClient::invoke_with_shell_until(
        &socket,
        &workspace,
        run_id.as_deref(),
        allow_shell,
        InvokeRequest {
            family,
            model,
            mode,
            prompt: prompt_text,
            system_prompt_append,
            json_schema: schema,
            timeout_secs,
            mcp_tools: vec![],
        },
        cancel,
    )
    .await?;

    let succeeded = matches!(result.status.as_str(), "success" | "end_turn");
    if json_out {
        Ok(Some((serde_json::to_string_pretty(&result)?, succeeded)))
    } else {
        Ok(Some((result.response, succeeded)))
    }
}

#[cfg(unix)]
fn read_bounded_utf8_file(
    path: &std::path::Path,
    max_bytes: usize,
    overflow_msg: &str,
) -> symbiotic_harness::Result<String> {
    use std::{fs, io::Read};
    let file = fs::File::open(path)?;
    let mut buf = Vec::new();
    file.take((max_bytes as u64).saturating_add(1))
        .read_to_end(&mut buf)?;
    if buf.len() > max_bytes {
        return Err(symbiotic_harness::HarnessError::InvalidInput(
            overflow_msg.into(),
        ));
    }
    String::from_utf8(buf).map_err(|e| {
        symbiotic_harness::HarnessError::InvalidInput(format!("file is not valid UTF-8: {e}"))
    })
}

#[cfg(unix)]
fn print_usage() {
    eprintln!(
        "Usage:\n  symbiotic-harness run --socket <path> --workspace <dir> --family <name> [--model <m>] [--mode mcp-bridge|stateless] (--prompt <text> | --prompt-file <path>) [--system-prompt-append <text>] [--json-schema <file>] [--run-id <id>] [--timeout-secs <n>] [--allow-shell] [--json]\n  symbiotic-harness --version"
    );
}
