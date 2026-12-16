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
    use std::{env, path::PathBuf};
    use symbiotic_harness::{
        HarnessClient, HarnessError,
        protocol::{InvokeRequest, MAX_NDJSON_FRAME_BYTES, MAX_PROMPT_BYTES, Mode},
    };

    let mut args = env::args().skip(1);
    let Some(cmd) = args.next() else {
        print_usage();
        return Err(HarnessError::InvalidInput("missing subcommand".into()));
    };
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

    while let Some(flag) = args.next() {
        let next_val = |flag: &str, it: &mut dyn Iterator<Item = String>| {
            it.next()
                .ok_or_else(|| HarnessError::InvalidInput(format!("{flag} requires a value")))
        };
        match flag.as_str() {
            "--socket" => socket = Some(PathBuf::from(next_val(&flag, &mut args)?)),
            "--workspace" => workspace = Some(PathBuf::from(next_val(&flag, &mut args)?)),
            "--family" => family = Some(next_val(&flag, &mut args)?),
            "--model" => model = Some(next_val(&flag, &mut args)?),
            "--mode" => {
                mode = match next_val(&flag, &mut args)?.as_str() {
                    "mcp-bridge" => Mode::McpBridge,
                    "stateless" => Mode::Stateless,
                    other => {
                        return Err(HarnessError::InvalidInput(format!(
                            "invalid mode '{other}'"
                        )));
                    }
                };
            }
            "--prompt" => prompt = Some(next_val(&flag, &mut args)?),
            "--prompt-file" => prompt_file = Some(PathBuf::from(next_val(&flag, &mut args)?)),
            "--system-prompt-append" => {
                system_prompt_append = Some(next_val(&flag, &mut args)?);
            }
            "--json-schema" => json_schema = Some(PathBuf::from(next_val(&flag, &mut args)?)),
            "--run-id" => run_id = Some(next_val(&flag, &mut args)?),
            "--timeout-secs" => {
                let raw = next_val(&flag, &mut args)?;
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
            Some(serde_json::from_str(&raw)?)
        }
        None => None,
    };

    let result = HarnessClient::invoke_with_shell(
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

#[cfg(all(test, unix))]
mod tests {
    use super::*;
    use std::{fs, io::Write};
    use symbiotic_harness::HarnessError;
    use symbiotic_harness::protocol::{MAX_NDJSON_FRAME_BYTES, MAX_PROMPT_BYTES};

    #[test]
    fn read_bounded_utf8_file_rejects_oversized_prompt_and_schema_without_full_read() {
        let dir = tempfile::tempdir().unwrap();
        let exact_prompt = dir.path().join("exact_prompt.txt");
        fs::write(&exact_prompt, vec![b'a'; MAX_PROMPT_BYTES]).unwrap();
        let ok = read_bounded_utf8_file(
            &exact_prompt,
            MAX_PROMPT_BYTES,
            "prompt exceeds 4 MiB limit",
        )
        .unwrap();
        assert_eq!(ok.len(), MAX_PROMPT_BYTES);

        let oversized_prompt = dir.path().join("huge_prompt.txt");
        {
            let mut f = fs::File::create(&oversized_prompt).unwrap();
            let chunk = vec![b'b'; 65536];
            for _ in 0..=((MAX_PROMPT_BYTES / chunk.len()) + 1) {
                f.write_all(&chunk).unwrap();
            }
        }
        let err = read_bounded_utf8_file(
            &oversized_prompt,
            MAX_PROMPT_BYTES,
            "prompt exceeds 4 MiB limit",
        )
        .unwrap_err();
        assert!(
            matches!(&err, HarnessError::InvalidInput(msg) if msg.contains("prompt exceeds 4 MiB limit")),
            "expected prompt size error, got: {err}"
        );

        let oversized_schema = dir.path().join("huge_schema.json");
        {
            let mut f = fs::File::create(&oversized_schema).unwrap();
            let chunk = vec![b' '; 65536];
            for _ in 0..=((MAX_NDJSON_FRAME_BYTES / chunk.len()) + 1) {
                f.write_all(&chunk).unwrap();
            }
        }
        let schema_err = read_bounded_utf8_file(
            &oversized_schema,
            MAX_NDJSON_FRAME_BYTES,
            "json_schema file exceeds 16 MiB limit",
        )
        .unwrap_err();
        assert!(
            matches!(&schema_err, HarnessError::InvalidInput(msg) if msg.contains("json_schema file exceeds 16 MiB limit")),
            "expected schema size error, got: {schema_err}"
        );
    }
}
