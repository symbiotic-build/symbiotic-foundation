//! Worker-side sandboxed harness serving local workspace MCP tools over the
//! Spaceport `/agent/streams/ai-connect` duplex stream (`ai.sock` or direct service socket).

#[cfg(unix)]
#[tokio::main]
async fn main() -> std::process::ExitCode {
    match execute().await {
        Ok(()) => std::process::ExitCode::SUCCESS,
        Err(err) => {
            eprintln!("error: {err}");
            std::process::ExitCode::FAILURE
        }
    }
}

#[cfg(not(unix))]
fn main() -> std::process::ExitCode {
    eprintln!("error: symbiotic-agent-harness requires Unix domain sockets");
    std::process::ExitCode::FAILURE
}

#[cfg(unix)]
async fn execute() -> symbiotic_ai_connect::Result<()> {
    use std::{env, fs, path::PathBuf};
    use symbiotic_ai_connect::{
        AiError,
        harness::HarnessClient,
        protocol::{InvokeRequest, Mode},
    };

    let mut args = env::args().skip(1);
    let Some(cmd) = args.next() else {
        print_usage();
        return Err(AiError::Config("missing subcommand".into()));
    };
    if matches!(cmd.as_str(), "-h" | "--help" | "help") {
        print_usage();
        return Ok(());
    }
    if cmd != "run" {
        return Err(AiError::Config(format!("unknown subcommand '{cmd}'")));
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
    let mut json_out = false;

    while let Some(flag) = args.next() {
        let next_val = |flag: &str, it: &mut dyn Iterator<Item = String>| {
            it.next()
                .ok_or_else(|| AiError::Config(format!("{flag} requires a value")))
        };
        match flag.as_str() {
            "--socket" => socket = Some(PathBuf::from(next_val(&flag, &mut args)?)),
            "--workspace" => workspace = Some(PathBuf::from(next_val(&flag, &mut args)?)),
            "--family" => family = Some(next_val(&flag, &mut args)?),
            "--model" => model = Some(next_val(&flag, &mut args)?),
            "--mode" => {
                mode = match next_val(&flag, &mut args)?.as_str() {
                    "mcp-bridge" | "mcp_bridge" => Mode::McpBridge,
                    "stateless" => Mode::Stateless,
                    other => {
                        return Err(AiError::Config(format!("invalid mode '{other}'")));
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
                timeout_secs = Some(
                    raw.parse::<u64>()
                        .map_err(|e| AiError::Config(format!("invalid --timeout-secs: {e}")))?,
                );
            }
            "--json" => json_out = true,
            "-h" | "--help" => {
                print_usage();
                return Ok(());
            }
            other => return Err(AiError::Config(format!("unknown flag {other}"))),
        }
    }

    let socket = socket.ok_or_else(|| AiError::Config("--socket is required".into()))?;
    let workspace = workspace.ok_or_else(|| AiError::Config("--workspace is required".into()))?;
    let family = family.ok_or_else(|| AiError::Config("--family is required".into()))?;
    let prompt_text = match (prompt, prompt_file) {
        (Some(p), None) => p,
        (None, Some(path)) => fs::read_to_string(path)?,
        (None, None) => {
            return Err(AiError::Config(
                "either --prompt or --prompt-file is required".into(),
            ));
        }
        (Some(_), Some(_)) => {
            return Err(AiError::Config(
                "--prompt and --prompt-file are mutually exclusive".into(),
            ));
        }
    };
    let schema = match json_schema {
        Some(path) => {
            let raw = fs::read_to_string(path)?;
            Some(serde_json::from_str(&raw)?)
        }
        None => None,
    };

    let result = HarnessClient::invoke(
        &socket,
        &workspace,
        run_id.as_deref(),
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

    if json_out {
        println!("{}", serde_json::to_string_pretty(&result)?);
    } else {
        println!("{}", result.response);
    }
    Ok(())
}

#[cfg(unix)]
fn print_usage() {
    eprintln!(
        "Usage: symbiotic-agent-harness run --socket <path> --workspace <dir> --family <name> [--model <m>] [--mode mcp-bridge|stateless] (--prompt <text> | --prompt-file <path>) [--system-prompt-append <text>] [--json-schema <file>] [--run-id <id>] [--timeout-secs <n>] [--json]"
    );
}
