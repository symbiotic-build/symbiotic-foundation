//! Control-side daemon managing provider accounts, `AEV1` secret custody,
//! native CLI / HTTP invocation pools, and token usage ledger accounting.

#[cfg(unix)]
#[tokio::main]
async fn main() -> std::process::ExitCode {
    match run().await {
        Ok(()) => std::process::ExitCode::SUCCESS,
        Err(err) => {
            eprintln!("error: {err}");
            std::process::ExitCode::FAILURE
        }
    }
}

#[cfg(not(unix))]
fn main() -> std::process::ExitCode {
    eprintln!(
        "error: symbiotic-ai-connection-service requires Unix domain sockets and POSIX permissions"
    );
    std::process::ExitCode::FAILURE
}

#[cfg(unix)]
async fn run() -> symbiotic_ai_connect::Result<()> {
    use std::{env, path::PathBuf};
    use symbiotic_ai_connect::service::{self, ServiceConfig};

    let mut args = env::args().skip(1);
    let Some(cmd) = args.next() else {
        print_usage();
        return Err(symbiotic_ai_connect::AiError::Config(
            "missing subcommand".into(),
        ));
    };

    match cmd.as_str() {
        "-h" | "--help" | "help" => {
            print_usage();
            Ok(())
        }
        "serve" => {
            let mut config_path: Option<PathBuf> = None;
            while let Some(flag) = args.next() {
                match flag.as_str() {
                    "--config" => {
                        config_path = Some(PathBuf::from(args.next().ok_or_else(|| {
                            symbiotic_ai_connect::AiError::Config(
                                "--config requires a value".into(),
                            )
                        })?));
                    }
                    other => {
                        return Err(symbiotic_ai_connect::AiError::Config(format!(
                            "unknown flag {other}"
                        )));
                    }
                }
            }
            let path = config_path.ok_or_else(|| {
                symbiotic_ai_connect::AiError::Config("serve requires --config <json>".into())
            })?;
            let cfg = ServiceConfig::from_json_file(&path)?;
            let running = service::start(cfg, None).await?;
            println!("{}", running.socket_path().display());
            wait_shutdown_signal().await?;
            running.shutdown().await;
            Ok(())
        }
        "vault" => run_vault(args),
        "quota" => {
            let mut binary: Option<PathBuf> = None;
            while let Some(flag) = args.next() {
                match flag.as_str() {
                    "--binary" => {
                        binary = Some(PathBuf::from(args.next().ok_or_else(|| {
                            symbiotic_ai_connect::AiError::Config(
                                "--binary requires a value".into(),
                            )
                        })?));
                    }
                    other => {
                        return Err(symbiotic_ai_connect::AiError::Config(format!(
                            "unknown flag {other}"
                        )));
                    }
                }
            }
            let report = service::query_agy_quota(binary.as_deref()).await?;
            println!("{}", serde_json::to_string_pretty(&report)?);
            Ok(())
        }
        other => Err(symbiotic_ai_connect::AiError::Config(format!(
            "unknown subcommand '{other}'"
        ))),
    }
}

#[cfg(unix)]
async fn wait_shutdown_signal() -> std::io::Result<()> {
    use tokio::signal::unix::{SignalKind, signal};
    let mut term = signal(SignalKind::terminate())?;
    tokio::select! {
        res = tokio::signal::ctrl_c() => res,
        _ = term.recv() => Ok(()),
    }
}

#[cfg(unix)]
fn parse_env(val: &str) -> symbiotic_ai_connect::Result<symbiotic_ai_connect::vault::Environment> {
    use symbiotic_ai_connect::vault::Environment;
    match val {
        "development" => Ok(Environment::Development),
        "staging" => Ok(Environment::Staging),
        "production" => Ok(Environment::Production),
        other => Err(symbiotic_ai_connect::AiError::Config(format!(
            "invalid environment '{other}'"
        ))),
    }
}

#[cfg(unix)]
fn load_key(
    key_file: Option<&std::path::Path>,
) -> symbiotic_ai_connect::Result<symbiotic_ai_connect::vault::VaultKey> {
    use symbiotic_ai_connect::vault::VaultKey;
    if let Some(path) = key_file {
        VaultKey::from_credential_file(path)
    } else {
        VaultKey::from_env()
    }
}

#[cfg(unix)]
fn run_vault(mut args: impl Iterator<Item = String>) -> symbiotic_ai_connect::Result<()> {
    use std::{fs, io::Read, path::PathBuf};
    use symbiotic_ai_connect::{
        AiError,
        vault::{Environment, Vault, VaultKey, ensure_key_outside_vault},
    };
    use zeroize::Zeroizing;

    let action = args
        .next()
        .ok_or_else(|| AiError::Config("vault requires put|list|remove|keygen".into()))?;
    if action == "keygen" {
        let key = VaultKey::generate()?;
        let hex = key.to_hex();
        println!("{}", hex.as_str());
        return Ok(());
    }

    let mut vault_dir: Option<PathBuf> = None;
    let mut environment = Environment::Development;
    let mut key_file: Option<PathBuf> = None;
    let mut name: Option<String> = None;
    let mut scope = "provider_api_key".to_string();
    let mut value_file: Option<PathBuf> = None;

    while let Some(flag) = args.next() {
        let next_val = |flag: &str, it: &mut dyn Iterator<Item = String>| {
            it.next()
                .ok_or_else(|| AiError::Config(format!("{flag} requires a value")))
        };
        match flag.as_str() {
            "--vault-dir" => vault_dir = Some(PathBuf::from(next_val(&flag, &mut args)?)),
            "--environment" => environment = parse_env(&next_val(&flag, &mut args)?)?,
            "--key-file" => key_file = Some(PathBuf::from(next_val(&flag, &mut args)?)),
            "--name" => name = Some(next_val(&flag, &mut args)?),
            "--scope" => scope = next_val(&flag, &mut args)?,
            "--value-file" => value_file = Some(PathBuf::from(next_val(&flag, &mut args)?)),
            other => return Err(AiError::Config(format!("unknown flag {other}"))),
        }
    }

    let dir = vault_dir.ok_or_else(|| AiError::Config("--vault-dir is required".into()))?;
    if let Some(ref kf) = key_file {
        ensure_key_outside_vault(kf, &dir)?;
    }
    let key = load_key(key_file.as_deref())?;

    match action.as_str() {
        "put" => {
            let entry_name = name.ok_or_else(|| AiError::Config("--name is required".into()))?;
            let mut vault = Vault::open(&dir, environment, key)?;
            let mut secret = Zeroizing::new(Vec::new());
            if let Some(path) = value_file {
                *secret = fs::read(path)?;
            } else {
                std::io::stdin().read_to_end(&mut secret)?;
            }
            while matches!(secret.last(), Some(b'\n' | b'\r')) {
                secret.pop();
            }
            let version = vault.put(&entry_name, &scope, &secret)?;
            println!("{{\"name\":{entry_name:?},\"version\":{version}}}");
            Ok(())
        }
        "list" => {
            let vault = Vault::open(&dir, environment, key)?;
            println!("{}", serde_json::to_string_pretty(&vault.list_entries())?);
            Ok(())
        }
        "remove" => {
            let entry_name = name.ok_or_else(|| AiError::Config("--name is required".into()))?;
            let mut vault = Vault::open(&dir, environment, key)?;
            let removed = vault.remove(&entry_name)?;
            println!("{{\"name\":{entry_name:?},\"removed\":{removed}}}");
            Ok(())
        }
        other => Err(AiError::Config(format!("unknown vault action '{other}'"))),
    }
}

#[cfg(unix)]
fn print_usage() {
    eprintln!(
        "Usage:\n  symbiotic-ai-connection-service serve --config <service.json>\n  symbiotic-ai-connection-service vault <keygen|put|list|remove> ...\n  symbiotic-ai-connection-service quota [--binary agy]"
    );
}
