//! Launch with one protected JSON configuration path; diagnostics contain static codes only.
#[cfg(unix)]
#[tokio::main]
async fn main() {
    if let Err(error) = run().await {
        eprintln!("{error}");
        std::process::exit(1);
    }
}

#[cfg(unix)]
async fn run() -> Result<(), Box<dyn std::error::Error>> {
    use symbiotic_gateway::GatewayError;
    use symbiotic_gateway::{Gateway, GatewayConfig, cli, passthrough, secrets::SecretSource};
    symbiotic_gateway::protect_process().map_err(|_| GatewayError::StateUnavailable)?;
    let mut args = std::env::args_os().skip(1);
    let first = args.next().ok_or(GatewayError::InvalidRequest)?;
    if first == "--version" || first == "-V" {
        if args.next().is_some() {
            return Err(GatewayError::InvalidRequest.into());
        }
        println!("symbiotic-gateway {}", env!("CARGO_PKG_VERSION"));
        return Ok(());
    }
    if first == "login" {
        symbiotic_core::logging::init(None)?;
        return import_login(args).map_err(Into::into);
    }
    if first == "quota" {
        symbiotic_core::logging::init(None)?;
        let binary = match args.next() {
            None => None,
            Some(flag) if flag == std::ffi::OsStr::new("--binary") => {
                let p = args.next().ok_or(GatewayError::InvalidRequest)?;
                if args.next().is_some() {
                    return Err(GatewayError::InvalidRequest.into());
                }
                Some(std::path::PathBuf::from(p))
            }
            Some(_) => return Err(GatewayError::InvalidRequest.into()),
        };
        let report = cli::query_agy_quota(binary.as_deref()).await?;
        println!("{}", serde_json::to_string_pretty(&report)?);
        return Ok(());
    }
    let path = if first == "--child" {
        symbiotic_supervise::watch_parent(|| Ok(())).map_err(|_| GatewayError::StateUnavailable)?;
        args.next().ok_or(GatewayError::InvalidRequest)?
    } else {
        first
    };
    if args.next().is_some() {
        return Err(GatewayError::InvalidRequest.into());
    }
    let bytes = SecretSource::OwnerOnlyFile { path: path.into() }.load(1024 * 1024)?;
    let config: GatewayConfig = serde_json::from_slice(&bytes).map_err(
        |_| "invalid configuration: supported secret backends are `owner_only_file`, `login_file`, and `vault_socket`",
    )?;
    symbiotic_core::logging::init(config.log.as_deref())?;
    let process = Gateway::open(config)?;
    let pass_routes = !process.config().passthrough.routes.is_empty();
    let pass_listener = if pass_routes {
        Some(passthrough::bind(&process)?)
    } else {
        None
    };
    let cli_listener = cli::bind(&process)?;
    match (pass_listener, cli_listener) {
        (Some(p), Some(c)) => Ok(symbiotic_gateway::serve_both(process, p, c).await?),
        (Some(p), None) => Ok(passthrough::serve(process, p).await?),
        (None, Some(c)) => Ok(cli::serve(process, c).await?),
        (None, None) => Err(GatewayError::InvalidRequest.into()),
    }
}

#[cfg(not(unix))]
fn main() {
    eprintln!("gateway requires Unix sockets and owner-only filesystem protection");
    std::process::exit(1);
}

#[cfg(unix)]
fn import_login(
    mut args: impl Iterator<Item = std::ffi::OsString>,
) -> Result<(), symbiotic_gateway::GatewayError> {
    use symbiotic_gateway::GatewayError::InvalidRequest;
    use symbiotic_gateway::{login::import_native, secrets::LoginFamily};
    if args.next().as_deref() != Some(std::ffi::OsStr::new("import")) {
        return Err(InvalidRequest);
    }
    let (mut family, mut native, mut store, mut replace) = (None, None, None, false);
    while let Some(flag) = args.next() {
        match flag.to_str() {
            Some("--family") if family.is_none() => {
                family = Some(
                    match args.next().as_deref().and_then(|value| value.to_str()) {
                        Some("chatgpt_codex") => LoginFamily::ChatgptCodex,
                        Some("xai_grok") => LoginFamily::XaiGrok,
                        Some("kimi_code") => LoginFamily::KimiCode,
                        Some("anthropic_claude") => LoginFamily::AnthropicClaude,
                        _ => return Err(InvalidRequest),
                    },
                );
            }
            Some("--native") if native.is_none() => {
                native = Some(std::path::PathBuf::from(args.next().ok_or(InvalidRequest)?))
            }
            Some("--store") if store.is_none() => {
                store = Some(std::path::PathBuf::from(args.next().ok_or(InvalidRequest)?))
            }
            Some("--replace") if !replace => replace = true,
            _ => return Err(InvalidRequest),
        }
    }
    import_native(
        family.ok_or(InvalidRequest)?,
        &native.ok_or(InvalidRequest)?,
        &store.ok_or(InvalidRequest)?,
        replace,
        1024 * 1024,
    )
}
