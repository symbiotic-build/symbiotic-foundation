use serde_json::{Value, json};
use std::{io::Read, path::PathBuf};
use symbiotic_core_service::server;
const USAGE: &str = "Usage: symbiotic-core [--state DIR] [--socket PATH] serve [--socket PATH] [--allow-uid UID]... [--allow-read-uid UID]...\n       symbiotic-core [--state DIR] [--socket PATH] <job.create|job.transition|job.heartbeat|job.list|request.record|request.list|request.buckets|budget.get|decision.answer|events.since> <JSON|->\n       symbiotic-core [--state DIR] [--socket PATH] reconcile --day YYYY-MM-DD --warden-state DIR\nState defaults to SYMBIOTIC_CORE_STATE; socket defaults to SYMBIOTIC_CORE_SOCKET or <state>/core.sock.\n";

#[tokio::main(flavor = "current_thread")]
async fn main() -> std::process::ExitCode {
    match run().await {
        Ok(code) => std::process::ExitCode::from(code),
        Err(e) => {
            eprintln!("{e}");
            std::process::ExitCode::from(2)
        }
    }
}
async fn run() -> Result<u8, Box<dyn std::error::Error>> {
    let mut args = std::env::args().skip(1).collect::<Vec<_>>();
    if args == ["--help"] {
        print!("{USAGE}");
        return Ok(0);
    }
    if args == ["--version"] || args == ["-V"] {
        println!("symbiotic-core {}", env!("CARGO_PKG_VERSION"));
        return Ok(0);
    }
    let mut state: Option<PathBuf> = None;
    let mut socket_path: Option<PathBuf> = None;
    while let Some(flag) = args.first().map(String::as_str) {
        match flag {
            "--state" if state.is_none() => {
                if args.len() < 2 {
                    return Err(USAGE.into());
                }
                state = Some(PathBuf::from(&args[1]));
                args.drain(..2);
            }
            "--socket" if socket_path.is_none() => {
                if args.len() < 2 {
                    return Err(USAGE.into());
                }
                socket_path = Some(PathBuf::from(&args[1]));
                args.drain(..2);
            }
            _ => break,
        }
    }
    if state.is_none() {
        state = std::env::var_os("SYMBIOTIC_CORE_STATE").map(PathBuf::from);
    }
    let env_socket = || {
        std::env::var_os("SYMBIOTIC_CORE_SOCKET")
            .filter(|v| !v.is_empty())
            .map(PathBuf::from)
    };
    let call = args.first().ok_or(USAGE)?.as_str();
    if call == "serve" {
        let state = state.ok_or(USAGE)?;
        let mut allowed_uids: Vec<u32> = Vec::new();
        let mut read_uids: Vec<u32> = Vec::new();
        let (pairs, remainder) = args[1..].as_chunks::<2>();
        if !remainder.is_empty() {
            return Err(USAGE.into());
        }
        for pair in pairs {
            match pair[0].as_str() {
                "--socket" if socket_path.is_none() => socket_path = Some(PathBuf::from(&pair[1])),
                "--allow-uid" => {
                    let uid = pair[1].parse::<u32>().map_err(|_| USAGE)?;
                    if !allowed_uids.contains(&uid) {
                        allowed_uids.push(uid);
                    }
                }
                "--allow-read-uid" => {
                    let uid = pair[1].parse::<u32>().map_err(|_| USAGE)?;
                    if !read_uids.contains(&uid) {
                        read_uids.push(uid);
                    }
                }
                _ => return Err(USAGE.into()),
            }
        }
        let socket_path = socket_path.or_else(env_socket);
        server::serve_with_roles(&state, socket_path.as_deref(), &allowed_uids, &read_uids).await?;
        return Ok(0);
    }
    let client_socket = match (socket_path.or_else(env_socket), state) {
        (Some(sock), _) => sock,
        (None, Some(dir)) => dir.join("core.sock"),
        (None, None) => return Err(USAGE.into()),
    };
    let value = if call == "reconcile" {
        let mut day = None;
        let mut warden = None;
        let (pairs, remainder) = args[1..].as_chunks::<2>();
        for pair in pairs {
            match pair[0].as_str() {
                "--day" if day.is_none() => day = Some(pair[1].clone()),
                "--warden-state" if warden.is_none() => warden = Some(pair[1].clone()),
                _ => return Err(USAGE.into()),
            }
        }
        if !remainder.is_empty() {
            return Err(USAGE.into());
        }
        // The server resolves paths from its own working directory, so send an absolute one.
        let warden = std::path::absolute(warden.ok_or(USAGE)?)?;
        json!({"day":day.ok_or(USAGE)?,"warden_state":warden})
    } else {
        if ![
            "job.create",
            "job.transition",
            "job.heartbeat",
            "job.list",
            "request.record",
            "request.list",
            "request.buckets",
            "budget.get",
            "decision.answer",
            "events.since",
        ]
        .contains(&call)
            || args.len() != 2
        {
            return Err(USAGE.into());
        }
        let mut text = args[1].clone();
        if text == "-" {
            text.clear();
            std::io::stdin().read_to_string(&mut text)?;
        }
        serde_json::from_str::<Value>(&text)?
    };
    let response = server::request_at(&client_socket, call, value).await?;
    if let Some(error) = response.get("error") {
        eprintln!("{error}");
        return Ok(if call == "reconcile" { 2 } else { 1 });
    }
    let ok = response
        .get("ok")
        .ok_or("core response has neither ok nor error")?;
    if call == "reconcile" {
        println!("{}", serde_json::to_string_pretty(ok)?);
        Ok(if ok["passed"] == true { 0 } else { 1 })
    } else {
        println!("{ok}");
        Ok(0)
    }
}
