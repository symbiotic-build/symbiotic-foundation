use super::*;

mod native_mode;
mod pool_and_config;
mod queue;
mod quota_and_receipts;
mod trace_archive;
mod transport_and_edges;

use super::make_program::make_program;
use symbiotic_ai_runtime::RuntimeConfig;
use symbiotic_harness::{HarnessClient, protocol::InvokeRequest};

fn test_account(id: &str, driver: DriverKind) -> CliAccountConfig {
    CliAccountConfig {
        tenant: "default".into(),
        id: id.into(),
        family: "agy".into(),
        driver,
        binary: Some("/unused/agy".into()),
        tested_binary_sha256: None,
        home_dir: None,
        api_key_file: None,
        default_model: None,
        egress_proxy: None,
        env: BTreeMap::new(),
        max_in_flight: 1,
        cooldown_secs: 60,
        enabled: true,
    }
}

/// Use a program of the test and name its content as tested.
fn use_binary(account: &mut CliAccountConfig, binary: std::path::PathBuf) {
    use sha2::Digest;
    account.tested_binary_sha256 = Some(hex::encode(sha2::Sha256::digest(
        fs::read(&binary).unwrap(),
    )));
    account.binary = Some(binary);
}

fn base_gateway_config(dir: &Path, cli: CliConfig) -> GatewayConfig {
    fs::set_permissions(dir, fs::Permissions::from_mode(0o700)).unwrap();
    let mut cfg: GatewayConfig = serde_json::from_value(serde_json::json!({
        "state_dir": dir.join("state"),
        "core_socket_path": dir.join("core.sock"),
        "max_secret_bytes": 65536,
        "max_header_bytes": 65536,
        "io_timeout_seconds": 2,
        "passthrough": {
            "socket_path": dir.join("pass.sock"),
            "max_connections": 8,
            "routes": []
        }
    }))
    .unwrap();
    cfg.cli = Some(cli);
    cfg
}

fn test_invoke(family: &str, mode: Mode) -> InvokeRequest {
    InvokeRequest {
        family: family.into(),
        model: None,
        mode,
        prompt: "hi".into(),
        system_prompt_append: None,
        json_schema: None,
        timeout_secs: None,
        mcp_tools: vec![],
    }
}
