//! Unix proxy validation and the CLI/login loopback bridge.

use crate::cli::egress_bridge::EgressBridge;
use std::{
    path::{Component, Path},
    sync::Arc,
};
use tokio::sync::Semaphore;

pub(crate) fn valid(raw: &str) -> bool {
    let Some(path) = raw.strip_prefix("unix://") else {
        return false;
    };
    path.starts_with('/')
        && !path.starts_with("//")
        && path.len() > 1
        && !path
            .bytes()
            .any(|b| b <= 0x20 || b == 0x7f || b == b'?' || b == b'#')
        && Path::new(path)
            .components()
            .all(|component| matches!(component, Component::RootDir | Component::Normal(_)))
}

pub(crate) fn bridge(
    raw: Option<&str>,
    exit_places: Arc<Semaphore>,
) -> Result<Option<EgressBridge>, String> {
    raw.map(|raw| {
        if !valid(raw) {
            return Err("egress_proxy must be unix:///absolute/clean/path".into());
        }
        EgressBridge::start(raw[7..].into(), "passthrough".into(), exit_places)
    })
    .transpose()
}

pub(crate) fn client(
    mut builder: reqwest::ClientBuilder,
    bridge: Option<&EgressBridge>,
) -> Result<reqwest::Client, reqwest::Error> {
    if let Some(bridge) = bridge {
        builder = builder.proxy(reqwest::Proxy::all(bridge.proxy_url())?);
    }
    builder.build()
}
