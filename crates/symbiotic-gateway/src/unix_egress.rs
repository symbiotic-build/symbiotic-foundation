//! Reqwest's Unix socket transport skips CONNECT, so reuse the authenticated CLI bridge.

use crate::cli::egress_bridge::EgressBridge;
use std::{
    error::Error as _,
    path::{Component, Path},
};

/// Reqwest wraps hyper-util's CONNECT tunnel error without exposing its type.
/// A TLS or provider I/O failure after CONNECT has no tunnel error in its chain.
pub(crate) fn proxy_connect_failed(error: &reqwest::Error) -> bool {
    if !error.is_connect() {
        return false;
    }
    let mut source = error.source();
    while let Some(error) = source {
        if error.to_string().starts_with("tunnel error: ") {
            return true;
        }
        source = error.source();
    }
    false
}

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

pub(crate) fn bridge(raw: Option<&str>) -> Result<Option<EgressBridge>, String> {
    raw.map(|raw| {
        if !valid(raw) {
            return Err("egress_proxy must be unix:///absolute/clean/path".into());
        }
        EgressBridge::start(raw[7..].into(), "passthrough".into())
    })
    .transpose()
}

pub(crate) fn tracked_bridge(raw: &str, route_label: &str) -> Result<EgressBridge, String> {
    if !valid(raw) {
        return Err("egress_proxy must be unix:///absolute/clean/path".into());
    }
    EgressBridge::start_tracked(raw[7..].into(), route_label.into())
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
