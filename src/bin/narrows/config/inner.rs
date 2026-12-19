//! Build the inner dialer and worker configuration. The worker inherits the
//! parsed store settings without reopening the TOML during handover.
use super::{Identity, wan};
use crate::Error;
use narrows::{Compression, InnerConfig, WorkerConfig};
use serde::Deserialize;
use std::net::SocketAddr;

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct File {
    outer: SocketAddr,
    #[serde(default)]
    tunnel: bool,
    wan_tls: Option<Identity>,
    server_name: Option<String>,
    #[serde(default)]
    compression: Compression,
    worker: WorkerConfig,
}

pub fn parse(text: &str) -> Result<InnerConfig, Error> {
    let file: File =
        toml::from_str(text).map_err(|_| "invalid inner TOML, see examples/inner.toml")?;
    let tls = match (wan(file.tunnel, file.wan_tls)?, file.server_name) {
        (Some(tls), Some(name)) => Some((tls, name)),
        (None, None) => None,
        _ => return Err("server_name is required only for WAN TLS".into()),
    };
    Ok(InnerConfig::new(
        file.outer,
        tls,
        file.worker,
        file.compression,
    )?)
}
