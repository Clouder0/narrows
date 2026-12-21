//! Build the inner dialer and worker configuration. The worker inherits the
//! parsed store settings without reopening the TOML during handover.
use super::{Identity, wan};
use crate::Error;
use narrows::{Compression, InnerConfig, WorkerConfig};
use serde::Deserialize;
use std::net::SocketAddr;

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
pub(super) struct File {
    pub admin: Option<super::Admin>,
    #[serde(default)]
    pub log: super::Log,
    memory_bytes: Option<usize>,
    outer: SocketAddr,
    #[serde(default)]
    tunnel: bool,
    wan_tls: Option<Identity>,
    server_name: Option<String>,
    #[serde(default)]
    compression: Compression,
    worker: WorkerConfig,
}

pub fn parse(text: &str) -> Result<super::Loaded<InnerConfig>, Error> {
    parse_with(text, crate::capacity::limit())
}

/// Parse with `limit` as the unit's memory limit.
pub fn parse_with(text: &str, limit: Option<usize>) -> Result<super::Loaded<InnerConfig>, Error> {
    // The parser's messages can quote the file; pass on only the
    // allowlist's own, which quote nothing.
    let mut file: File = toml::from_str(text).map_err(|e| {
        if e.message().contains("allowlist") {
            format!("invalid inner TOML: {}", e.message())
        } else {
            "invalid inner TOML, see examples/inner.toml".to_owned()
        }
    })?;
    // A reload starts a second worker beside the draining one.
    let memory = crate::capacity::Memory::new(file.memory_bytes, limit, 2)?;
    file.worker.memory_bytes = memory.bytes;
    let tls = match (wan(file.tunnel, file.wan_tls)?, file.server_name) {
        (Some(tls), Some(name)) => Some((tls, name)),
        (None, None) => None,
        _ => return Err("server_name is required only for WAN TLS".into()),
    };
    let value = InnerConfig::with_log_level(
        file.outer,
        tls,
        file.worker,
        file.compression,
        file.log.level,
    )
    .map_err(|e| memory.refused(e))?;
    Ok(super::Loaded {
        admin: file.admin,
        log: file.log,
        memory,
        value,
    })
}
