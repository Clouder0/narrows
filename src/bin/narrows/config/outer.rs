//! Parse outer bindings and build its validated TLS and admission policy.
//! Binding happens in the command runner.
use super::{Identity, wan};
use crate::Error;
use narrows::{Compression, OuterConfig, OuterLimits};
use serde::Deserialize;
use std::net::SocketAddr;

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
pub(super) struct File {
    pub admin: Option<super::Admin>,
    #[serde(default)]
    pub log: super::Log,
    memory_bytes: Option<usize>,
    listen: SocketAddr,
    wan_listen: SocketAddr,
    tls: Identity,
    #[serde(default)]
    tunnel: bool,
    wan_tls: Option<Identity>,
    #[serde(default)]
    limits: OuterLimits,
    #[serde(default = "Compression::for_relay")]
    compression: Compression,
}

pub struct Config {
    pub listen: SocketAddr,
    pub wan_listen: SocketAddr,
    pub service: OuterConfig,
}

pub fn parse(text: &str) -> Result<super::Loaded<Config>, Error> {
    parse_with(text, crate::capacity::limit())
}

/// Parse with `limit` as the unit's memory limit.
pub fn parse_with(text: &str, limit: Option<usize>) -> Result<super::Loaded<Config>, Error> {
    let file: File =
        toml::from_str(text).map_err(|_| "invalid outer TOML, see examples/outer.toml")?;
    let tls = wan(file.tunnel, file.wan_tls)?;
    let memory = crate::capacity::Memory::new(file.memory_bytes, limit, 1)?;
    let mut limits = file.limits;
    limits.memory_bytes = memory.bytes;
    let service = OuterConfig::new(file.tls.load()?, tls, limits, file.compression)
        .map_err(|e| memory.refused(e))?;
    Ok(super::Loaded {
        admin: file.admin,
        log: file.log,
        memory,
        value: Config {
            listen: file.listen,
            wan_listen: file.wan_listen,
            service,
        },
    })
}
