//! Shared PEM paths and explicit WAN security choice. Each role owns its schema.
use narrows::Tls;
use serde::Deserialize;
use std::io;

pub mod inner;
pub mod outer;
pub mod relay;

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Identity {
    ca: String,
    cert: String,
    key: String,
}

impl Identity {
    pub fn load(&self) -> io::Result<Tls> {
        // Fuzzing reaches the checks after TLS without opening named files.
        #[cfg(fuzzing)]
        return crate::fuzz_identity();
        #[cfg_attr(fuzzing, allow(unreachable_code))]
        Tls::load(&self.ca, &self.cert, &self.key)
            .map_err(|_| io::Error::other("cannot load TLS ca, cert or key"))
    }
}

fn wan(tunnel: bool, identity: Option<Identity>) -> Result<Option<Tls>, crate::Error> {
    match (tunnel, identity) {
        (true, None) => Ok(None),
        (false, Some(identity)) => Ok(Some(identity.load()?)),
        _ => Err("choose either tunnel = true or [wan_tls]".into()),
    }
}

#[cfg(test)]
pub(crate) mod tests;

#[derive(Clone, Copy, Deserialize, PartialEq)]
#[serde(deny_unknown_fields)]
pub struct Admin {
    pub listen: std::net::SocketAddr,
}

#[derive(Clone, Copy, Default, Deserialize)]
#[serde(default, deny_unknown_fields)]
pub struct Log {
    pub level: narrows::logging::Level,
    pub access: bool,
}

pub struct Loaded<T> {
    pub admin: Option<Admin>,
    pub log: Log,
    /// The role's budget, logged at start.
    pub memory: crate::capacity::Memory,
    pub value: T,
}
