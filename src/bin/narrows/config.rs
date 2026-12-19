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
        Tls::load(&self.ca, &self.cert, &self.key)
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
mod tests;
