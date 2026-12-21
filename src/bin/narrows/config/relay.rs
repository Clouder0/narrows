//! Parse relay routes and tenant selectors. The HTTP service owns admission and forwarding.
use http::{HeaderMap, HeaderName, Uri, header::HOST, uri::Authority};
use narrows::relay::{self, MAX_BODY, Target};
use serde::Deserialize;
use std::{net::SocketAddr, path::PathBuf};

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Config {
    pub admin: Option<super::Admin>,
    #[serde(default)]
    pub log: super::Log,
    pub listen: SocketAddr,
    #[serde(deserialize_with = "outer")]
    pub outer: Target,
    pub tls: super::Identity,
    /// Top-level `memory_bytes`: overrides the unit's memory limit.
    #[serde(rename = "memory_bytes")]
    configured_memory: Option<usize>,
    /// The budget the relay runs with ([`Config::parse_with`]).
    #[serde(skip)]
    pub memory: crate::capacity::Memory,
    pub max_body_bytes: usize,
    pub hints: Option<PathBuf>,
    #[serde(default = "default_retry")]
    pub retry_after_seconds: u32,
    #[serde(default = "default_idle")]
    pub body_idle_timeout_seconds: std::num::NonZeroU32,
    #[serde(default)]
    pub allow_anonymous: bool,
    pub tenant_header: Option<String>,
    pub session_header: Option<String>,
    pub routes: Vec<Route>,
}

fn default_idle() -> std::num::NonZeroU32 {
    std::num::NonZeroU32::new(30).unwrap()
}
fn default_retry() -> u32 {
    5
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Route {
    host: Option<String>,
    prefix: Option<String>,
    #[serde(deserialize_with = "target")]
    pub target: Target,
}

fn outer<'de, D: serde::Deserializer<'de>>(d: D) -> Result<Target, D::Error> {
    let address = String::deserialize(d)?;
    if !address
        .parse::<Authority>()
        .is_ok_and(|a| matches!(a.port_u16(), Some(1..)))
    {
        return Err(serde::de::Error::custom("expected outer host:port"));
    }
    format!("https://{address}")
        .parse()
        .map_err(serde::de::Error::custom)
}

fn target<'de, D: serde::Deserializer<'de>>(d: D) -> Result<Target, D::Error> {
    String::deserialize(d)?
        .parse()
        .map_err(serde::de::Error::custom)
}

/// The smallest budget that carries a body of `max_body_bytes`, in whole
/// MiB: the body whole in `bodies`, a quarter of the budget (as
/// `Relay::inbound_limit`), and its scan and metadata
/// ([`relay::largest_body`]).
pub fn min_memory(max_body_bytes: usize) -> usize {
    (64..)
        .map(|mib: usize| mib << 20)
        .find(|&bytes| {
            bytes / 4 >= max_body_bytes
                && relay::largest_body(bytes).is_ok_and(|b| b >= max_body_bytes)
        })
        .expect("max_body_bytes is at most MAX_BODY")
}

impl Config {
    pub fn parse(text: &str) -> Result<Self, crate::Error> {
        Self::parse_with(text, crate::capacity::limit())
    }

    /// Parse with `limit` as the unit's memory limit. The budget must
    /// carry a body of `max_body_bytes`.
    pub fn parse_with(text: &str, limit: Option<usize>) -> Result<Self, crate::Error> {
        let mut config = Self::parse_fields(text)?;
        let memory = crate::capacity::Memory::new(config.configured_memory, limit, 1)?;
        let min = min_memory(config.max_body_bytes);
        if memory.bytes < min {
            return Err(memory
                .refused(format!(
                    "relay memory_bytes must be at least {min} ({} MiB) to carry \
                     max_body_bytes",
                    min >> 20
                ))
                .into());
        }
        config.memory = memory;
        Ok(config)
    }

    fn parse_fields(text: &str) -> Result<Self, &'static str> {
        let mut config: Self =
            toml::from_str(text).map_err(|_| "invalid relay TOML, see examples/relay.toml")?;
        if !(1..=MAX_BODY).contains(&config.max_body_bytes) {
            return Err("invalid max_body_bytes");
        }
        for name in [&mut config.tenant_header, &mut config.session_header]
            .into_iter()
            .flatten()
        {
            *name = name
                .parse::<HeaderName>()
                .map_err(|_| "invalid header name")?
                .to_string();
        }
        if config.routes.is_empty()
            || config.routes.iter().any(|r| {
                (r.host.is_none() && r.prefix.is_none())
                    || r.prefix.as_ref().is_some_and(|s| !s.starts_with('/'))
                    || r.host
                        .as_ref()
                        .is_some_and(|s| !s.parse::<Authority>().is_ok_and(|a| a.host() == s))
            })
        {
            return Err("expected at least one route, each with a host and/or path prefix");
        }
        Ok(config)
    }

    pub fn route(&self, uri: &Uri, headers: &HeaderMap) -> Option<(usize, &Route)> {
        let authority = headers
            .get(HOST)
            .and_then(|v| Authority::try_from(v.as_bytes()).ok());
        let host = uri
            .host()
            .or_else(|| authority.as_ref().map(Authority::host));
        self.routes.iter().enumerate().find(|(_, r)| {
            r.prefix.as_ref().is_none_or(|p| uri.path().starts_with(p))
                && r.host
                    .as_ref()
                    .is_none_or(|h| host.is_some_and(|value| h.eq_ignore_ascii_case(value)))
        })
    }

    pub fn tenant(&self, headers: &HeaderMap) -> Option<i64> {
        // A custom selector must be present even if another key is supplied.
        // Include all supplied API keys so that changing a secondary key also
        // changes the tenant. Frame names and values for multi-key requests.
        let primary = self.tenant_header.as_deref();
        let names = [
            primary.filter(|n| !matches!(*n, "authorization" | "x-api-key")),
            Some("authorization"),
            Some("x-api-key"),
        ];
        let mut keys = names.into_iter().flatten().flat_map(|name| {
            headers
                .get_all(name)
                .iter()
                .filter(|v| !v.as_bytes().is_empty())
                .map(move |v| (name, v.as_bytes()))
        });
        let Some(first) = keys.next() else {
            return self.allow_anonymous.then_some(0);
        };
        if let Some(name) = primary
            && headers
                .get_all(name)
                .iter()
                .all(|v| v.as_bytes().is_empty())
            && !self.allow_anonymous
        {
            return None;
        }
        let hash = if let Some(second) = keys.next() {
            let mut hash =
                blake3::Hasher::new_derive_key("narrows relay multiple credential fields v1");
            for (name, value) in [first, second].into_iter().chain(keys) {
                for part in [name.as_bytes(), value] {
                    hash.update(&(part.len() as u64).to_le_bytes());
                    hash.update(part);
                }
            }
            hash.finalize()
        } else {
            blake3::hash(first.1)
        };
        let id = i64::from_be_bytes(*hash.as_bytes().first_chunk().unwrap());
        Some(if id == 0 { 1 } else { id })
    }

    pub fn session(&self, headers: &HeaderMap) -> Option<u64> {
        let value = headers.get(self.session_header.as_ref()?)?;
        Some(u64::from_be_bytes(
            *blake3::hash(value.as_bytes())
                .as_bytes()
                .first_chunk()
                .unwrap(),
        ))
    }
}

#[cfg(test)]
mod tests;

pub fn parse(
    text: &str,
) -> Result<super::Loaded<(Config, tokio_rustls::TlsConnector)>, crate::Error> {
    let config = Config::parse(text)?;
    let memory = config.memory;
    let tls = config
        .tls
        .load()?
        .client()
        .map_err(|_| "invalid relay TLS certificate or key")?;
    Ok(super::Loaded {
        admin: config.admin,
        log: config.log,
        memory,
        value: (config, tls),
    })
}
