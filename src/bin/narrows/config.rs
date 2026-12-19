use http::{HeaderMap, HeaderName, Uri, header::HOST, uri::Authority};
use narrows::relay::{MAX_BODY, Target};
use serde::Deserialize;
use std::{net::SocketAddr, path::PathBuf};

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Config {
    pub listen: SocketAddr,
    #[serde(deserialize_with = "outer")]
    pub outer: Target,
    pub ca: String,
    pub cert: String,
    pub key: String,
    pub memory_mib: usize,
    pub max_body_bytes: usize,
    pub hints: Option<PathBuf>,
    #[serde(default = "default_retry")]
    pub retry_after: u32,
    #[serde(default)]
    pub allow_anonymous: bool,
    pub tenant_header: Option<String>,
    pub session_header: Option<String>,
    pub routes: Vec<Route>,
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

impl Config {
    pub fn parse(text: &str) -> Result<Self, &'static str> {
        let mut config: Self =
            toml::from_str(text).map_err(|_| "invalid relay TOML, see examples/relay.toml")?;
        if config.memory_mib == 0
            || config.memory_mib > tokio::sync::Semaphore::MAX_PERMITS >> 20
            || !(1..=MAX_BODY).contains(&config.max_body_bytes)
        {
            return Err("invalid memory_mib or max_body_bytes");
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
mod tests {
    use super::*;
    const EXAMPLE: &str = include_str!("../../../examples/relay.toml");

    #[test]
    fn first_match_requires_both_host_and_path_when_configured() {
        let config = Config::parse(EXAMPLE).unwrap();
        for (url, route) in [
            ("http://API.example.org:8080/v1/chat", 0),
            ("http://api.example.org/other", 1),
            ("http://example.org/v1/chat", 1),
        ] {
            assert_eq!(
                config
                    .route(&url.parse().unwrap(), &HeaderMap::new())
                    .unwrap()
                    .0,
                route
            );
        }
        assert!(Config::parse(&EXAMPLE.replace("127.0.0.1:7443", "localhost")).is_err());
        assert!(Config::parse(&EXAMPLE.replace("67108864", "268435457")).is_err());
    }

    #[test]
    fn anonymous_is_opt_in_and_credentials_and_session_are_separate() {
        let mut config = Config::parse(EXAMPLE).unwrap();
        let mut h = HeaderMap::new();
        assert_eq!(config.tenant(&h), None);
        config.allow_anonymous = true;
        assert_eq!(config.tenant(&h), Some(0));
        h.insert("authorization", "Bearer a".parse().unwrap());
        let tenant = config.tenant(&h).unwrap();
        assert_ne!(tenant, 0);
        assert_eq!(
            tenant.to_be_bytes(),
            *blake3::hash(b"Bearer a")
                .as_bytes()
                .first_chunk::<8>()
                .unwrap()
        );
        h.insert("authorization", "Bearer b".parse().unwrap());
        assert_ne!(config.tenant(&h), Some(tenant));
        let custom = Config::parse(
            &EXAMPLE
                .replace("# tenant_header", "tenant_header")
                .replace("# session_header", "session_header"),
        )
        .unwrap();
        assert_eq!(custom.tenant(&h), None);
        h.append("x-tenant-key", "".parse().unwrap());
        assert_eq!(custom.tenant(&h), None);
        h.append("x-tenant-key", "tenant".parse().unwrap());
        let primary = custom.tenant(&h).unwrap();
        assert_eq!(custom.session(&h), None);
        h.insert("x-session-id", "s".parse().unwrap());
        assert!(custom.session(&h).is_some());
        assert_eq!(custom.tenant(&h), Some(primary));
        h.insert("x-api-key", "one".parse().unwrap());
        let both = custom.tenant(&h).unwrap();
        assert_ne!(both, primary);
        h.insert("x-api-key", "two".parse().unwrap());
        assert_ne!(custom.tenant(&h), Some(both));
        h.append("x-api-key", "one".parse().unwrap());
        assert_ne!(custom.tenant(&h), Some(both));
    }
}
