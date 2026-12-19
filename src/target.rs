//! One authority supplies DNS, TLS identity and HTTP Host. Never parse the
//! upstream path as a URL or let request headers select the destination.
use crate::{ensure, invalid};
use http::uri::{Authority, PathAndQuery, Scheme};
use rustls::pki_types::ServerName;
use std::{fmt, io, net::SocketAddr, str::FromStr};

#[derive(Clone, Debug, Eq, PartialEq)]
pub struct Target {
    scheme: Scheme,
    authority: Authority,
    port: u16,
    socket: Option<SocketAddr>,
}

impl Target {
    fn new(scheme: &str, raw: &str) -> io::Result<Self> {
        let (scheme, default) = match scheme {
            "http" => (Scheme::HTTP, 80),
            "https" => (Scheme::HTTPS, 443),
            _ => return Err(invalid()),
        };
        let authority: Authority = raw.parse().map_err(|_| invalid())?;
        ensure(!raw.contains('@'))?;
        let host = authority.host();
        let port = if raw == host {
            default
        } else {
            let port = raw
                .strip_prefix(host)
                .and_then(|s| s.strip_prefix(':'))
                .ok_or_else(invalid)?;
            ensure(port.bytes().all(|b| b.is_ascii_digit()))?;
            port.parse::<u16>().map_err(|_| invalid())?
        };
        // Preserve the numeric interface scope of legacy IPv6 sockets.
        // Use this same address for the allowlist and the actual dial.
        let socket = if host.starts_with('[') {
            ensure(scheme == Scheme::HTTP || !host.contains('%'))?;
            Some(format!("{host}:{port}").parse().map_err(|_| invalid())?)
        } else {
            ServerName::try_from(host).map_err(|_| invalid())?;
            host.parse().ok().map(|ip| SocketAddr::new(ip, port))
        };
        Ok(Self {
            scheme,
            authority,
            port,
            socket,
        })
    }

    pub fn authority(&self) -> &str {
        self.authority.as_str()
    }
    pub fn host(&self) -> &str {
        self.authority.host().trim_matches(['[', ']'])
    }
    pub(crate) fn port(&self) -> u16 {
        self.port
    }
    pub(crate) fn socket(&self) -> Option<SocketAddr> {
        self.socket
    }
    pub(crate) fn https(&self) -> bool {
        self.scheme == Scheme::HTTPS
    }
}

impl From<SocketAddr> for Target {
    fn from(addr: SocketAddr) -> Self {
        Self {
            scheme: Scheme::HTTP,
            authority: addr.to_string().parse().unwrap(),
            port: addr.port(),
            socket: Some(addr),
        }
    }
}

impl FromStr for Target {
    type Err = io::Error;
    fn from_str(value: &str) -> io::Result<Self> {
        match value.split_once("://") {
            Some((scheme, authority)) => Self::new(scheme, authority),
            None => value
                .parse::<SocketAddr>()
                .map(Self::from)
                .map_err(|_| invalid()),
        }
    }
}

impl fmt::Display for Target {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "{}://{}", self.scheme, self.authority)
    }
}

/// The channel base path is prepended once at the gateway. OPEN carries
/// only the final path and query, separate from the upstream authority.
#[derive(Debug, PartialEq, Eq)]
pub struct Destination {
    pub target: Target,
    prefix: String,
}

impl Destination {
    pub fn path(&self, path: &str) -> Result<PathAndQuery, http::uri::InvalidUri> {
        format!("{}{path}", self.prefix).parse()
    }
}

pub fn target(base: &str) -> Option<Destination> {
    let (scheme, rest) = base.split_once("://")?;
    if rest.contains(['?', '#']) {
        return None;
    }
    let end = rest.find('/').unwrap_or(rest.len());
    let (authority, prefix) = rest.split_at(end);
    let destination = Destination {
        target: Target::new(scheme, authority).ok()?,
        prefix: prefix.to_owned(),
    };
    destination.path("/").ok()?;
    Some(destination)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn channels_keep_the_authority_separate_from_the_path() {
        for (path, host, port, tls) in [
            ("http://gpu.internal:30000", "gpu.internal", 30000, false),
            ("http://localhost", "localhost", 80, false),
            ("https://api.example", "api.example", 443, true),
            ("https://[::1]:8443", "::1", 8443, true),
        ] {
            let dest = target(&format!("{path}/prefix")).unwrap();
            let t = &dest.target;
            assert_eq!((t.host(), t.port(), t.https()), (host, port, tls));
            assert_eq!(t.to_string().parse::<Target>().unwrap(), *t);
            assert_eq!(
                dest.path("/v1/chat/completions?q=x").unwrap(),
                "/prefix/v1/chat/completions?q=x"
            );
        }
        let old = target("http://[fe80::1%3]:80").unwrap();
        let wire: Target = old.target.to_string().parse().unwrap();
        assert_eq!(wire.socket(), Some("[fe80::1%3]:80".parse().unwrap()));

        for bad in [
            "api.example:443",
            "https://api.example:65536",
            "https://api.example:",
            "https://api.example:xyz",
            "https://user@api.example",
            "https://u:p@api.example",
            "https://api.example%2fother",
            "https://[::1]wrong:44",
            "https://[not-ip]",
            "https:///api.example",
            "ftp://api.example",
            "https://api.example?x=y",
            "https://:443",
        ] {
            assert!(target(bad).is_none(), "{bad}");
        }
    }
}
