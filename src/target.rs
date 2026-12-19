//! One authority supplies DNS, TLS identity and HTTP Host. Never parse the
//! upstream path as a URL or let request headers select the destination.
use crate::{ensure, invalid};
use http::uri::{Authority, PathAndQuery, Scheme};
use rustls::pki_types::ServerName;
use std::{fmt, io, net::SocketAddr, str::FromStr};

/// HTTP or HTTPS scheme and authority used for the upstream request.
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
            _ => return Err(invalid("unsupported target scheme")),
        };
        let authority: Authority = raw
            .parse()
            .map_err(|_| invalid("invalid target authority"))?;
        ensure(!raw.contains('@'), "target contains userinfo")?;
        let host = authority.host();
        let port = if raw == host {
            default
        } else {
            let port = raw
                .strip_prefix(host)
                .and_then(|s| s.strip_prefix(':'))
                .ok_or_else(|| invalid("invalid target port separator"))?;
            ensure(
                port.bytes().all(|b| b.is_ascii_digit()),
                "non-numeric target port",
            )?;
            port.parse::<u16>()
                .map_err(|_| invalid("invalid target port"))?
        };
        // Preserve the numeric interface scope of IPv6 sockets.
        // Use this same address for the allowlist and the actual dial.
        let socket = if host.starts_with('[') {
            ensure(
                scheme == Scheme::HTTP || !host.contains('%'),
                "scoped HTTPS address",
            )?;
            Some(
                format!("{host}:{port}")
                    .parse()
                    .map_err(|_| invalid("invalid target IPv6 address"))?,
            )
        } else {
            ServerName::try_from(host).map_err(|_| invalid("invalid target host"))?;
            host.parse().ok().map(|ip| SocketAddr::new(ip, port))
        };
        Ok(Self {
            scheme,
            authority,
            port,
            socket,
        })
    }

    /// Host and optional port in HTTP authority form.
    pub fn authority(&self) -> &str {
        self.authority.as_str()
    }
    /// Host without port or IPv6 brackets, suitable for TLS name verification.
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
                .map_err(|_| invalid("invalid target socket address")),
        }
    }
}

impl fmt::Display for Target {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "{}://{}", self.scheme, self.authority)
    }
}

/// The channel base path is prepended once by the caller. OPEN carries
/// only the final path and query, separate from the upstream authority.
#[derive(Debug, PartialEq, Eq)]
pub struct Destination {
    /// Upstream endpoint without the path prefix.
    pub target: Target,
    prefix: String,
}

impl Destination {
    /// Prepend the configured path prefix to a request path and query.
    pub fn path(&self, path: &str) -> Result<PathAndQuery, http::uri::InvalidUri> {
        format!("{}{path}", self.prefix).parse()
    }
}

/// Parse an HTTP or HTTPS base URL with an optional path prefix and no query or fragment.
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
mod tests;
