//! Narrows v1 transports one upstream attempt. Routing,
//! metering, identity rewriting and retries belong to the embedding application.
#![warn(missing_docs)]
#[macro_use]
pub mod logging;
mod budget;
use budget::held_bytes;
mod dedup;
mod deltas;
mod headers;
mod hints;
mod inner;
pub mod ir;
pub mod observe;
mod outer;
mod queue;
mod rate;
mod reason;
pub mod relay;
mod store;
mod target;
mod transport;
mod upload;
mod wire;
pub use inner::generation::{InnerConfig, InnerService, WorkerMode, serve_inner};
pub use inner::worker::{WorkerConfig, inner_worker};
pub use outer::server::{OuterConfig, OuterService, serve_outer};
pub use transport::{Compression, Tls};
#[cfg(fuzzing)]
#[doc(hidden)]
pub mod fuzz;
#[cfg(test)]
#[path = "../tests/vectors/mod.rs"]
mod vectors;
pub use dedup::{Part, fingerprint};
pub use outer::OuterLimits;
pub use wire::dump;

use bytes::Bytes;
use futures_util::{Stream, TryStreamExt};
use http_body_util::{BodyExt, StreamBody};
use std::io;
use std::time::Duration;
const FLUSH: Duration = Duration::from_millis(2);
const RATE: usize = 30_000_000 / 8;

const MAX_UPLOAD_TIME: Duration = Duration::from_secs(120);
const RETENTION_SECS: u64 = 3600;

fn is_fresh(used: u64, time: u64) -> bool {
    time.saturating_sub(used) < RETENTION_SECS
}

type Volume = [u8; 16];

// CRC-32C protects every durable record and snapshot file.
const CRC: crc::Crc<u32, crc::Table<16>> = crc::Crc::<u32, crc::Table<16>>::new(&crc::CRC_32_ISCSI);

fn now() -> u64 {
    std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .unwrap_or_default()
        .as_secs()
}

// Never interpolate peer input into errors that may reach stderr.
fn invalid(context: &'static str) -> io::Error {
    io::Error::new(io::ErrorKind::InvalidData, Context(context))
}

// The literal of a failure site, recoverable as `&'static str` for the
// failure line's `detail` (docs/design/observability.md D5).
#[derive(Debug)]
struct Context(&'static str);
impl std::fmt::Display for Context {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str(self.0)
    }
}
impl std::error::Error for Context {}

// The context literal of an `invalid` error, or `fallback` for any other
// I/O error. Never the error's text, which may carry peer input.
fn context(e: &io::Error, fallback: &'static str) -> &'static str {
    e.get_ref()
        .and_then(|e| e.downcast_ref::<Context>())
        .map_or(fallback, |c| c.0)
}
fn ensure(ok: bool, context: &'static str) -> io::Result<()> {
    if ok { Ok(()) } else { Err(invalid(context)) }
}

/// Reject a reload that changes fields read only at startup.
/// Each entry names a field and whether it changed.
pub fn require_unchanged(fields: &[(&str, bool)]) -> io::Result<()> {
    let changed: Vec<_> = fields
        .iter()
        .filter_map(|&(field, changed)| changed.then_some(field))
        .collect();
    if changed.is_empty() {
        Ok(())
    } else {
        Err(io::Error::other(format!(
            "restart required: {}",
            changed.join(", ")
        )))
    }
}

/// Accept the next connection. Retry transient errors and back off for a
/// second on resource exhaustion (e.g. the open file limit) rather than fail.
pub async fn accept(listener: &tokio::net::TcpListener) -> tokio::net::TcpStream {
    use io::ErrorKind::*;
    loop {
        match listener.accept().await {
            Ok((socket, _)) => return socket,
            Err(e)
                if matches!(
                    e.kind(),
                    ConnectionRefused | ConnectionAborted | ConnectionReset
                ) => {}
            Err(_) => tokio::time::sleep(std::time::Duration::from_secs(1)).await,
        }
    }
}

/// Streaming relay response. Dropping the body cancels an unfinished attempt.
pub type Body = http_body_util::combinators::BoxBody<Bytes, io::Error>;

fn stream_body(stream: impl Stream<Item = io::Result<Bytes>> + Send + Sync + 'static) -> Body {
    StreamBody::new(stream.map_ok(hyper::body::Frame::data)).boxed()
}

#[cfg(test)]
#[path = "../tests/support/unit.rs"]
mod test_support;
