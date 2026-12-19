//! Narrows v1 transports one upstream attempt. Routing,
//! metering, identity rewriting and retries belong to the embedding application.
#![warn(missing_docs)]
#[macro_use]
pub mod logging;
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

fn now() -> u64 {
    std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .unwrap_or_default()
        .as_secs()
}

// Never interpolate peer input into errors that may reach stderr.
fn invalid(context: &'static str) -> io::Error {
    io::Error::new(io::ErrorKind::InvalidData, context)
}
fn ensure(ok: bool, context: &'static str) -> io::Result<()> {
    if ok { Ok(()) } else { Err(invalid(context)) }
}

// Keep the charge until the last clone or slice releases the backing data.
// The caller decides what to charge and when to take the permit.
fn held_bytes<D: AsRef<[u8]> + Send + 'static, G: Send + 'static>(data: D, guard: G) -> Bytes {
    struct Held<D, G> {
        data: D,
        _guard: G,
    }

    impl<D: AsRef<[u8]>, G> AsRef<[u8]> for Held<D, G> {
        fn as_ref(&self) -> &[u8] {
            self.data.as_ref()
        }
    }

    Bytes::from_owner(Held {
        data,
        _guard: guard,
    })
}

/// Streaming relay response. Dropping the body cancels an unfinished attempt.
pub type Body = http_body_util::combinators::BoxBody<Bytes, io::Error>;

fn stream_body(stream: impl Stream<Item = io::Result<Bytes>> + Send + Sync + 'static) -> Body {
    StreamBody::new(stream.map_ok(hyper::body::Frame::data)).boxed()
}

#[cfg(test)]
#[path = "../tests/support/unit.rs"]
mod test_support;
