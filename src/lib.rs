//! Origin-link v7 transports one upstream attempt. Routing,
//! metering, identity rewriting and retries belong to the embedding application.
mod carrier;
pub mod cli;
mod dedup;
mod deltas;
mod hints;
mod index;
mod inner;
pub mod ir;
mod outer;
mod queue;
mod rate;
pub mod relay;
mod store;
mod target;
mod upload;
mod wire;
pub use carrier::{Compression, Tls, inner_worker, run_inner, serve_inner, serve_outer};
pub use dedup::{Part, fingerprint};
pub use outer::Settings;
pub use wire::dump;

use bytes::Bytes;
use futures_util::{Stream, TryStreamExt};
use http_body_util::{BodyExt, StreamBody};
use std::io;
use std::time::Duration;
const FLUSH: Duration = Duration::from_millis(2);
const RATE: usize = 30_000_000 / 8;

fn invalid() -> io::Error {
    io::ErrorKind::InvalidData.into()
}
fn ensure(ok: bool) -> io::Result<()> {
    if ok { Ok(()) } else { Err(invalid()) }
}

/// Streaming relay response. Dropping the body cancels an unfinished attempt.
pub type Body = http_body_util::combinators::BoxBody<Bytes, io::Error>;

fn stream_body(stream: impl Stream<Item = io::Result<Bytes>> + Send + Sync + 'static) -> Body {
    StreamBody::new(stream.map_ok(hyper::body::Frame::data)).boxed()
}

#[cfg(test)]
#[path = "../tests/support/server.rs"]
mod test_server;

#[cfg(test)]
mod replay;
