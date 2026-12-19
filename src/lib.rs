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

use std::io;
use std::time::Duration;
const CHUNK: usize = 16 * 1024;
const BATCH: usize = 64 * 1024;
const FLUSH: Duration = Duration::from_millis(2);
const RATE: usize = 30_000_000 / 8;
const STREAMS: usize = 8192;

fn invalid() -> io::Error {
    io::ErrorKind::InvalidData.into()
}
fn ensure(ok: bool) -> io::Result<()> {
    if ok { Ok(()) } else { Err(invalid()) }
}

fn io_stream<S: futures_util::Stream<Item = io::Result<bytes::Bytes>>>(s: S) -> S {
    s
}

#[cfg(test)]
mod replay;
