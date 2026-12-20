//! Bound connections that have not authenticated yet (T-430 review B1).
//! A relay connection is pending until its TLS handshake succeeds, a WAN
//! connection until its HELLO passes. Pending connections hold a socket and
//! handshake state, never a lane or relay slot, a decoder or connection
//! credit. A pending connection may read at most `READ_LIMIT` bytes (T-470),
//! so each place costs at most `PLACE_BYTES`, reserved in `memory_bytes`
//! for every place the pool has.
//! When the pool is full, a new connection evicts the oldest one, so a
//! legitimate peer always gets one handshake time in the pool however fast
//! others open connections.
use crate::invalid;
use std::{
    collections::BTreeMap,
    io,
    pin::Pin,
    sync::{
        Arc, Mutex,
        atomic::{AtomicBool, AtomicU64, Ordering::Relaxed},
    },
    task::{Context, Poll, ready},
    time::Duration,
};
use tokio::io::{AsyncRead, AsyncWrite, ReadBuf};
use tokio_util::sync::CancellationToken;

/// Longest time a connection may stay unauthenticated. A handshake takes a
/// few round trips: about 1 s at 150 ms RTT with a lost segment.
pub(crate) const HANDSHAKE: Duration = Duration::from_secs(3);
/// Pool size cap. Evicting a peer needs `capacity / handshake time`
/// connections per second: over 4000 per second at 1 s.
pub(crate) const MAX_PENDING: usize = 4096;
/// Pool size floor, whatever the files and memory.
const MIN_PENDING: usize = 16;
/// Bytes a connection may read before it authenticates. A relay's mTLS
/// handshake reads its ClientHello and certificate flight, a WAN peer its
/// TLS handshake if any, h2 setup, response headers and HELLO: 2.4 KiB with
/// the tests' P-256 certificates. h2 and rustls hold about twice what they
/// read, so the limit sets the cost of a place.
pub(crate) const READ_LIMIT: u64 = 8 << 10;
/// Memory one pending connection can hold with `READ_LIMIT`, from the
/// allocator's view: h2's or rustls's buffers and the task. A full pool of
/// WAN peers stuck in a header block, then evicted by relays stuck in a
/// ClientHello, grew RSS by 50 to 55 KiB per place (tests/handshake_pool.rs).
pub(crate) const PLACE_BYTES: usize = 64 << 10;
/// The pool takes at most this fraction of `memory_bytes`: a quarter.
const MEMORY_SHARE: usize = 4;

pub(crate) struct Handshakes {
    pub(crate) capacity: usize,
    live: Mutex<(u64, BTreeMap<u64, CancellationToken>)>,
    pub(crate) evicted: AtomicU64,
}

impl Handshakes {
    /// Size the pool from the process's limits ([`places`]).
    pub(crate) fn new(memory_bytes: usize) -> Self {
        Self::with_capacity(places(memory_bytes))
    }

    pub(crate) fn with_capacity(capacity: usize) -> Self {
        Self {
            capacity,
            live: Default::default(),
            evicted: Default::default(),
        }
    }

    pub(crate) fn pending(&self) -> usize {
        self.live.lock().unwrap().1.len()
    }

    /// Enter the pool, evicting the oldest pending connection if it is full.
    pub(crate) fn enter(self: &Arc<Self>) -> Pending {
        let mut live = self.live.lock().unwrap();
        if live.1.len() >= self.capacity
            && let Some((_, oldest)) = live.1.pop_first()
        {
            oldest.cancel();
            self.evicted.fetch_add(1, Relaxed);
        }
        let id = live.0;
        live.0 += 1;
        let evict = CancellationToken::new();
        live.1.insert(id, evict.clone());
        Pending {
            pool: self.clone(),
            id,
            evict,
        }
    }
}

/// The pool's places for `memory_bytes`: half the soft open file limit, so
/// the pool fills and evicts before accept fails for want of descriptors,
/// and at most a quarter of `memory_bytes` at `PLACE_BYTES` a place.
pub(crate) fn places(memory_bytes: usize) -> usize {
    let files = rustix::process::getrlimit(rustix::process::Resource::Nofile)
        .current
        .unwrap_or(u64::MAX);
    capacity(files, memory_bytes)
}

/// The part of `memory_bytes` a full pool of `places` holds.
pub(crate) fn reserve(places: usize) -> usize {
    places * PLACE_BYTES
}

fn capacity(files: u64, memory_bytes: usize) -> usize {
    let memory = (memory_bytes / MEMORY_SHARE / PLACE_BYTES) as u64;
    (files / 2)
        .min(memory)
        .clamp(MIN_PENDING as u64, MAX_PENDING as u64) as usize
}

/// One unauthenticated connection's place in the pool, left on drop.
pub(crate) struct Pending {
    pool: Arc<Handshakes>,
    id: u64,
    evict: CancellationToken,
}

impl Pending {
    /// Run the unauthenticated steps within `HANDSHAKE`, unless evicted first.
    pub(crate) async fn run<T>(self, steps: impl Future<Output = io::Result<T>>) -> io::Result<T> {
        tokio::select! {
            biased;
            _ = self.evict.cancelled() => Err(invalid("handshake evicted by newer connections")),
            r = tokio::time::timeout(HANDSHAKE, steps) => r?,
        }
    }
}

impl Drop for Pending {
    fn drop(&mut self) {
        self.pool.live.lock().unwrap().1.remove(&self.id);
    }
}

/// A socket that fails a read beyond `READ_LIMIT` until lifted.
pub(crate) struct Capped<T> {
    io: T,
    read: u64,
    lifted: Arc<AtomicBool>,
}

/// Lifts the read limit of a [`Capped`] socket once its peer authenticated.
pub(crate) struct Lift(Arc<AtomicBool>);

impl Lift {
    pub(crate) fn lift(&self) {
        self.0.store(true, Relaxed);
    }
}

pub(crate) fn capped<T>(io: T) -> (Capped<T>, Lift) {
    let lifted = Arc::new(AtomicBool::new(false));
    let lift = Lift(lifted.clone());
    let io = Capped {
        io,
        read: 0,
        lifted,
    };
    (io, lift)
}

impl<T: AsyncRead + Unpin> AsyncRead for Capped<T> {
    fn poll_read(
        self: Pin<&mut Self>,
        cx: &mut Context<'_>,
        buf: &mut ReadBuf<'_>,
    ) -> Poll<io::Result<()>> {
        let this = self.get_mut();
        if this.lifted.load(Relaxed) {
            return Pin::new(&mut this.io).poll_read(cx, buf);
        }
        let left = READ_LIMIT - this.read;
        if left == 0 {
            return Poll::Ready(Err(invalid("handshake read limit exceeded")));
        }
        let n = buf.remaining().min(left as usize);
        let mut part = ReadBuf::new(buf.initialize_unfilled_to(n));
        ready!(Pin::new(&mut this.io).poll_read(cx, &mut part))?;
        let n = part.filled().len();
        buf.advance(n);
        this.read += n as u64;
        Poll::Ready(Ok(()))
    }
}

impl<T: AsyncWrite + Unpin> AsyncWrite for Capped<T> {
    fn poll_write(
        self: Pin<&mut Self>,
        cx: &mut Context<'_>,
        buf: &[u8],
    ) -> Poll<io::Result<usize>> {
        Pin::new(&mut self.get_mut().io).poll_write(cx, buf)
    }
    fn poll_write_vectored(
        self: Pin<&mut Self>,
        cx: &mut Context<'_>,
        bufs: &[io::IoSlice<'_>],
    ) -> Poll<io::Result<usize>> {
        Pin::new(&mut self.get_mut().io).poll_write_vectored(cx, bufs)
    }
    fn is_write_vectored(&self) -> bool {
        self.io.is_write_vectored()
    }
    fn poll_flush(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<io::Result<()>> {
        Pin::new(&mut self.get_mut().io).poll_flush(cx)
    }
    fn poll_shutdown(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<io::Result<()>> {
        Pin::new(&mut self.get_mut().io).poll_shutdown(cx)
    }
}

#[cfg(test)]
mod tests;
