//! Bound connections that have not authenticated yet (T-430 review B1).
//! A relay connection is pending until its TLS handshake succeeds, a WAN
//! connection until its HELLO passes. Pending connections hold a socket and
//! handshake state, never a lane or relay slot, a decoder or connection
//! credit. When the pool is full, a new connection evicts the oldest one,
//! so a legitimate peer always gets one handshake time in the pool however
//! fast others open connections.
use crate::invalid;
use std::{
    collections::BTreeMap,
    io,
    sync::{
        Arc, Mutex,
        atomic::{AtomicU64, Ordering::Relaxed},
    },
    time::Duration,
};
use tokio_util::sync::CancellationToken;

/// Longest time a connection may stay unauthenticated. A handshake takes a
/// few round trips: about 1 s at 150 ms RTT with a lost segment.
pub(crate) const HANDSHAKE: Duration = Duration::from_secs(3);
/// Pool size cap. Evicting a peer needs `capacity / handshake time`
/// connections per second: over 4000 per second at 1 s.
const MAX_PENDING: usize = 4096;

pub(crate) struct Handshakes {
    capacity: usize,
    live: Mutex<(u64, BTreeMap<u64, CancellationToken>)>,
    pub(crate) evicted: AtomicU64,
}

impl Handshakes {
    /// Size the pool to half the open file limit, so the pool fills and
    /// evicts before accept fails for want of descriptors.
    pub(crate) fn new() -> Self {
        let files = rustix::process::getrlimit(rustix::process::Resource::Nofile)
            .current
            .unwrap_or(u64::MAX);
        Self::with_capacity((files / 2).clamp(16, MAX_PENDING as u64) as usize)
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

#[cfg(test)]
mod tests;
