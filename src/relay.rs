//! Embedded relay. Only the final body bytes participate
//! in dedup. One mTLS connection per outer, shared by all caller runtimes.
use crate::{
    Body, Tls, ensure,
    hints::{Hints, LIMIT},
    invalid, ir,
    queue::MAX_IN_FLIGHT,
    stream_body,
    transport::{Backoff, RESPONSE_BATCH},
    wire::*,
};
use bytes::Bytes;
use http::HeaderMap;
use hyper::client::conn::http2::SendRequest;
use rustls::pki_types::ServerName;
use std::sync::atomic::Ordering::Relaxed;
use std::{
    collections::HashMap,
    io,
    path::PathBuf,
    sync::{Arc, Mutex, atomic::AtomicU64},
    time::Duration,
};
use tokio::{
    sync::{Semaphore, mpsc, oneshot, watch},
    time::{Instant, sleep},
};
use tokio_rustls::TlsConnector;
use tokio_util::sync::CancellationToken;

use crate::budget::RelayMemory as Memory;
pub use crate::budget::{Budget, Charge, Full, Pool};
mod source;
pub use source::Source;
mod status;
pub use status::{Attempts, Snapshot};
mod traffic;
pub use crate::dedup::MAX_BODY;
/// Deadline used by [`Relay::send`], from attempt start to response headers.
pub const DEFAULT_DEADLINE: Duration = crate::MAX_UPLOAD_TIME;
use traffic::{Meter, Reporting, StreamMeter};
pub use traffic::{OnFinish, Traffic, Uplink, UplinkCounter};

pub use crate::target::{Destination, Target, target};

mod connection;
#[cfg(fuzzing)]
pub(crate) mod fuzz;
mod transfer;
pub use crate::headers::strip_hop_headers;
pub use crate::reason::{AttemptId, Outcome, Reason};

/// Why an attempt failed, before or after response headers. After HEADERS
/// the response body yields `io::Error` wrapping this value; downcast
/// `e.get_ref()` to read it.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct Error {
    attempt: AttemptId,
    reason: Option<Reason>,
    detail: &'static str,
    stream: u64,
}

impl Error {
    /// The id that every hop's failure line carries for this attempt.
    pub fn attempt(&self) -> AttemptId {
        self.attempt
    }
    /// The deciding site's reason. `None` when the caller stopped the
    /// attempt with [`UplinkCounter::stop`].
    pub fn reason(&self) -> Option<Reason> {
        self.reason
    }
    /// What the caller may do: retry `Full` later or elsewhere,
    /// `Disconnect` elsewhere; never retry `Refused`.
    pub fn outcome(&self) -> Outcome {
        self.reason.map_or(Outcome::Cancelled, Reason::outcome)
    }
    /// The failure site's context literal. Never contains request data.
    pub fn detail(&self) -> &'static str {
        self.detail
    }
    fn into_io(self) -> io::Error {
        let kind = match self.outcome() {
            Outcome::Disconnect => io::ErrorKind::ConnectionAborted,
            _ => io::ErrorKind::InvalidData,
        };
        io::Error::new(kind, self)
    }
}

impl std::fmt::Display for Error {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(
            f,
            "narrows attempt {} {}/{}: {}",
            self.attempt,
            self.outcome().as_str(),
            self.reason.map_or("none", Reason::as_str),
            self.detail
        )
    }
}
impl std::error::Error for Error {}

// A failure inside the relay before it becomes the caller's Error.
// Every `?` names its reason; there is no conversion from io::Error.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
struct Cause {
    reason: Reason,
    detail: &'static str,
}

impl Cause {
    fn new(reason: Reason) -> Self {
        Self {
            reason,
            detail: reason.as_str(),
        }
    }
    // Once END has left, a lost peer or link may have lost a request the
    // upstream already took: never retry it (observability.md D2).
    fn after_release(self) -> Self {
        if self.reason.outcome() == Outcome::Disconnect {
            Self {
                reason: Reason::RelayAfterRelease,
                detail: self.reason.as_str(),
            }
        } else {
            self
        }
    }
}

trait Because<T> {
    fn because(self, reason: Reason) -> Result<T, Cause>;
}
impl<T> Because<T> for io::Result<T> {
    fn because(self, reason: Reason) -> Result<T, Cause> {
        self.map_err(|e| Cause {
            reason,
            detail: crate::context(&e, reason.as_str()),
        })
    }
}
// A pool's own reason, or relay_oversize with the pool as detail.
impl<T> Because<T> for Result<T, Full> {
    fn because(self, reason: Reason) -> Result<T, Cause> {
        self.map_err(|f| Cause {
            reason: reason.or_oversize(&f),
            detail: reason.as_str(),
        })
    }
}

/// A single upstream request after routing and header rewriting.
///
/// Build it with [`Attempt::new`]; later releases may add fields, so a
/// struct literal does not compile outside narrows:
///
/// ```compile_fail,E0639
/// # use std::sync::Arc;
/// # use narrows::relay::{Attempt, target};
/// let attempt = Attempt {
///     target: target("http://127.0.0.1:8080").unwrap().target,
///     path: "/".parse().unwrap(),
///     headers: Default::default(),
///     tenant: 1,
///     session: None,
///     body: Arc::new(bytes::Bytes::new()),
/// };
/// ```
#[non_exhaustive]
pub struct Attempt {
    /// Upstream scheme and authority, interpreted by the inner.
    pub target: Target,
    /// Final absolute path and optional query, including any base path.
    pub path: http::uri::PathAndQuery,
    /// End-to-end request fields. Remove hop-by-hop fields before sending.
    pub headers: HeaderMap,
    /// Opaque isolation and scheduling key supplied by the embedding application.
    pub tenant: i64,
    /// Optional opaque session value. It does not participate in base selection.
    pub session: Option<u64>,
    /// Final request body. The relay retains this handle through possible resends.
    pub body: Arc<dyn Source>,
}

impl Attempt {
    /// Build an attempt from every field. Fields added later get defaults
    /// that keep this constructor's behaviour.
    ///
    /// ```
    /// # use std::sync::Arc;
    /// # use narrows::relay::{Attempt, target};
    /// let attempt = Attempt::new(
    ///     target("http://127.0.0.1:8080").unwrap().target,
    ///     "/".parse().unwrap(),
    ///     Default::default(),
    ///     1,
    ///     None,
    ///     Arc::new(bytes::Bytes::new()),
    /// );
    /// assert_eq!(attempt.tenant, 1);
    /// ```
    pub fn new(
        target: Target,
        path: http::uri::PathAndQuery,
        headers: HeaderMap,
        tenant: i64,
        session: Option<u64>,
        body: Arc<dyn Source>,
    ) -> Self {
        Self {
            target,
            path,
            headers,
            tenant,
            session,
            body,
        }
    }
}

type Reply = Result<http::Response<Body>, Error>;
type Inbox = (mpsc::UnboundedReceiver<Result<Delivery, Cause>>, Charge);
type Head = Result<(http::Response<Inbox>, Instant), Option<Cause>>;
struct Delivery {
    first: Frame,
    following: crate::deltas::Tail,
    arrival: Instant,
    _local: Charge,
    _global: Charge,
}
struct Route {
    stream: StreamMeter,
    tx: mpsc::UnboundedSender<Result<Delivery, Cause>>,
    credit: Pool,
}
struct Connection {
    client: SendRequest<Body>,
    url: String,
    control: mpsc::Sender<(Bytes, StreamMeter)>,
    routes: Mutex<HashMap<u64, Route>>,
    stop: CancellationToken,
    next: AtomicU64,
}
// Live relay counters. A request can cause several protocol exchanges.
#[derive(Default)]
pub(crate) struct Stats {
    // Outer-wide stall notifications observed by this relay.
    pub outer_stalls: AtomicU64,
    // Live hints evicted for space by STORED frames on this relay.
    pub hint_evictions: AtomicU64,
    traffic: Arc<traffic::Counters>,
    snapshots_failed: AtomicU64,
    connect_errors: [AtomicU64; 4],
    disconnects: AtomicU64,
    unknown: Unknown,
    outcomes: Arc<status::Outcomes>,
    // BASE replies that caused replanning.
    pub bases: AtomicU64,
    // MISS replies, including a failed full-body resend.
    pub misses: AtomicU64,
    // READY replies for uploads using a named base, independent of response completion.
    pub hits: AtomicU64,
}
struct Shared {
    hints: Arc<Mutex<Hints>>,
    snapshot: Option<PathBuf>,
    saving: Arc<tokio::sync::Mutex<()>>,
    snapshot_limit: std::sync::atomic::AtomicUsize,
    live: watch::Sender<Option<Arc<Connection>>>,
    slots: Arc<Semaphore>,
    budget: Budget,
    available: std::sync::atomic::AtomicBool,
    connector: arc_swap::ArcSwapOption<TlsConnector>,
    stats: Stats,
}
impl Shared {
    fn new(path: Option<PathBuf>, limit: usize, budget: &Budget) -> Self {
        let hints = path
            .as_deref()
            .and_then(|p| {
                let _work = budget
                    .work
                    .take(budget.limits.work, crate::hints::SNAPSHOT_WORK)
                    .ok()?;
                match Hints::read(p, limit) {
                    Ok(hints) => Some(hints),
                    Err(e) if e.kind() == io::ErrorKind::NotFound => None,
                    Err(_) => {
                        narrows_log!(Warn, "hint snapshot read failed");
                        None
                    }
                }
            })
            .unwrap_or_else(|| Hints::new(limit));
        Self {
            hints: Arc::new(Mutex::new(hints)),
            snapshot: path,
            saving: Default::default(),
            snapshot_limit: budget.limits.work.into(),
            live: watch::channel(None).0,
            slots: Arc::new(Semaphore::new(MAX_IN_FLIGHT)),
            budget: budget.clone(),
            available: Default::default(),
            connector: Default::default(),
            stats: Stats::default(),
        }
    }
    async fn save(&self) {
        let Some(path) = self.snapshot.clone() else {
            return;
        };
        let lock = self.saving.clone().lock_owned().await;
        let hints = self.hints.clone();
        let work = self.budget.work.clone();
        let limit = self.snapshot_limit.load(Relaxed);
        if !matches!(
            tokio::task::spawn_blocking(move || {
                let _lock = lock;
                Hints::snapshot(&hints, &path, crate::now, &work, limit)
            })
            .await,
            Ok(Ok(()))
        ) {
            self.stats.snapshots_failed.fetch_add(1, Relaxed);
            narrows_log!(Error, "hint snapshot write failed");
        }
    }
}
/// A reconnecting client for one outer. Dropping it stops connection maintenance.
pub struct Relay {
    shared: Arc<Shared>,
    limits: Memory,
    _stop: Arc<tokio_util::sync::DropGuard>,
}
impl Relay {
    /// Start on the current Tokio runtime with a dedicated budget. Supply the outer
    /// host and port, certificate name, client identity, optional hint snapshot path
    /// and optional hint limit in bytes. Connection establishment runs in the background.
    pub fn start(
        address: String,
        name: String,
        tls: Tls,
        path: Option<PathBuf>,
        limit: Option<usize>,
    ) -> io::Result<Self> {
        Self::with_connector(
            address,
            name,
            tls.client()?,
            path,
            limit,
            &Budget::for_node(usize::MAX, 1)?,
        )
    }

    /// Multiple outers can share a single loaded client identity.
    pub fn with_connector(
        address: String,
        name: String,
        tls: TlsConnector,
        path: Option<PathBuf>,
        limit: Option<usize>,
        budget: &Budget,
    ) -> io::Result<Self> {
        let name = ServerName::try_from(name).map_err(|_| invalid("invalid outer TLS name"))?;
        let limit = limit.unwrap_or(LIMIT);
        ensure(limit > 0 && limit <= 1 << 30, "invalid hint cache limit")?;
        let shared = Arc::new(Shared::new(path, limit.min(budget.limits.hints), budget));
        let stop = CancellationToken::new();
        shared.connector.store(Some(Arc::new(tls)));
        let relay = Self {
            limits: budget.limits,
            shared: shared.clone(),
            _stop: Arc::new(stop.clone().drop_guard()),
        };
        tokio::spawn(async move {
            let maintain = async {
                let mut backoff = Backoff::new();
                loop {
                    let tls = shared.connector.load_full().unwrap();
                    let _ = shared
                        .connect(&address, name.clone(), &tls, &mut backoff)
                        .await;
                    backoff.wait().await;
                }
            };
            let snapshots = async {
                loop {
                    sleep(Duration::from_secs(60)).await;
                    shared.save().await;
                }
            };
            tokio::select! {_=stop.cancelled()=>{},_=maintain=>{},_=snapshots=>{}}
        });
        Ok(relay)
    }
    /// Standalone relay ceiling for each of incoming bodies and socket windows.
    pub fn inbound_limit(&self) -> usize {
        self.limits.inbound
    }

    /// Reuse the live transport, counters and outstanding charges. The next handshake
    /// uses the new identity. Only standalone relays own their entire node budget.
    pub fn reconfigure(&self, memory: usize, tls: TlsConnector) -> io::Result<Self> {
        let limits = Memory::new(memory, 1)?;
        self.shared
            .hints
            .lock()
            .unwrap()
            .resize(limits.hints.min(LIMIT));
        self.shared.snapshot_limit.store(limits.work, Relaxed);
        self.shared.connector.store(Some(Arc::new(tls)));
        Ok(Self {
            shared: self.shared.clone(),
            limits,
            _stop: self._stop.clone(),
        })
    }
    /// Wait until the relay has a connection to the outer. A WAN lane can still be offline.
    pub async fn ready(&self) -> io::Result<()> {
        self.shared
            .live
            .subscribe()
            .wait_for(|c| c.is_some())
            .await
            .map_err(|_| invalid("relay readiness channel closed"))?;
        Ok(())
    }
    #[cfg(test)]
    pub(crate) fn stats(&self) -> &Stats {
        &self.shared.stats
    }
    /// Persist hints when a snapshot path is configured. Failures are logged.
    pub async fn save(&self) {
        self.shared.save().await
    }
    /// Send a POST with the default upload deadline. Keep `hold` alive with the body source.
    /// Dropping the future or unread response cancels the attempt.
    pub async fn send(&self, attempt: Attempt, hold: Arc<dyn Send + Sync>) -> Reply {
        self.send_until(attempt, hold, Instant::now() + DEFAULT_DEADLINE, None)
            .await
    }
    /// Send a POST after stripping reserved `x-narrows-` fields. The deadline informs
    /// large-upload admission. Use [Uplink::new] to meter and stop this attempt
    /// independently of the caller future or an earlier failed route.
    pub async fn send_until(
        &self,
        mut attempt: Attempt,
        hold: Arc<dyn Send + Sync>,
        deadline: Instant,
        uplink: Option<Uplink>,
    ) -> Reply {
        attempt
            .headers
            .retain(|name, _| !name.as_str().starts_with("x-narrows-"));
        self.send_reported(
            http::Method::POST,
            attempt,
            hold,
            deadline,
            uplink.map(Reporting::Live),
        )
        .await
    }

    /// The standalone relay also carries non-POST methods and empty bodies.
    /// Report per-attempt traffic after the last upload producer has finished.
    pub async fn send_http_until(
        &self,
        method: http::Method,
        attempt: Attempt,
        hold: Arc<dyn Send + Sync>,
        deadline: Instant,
        on_finish: Option<OnFinish>,
    ) -> Reply {
        self.send_reported(
            method,
            attempt,
            hold,
            deadline,
            on_finish.map(Reporting::Finish),
        )
        .await
    }

    async fn send_reported(
        &self,
        method: http::Method,
        attempt: Attempt,
        hold: Arc<dyn Send + Sync>,
        deadline: Instant,
        reporting: Option<Reporting>,
    ) -> Reply {
        let head = method == http::Method::HEAD;
        let shared = self.shared.clone();
        let tenant = attempt.tenant;
        let mut outcome =
            status::Completion::new(shared.stats.outcomes.clone(), AttemptId::next(), tenant);
        let meter = Meter::new(
            &shared.stats,
            usize::try_from(attempt.body.len()).unwrap_or(usize::MAX),
            reporting,
            self.limits,
            outcome.attempt,
            outcome.start,
        );
        if method == http::Method::CONNECT {
            return outcome.fail(Cause::new(Reason::RelayMethod), 0);
        }
        let Some(conn) = shared.live.borrow().clone() else {
            return outcome.fail(Cause::new(Reason::RelayNoOuter), 0);
        };
        // An all-zero HELLO withdraws the route. Do not learn hints against
        // an unbound volume while the worker is recovering.
        if !shared.available.load(Relaxed) {
            return outcome.fail(Cause::new(Reason::RelayUnbound), 0);
        }
        let Ok(slot) = shared.slots.clone().try_acquire_owned() else {
            return outcome.fail(Cause::new(Reason::RelaySlots), 0);
        };
        let cancel = CancellationToken::new();
        let guard = cancel.clone().drop_guard();
        let (tx, rx) = oneshot::channel();
        let stream = meter.clone();
        tokio::spawn(async move {
            let _slot = slot;
            let mut reply = Some(tx);
            let result = tokio::select! {
                biased;
                _ = meter.stopped() => Err(None),
                result = transfer::drive(
                    shared, conn, (method, attempt, hold), meter.clone(), cancel, deadline, &mut reply,
                ) => result.map_err(Some),
            };
            if let Err(Some(cause)) = result
                && cause.reason.outcome() == Outcome::Full
            {
                meter.full();
            }
            drop(meter);
            if let Some(tx) = reply {
                let _ = tx.send(Err(result.err().flatten()));
            }
        });
        match rx.await {
            Ok(Ok((response, ready))) => {
                outcome.ready = ready;
                outcome.head(head, &response);
                let stream = stream.stream();
                Ok(response.map(|rx| {
                    restore(
                        rx,
                        guard,
                        outcome,
                        stream,
                        self.shared.budget.work.clone(),
                        self.limits.work,
                    )
                }))
            }
            Ok(Err(Some(cause))) => {
                outcome.released |= stream.ended();
                outcome.fail(cause, stream.stream())
            }
            Ok(Err(None)) => outcome.cancel(),
            // The task ends only by sending or by a panic in drive.
            Err(_) => outcome.fail(
                Cause {
                    reason: Reason::RelayInternal,
                    detail: "relay attempt task failed",
                },
                stream.stream(),
            ),
        }
    }
}

// The batch can cross deliveries, and an HTTP consumer may hold many
// small slices. Grow only when the next record would exceed capacity.
struct Restored {
    work: Pool,
    limit: usize,
    bytes: Vec<u8>,
    credit: Option<Charge>,
}

impl Restored {
    fn reserve(&mut self, decoder: &ir::Decoder, input: usize) -> Result<(), Cause> {
        let needed = self.bytes.len() + decoder.envelope_len() + input;
        if needed <= self.bytes.capacity() {
            return Ok(());
        }
        // One complete record may cross the flush threshold.
        let max = RESPONSE_BATCH + 2 * MAX_RECORD + 32;
        ensure(needed <= max, "oversized restored record").because(Reason::RelayDecode)?;
        let capacity = needed.max(1024).next_power_of_two().min(max);
        let charge = self
            .credit
            .get_or_insert_with(|| self.work.take(self.limit, 0).unwrap());
        charge
            .grow(self.limit, capacity - self.bytes.capacity())
            .map_err(|_| Cause {
                reason: Reason::RelayRestore,
                detail: "relay restore budget exhausted",
            })?;
        self.bytes.reserve_exact(capacity - self.bytes.len());
        Ok(())
    }

    fn take(&mut self) -> Bytes {
        crate::held_bytes(std::mem::take(&mut self.bytes), self.credit.take())
    }
}

// A CLOSE payload is one reason code, 0 for success (wire.rs). CANCELLED
// answers this relay's CANCEL, or tells it that its upload stream ended
// before the outer had its OPEN; either way the upload stream is gone.
fn closed(data: &[u8]) -> Result<(), Cause> {
    match data {
        [OK] => Ok(()),
        [CANCELLED] => Err(Cause {
            reason: Reason::RelayStreamReset,
            detail: "upload ended as cancelled",
        }),
        &[code] => Err(Cause::new(
            Reason::from_code(code).because(Reason::RelayProtocol)?,
        )),
        _ => Err(Cause {
            reason: Reason::RelayProtocol,
            detail: "invalid CLOSE payload",
        }),
    }
}

fn restore(
    (mut rx, template): Inbox,
    guard: tokio_util::sync::DropGuard,
    mut outcome: status::Completion,
    stream: u64,
    work: Pool,
    limit: usize,
) -> Body {
    stream_body(async_stream::try_stream! {
        let _cancel=guard;
        let _template=template;
        let mut decoder=ir::Decoder::default();
        let mut buf=Restored{work,limit,bytes:vec![],credit:None};
        let mut ready = None;
        loop {
            let item = match ready.take() {
                Some(item) => Some(item),
                None => rx.recv().await,
            };
            let delivery = match item {
                Some(Ok(delivery)) => delivery,
                end => {
                    let cause = end.and_then(Result::err).unwrap_or(Cause {
                        reason: Reason::RelayLinkLost,
                        detail: "missing response CLOSE",
                    });
                    if !buf.bytes.is_empty(){yield buf.take();}
                    Err(outcome.error(cause, stream).into_io())?;
                    break
                }
            };
            let Delivery { first, following, arrival, _local, _global } = delivery;
            if first.0==CLOSE {
                let result=closed(&first.2);
                if !buf.bytes.is_empty(){
                    if result.is_ok() {outcome.data(arrival,buf.bytes.len());}
                    yield buf.take();
                }
                result.map_err(|c| outcome.error(c, stream).into_io())?;
                outcome.finish(arrival);
                break
            }
            buf.reserve(&decoder,first.2.len()).map_err(|c| outcome.error(c, stream).into_io())?;
            decoder.decode(&first.2,&mut buf.bytes).because(Reason::RelayDecode).map_err(|c| outcome.error(c, stream).into_io())?;
            for value in following.iter() {
                if buf.bytes.len()>=RESPONSE_BATCH {
                    outcome.data(arrival,buf.bytes.len());
                    yield buf.take();
                }
                buf.reserve(&decoder,value.len()).map_err(|c| outcome.error(c, stream).into_io())?;
                decoder.delta(value,&mut buf.bytes).because(Reason::RelayDecode).map_err(|c| outcome.error(c, stream).into_io())?;
            }
            // A nonempty inbox can still return Pending (Tokio's cooperative
            // budget or a concurrent sender). Never hold restored bytes across it.
            if buf.bytes.len() < RESPONSE_BATCH && !rx.is_empty()
                && let Some(Some(item)) = futures_util::FutureExt::now_or_never(rx.recv())
            {
                ready = Some(item);
                continue;
            }
            outcome.data(arrival,buf.bytes.len());
            yield buf.take();
        }
    })
}

/// The largest body whose scan and metadata fit on an otherwise idle
/// relay for any content, with a 64 KiB head and 128 header fields.
/// Larger bodies up to [MAX_BODY] can fit with fewer parts.
pub fn largest_body(memory_bytes: usize) -> io::Result<usize> {
    Ok(transfer::largest_body(Memory::new(memory_bytes, 1)?))
}

#[cfg(test)]
mod tests;
