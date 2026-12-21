//! The outer owns the WAN byte budget. Neither fingerprints nor application
//! payloads are interpreted here. Every relay and WAN connection has its own
//! stream-id namespace and compression context.
use crate::transport::{Hold, Queued};
use crate::{
    Volume,
    budget::{OuterMemory as Memory, Pool, WaitingPool},
    ensure, invalid,
    queue::{DownlinkWindow, MAX_IN_FLIGHT, QUANTUM, Queue},
    rate::{Estimate, MIN_RATE},
    reason::{Counts, Failure, Outcome, Reason, log_failure},
    wire::*,
};
use bytes::{Buf, Bytes};
use std::{
    collections::HashMap,
    io,
    sync::{Arc, Mutex},
    time::Duration,
};
use tokio::{
    sync::{Notify, mpsc},
    time::{Instant, sleep_until},
};
use tokio_util::sync::CancellationToken;

mod admission;
#[cfg(fuzzing)]
pub(crate) mod fuzz;
mod handshakes;
mod limits;
pub(crate) mod server;
mod status;

pub use limits::OuterLimits;

pub struct RelayConnection {
    pub stop: CancellationToken,
    data_tx: mpsc::Sender<Queued>,
    control_tx: mpsc::Sender<Queued>,
    credit: Pool,
    memory: Memory,
}
impl RelayConnection {
    pub fn new(
        data_tx: mpsc::Sender<Queued>,
        control_tx: mpsc::Sender<Queued>,
        outer: &Outer,
    ) -> Self {
        Self {
            data_tx,
            control_tx,
            credit: outer.credit.clone(),
            memory: outer.memory,
            stop: CancellationToken::new(),
        }
    }
    fn deliver(&self, frame: Frame) {
        self.deliver_timed(frame, None);
    }
    fn deliver_timed(&self, mut frame: Frame, hold: Option<Hold>) {
        let (tx, limit) = if matches!(frame.0, REFUSED | HELLO | ADMIT) {
            (&self.control_tx, self.memory.queue)
        } else {
            (&self.data_tx, self.memory.queue - self.memory.control)
        };
        if let Ok(permit) = self.credit.take(limit, frame.2.len() + 128) {
            frame.2 = crate::held_bytes(frame.2, permit);
            if tx.try_send(Queued { frame, hold }).is_ok() {
                return;
            }
        }
        // A slow relay must never stall either WAN reader.
        self.stop.cancel();
    }
    fn hello(&self, volume: Volume) {
        self.deliver(Frame(HELLO, 0, [OUTER, &volume].concat().into()));
    }
}
struct Route {
    tenant: i64,
    attempt: u64,
    lane: usize,
    connection: Arc<RelayConnection>,
    local: u64,
    query_size: usize,
    first_event: Option<usize>,
    opened: Option<Instant>,
    tail: usize,
    cancelled: bool,
}
// Keep room for priority traffic inside h2 when a loss blocks the socket.
// Excess large uploads require an empty send buffer. The guaranteed share can
// use priority credit, one frame at a time.
pub const SEND_WINDOW: usize = MAX_FRAME + 2 * QUANTUM;

pub struct Active {
    lane: usize,
    pub stop: CancellationToken,
}

struct Lane {
    stop: CancellationToken,
    tx: h2::SendStream<Bytes>,
    estimate: Estimate,
    backlog: usize,
    load: Option<Instant>,
    full: bool,
}
impl Lane {
    fn fresh(&self, now: Instant) -> bool {
        self.load
            .is_some_and(|at| now.duration_since(at) < crate::transport::DEAD)
    }
}
#[derive(Default)]
struct State {
    settings: OuterLimits,
    config: Option<server::OuterConfig>,
    uplink: u64,
    downlink: u64,
    disconnects: u64,
    stalls: u64,
    lanes: [Option<Lane>; 2],
    queue: Queue,
    routes: HashMap<u64, Route>,
    connections: HashMap<u64, Arc<RelayConnection>>,
    ids: HashMap<(u64, u64), u64>,
    next: u64,
    volume: Option<Volume>,
    advertised: Option<Volume>,
    download: DownlinkWindow,
    failures: Counts,
    last_progress: Option<Instant>,
    idle_since: Option<Instant>,
    pacing: Option<Pacing>,
}

struct Pacing {
    due: Instant,
    rate: usize,
}

struct Stall {
    paced: usize,
    pending: [usize; 2],
}

// " reason=count" for each nonzero refusal count.
impl State {
    // The pull scheduler may leave a ready END in h2 throughout pacing.
    // Measure between successful writes, including zero for a single batch.
    fn written(&mut self, timing: &[crate::queue::Timings; 2]) {
        use crate::queue::Mark;
        let now = Instant::now();
        for (class, mark) in self.queue.written() {
            match mark {
                Mark::Open(id, admitted) => {
                    timing[class].queue.interval(admitted, now);
                    if let Some(route) = self.routes.get_mut(&id) {
                        route.opened = Some(now);
                    }
                }
                Mark::End(id) => {
                    if let Some(start) = self.routes.get(&id).and_then(|r| r.opened) {
                        timing[class].drain.interval(start, now);
                    }
                }
            }
        }
    }

    fn usable(&self, lane: usize, now: Instant) -> bool {
        self.lanes[lane].as_ref().is_some_and(|l| l.fresh(now))
    }
    fn available(&self) -> Option<Volume> {
        let now = Instant::now();
        self.volume
            .filter(|_| self.usable(0, now) || self.usable(1, now))
    }
    fn advertise(&mut self) {
        let available = self.available();
        if available != self.advertised {
            self.advertised = available;
            for s in self.connections.values() {
                s.hello(available.unwrap_or_default());
            }
        }
    }
    // Only true link idleness expires both estimates. A backlogged
    // scheduler can be TCP application-limited precisely because it is
    // pacing correctly. Writes between ticks also reset the idle timer.
    fn expire_idle(&mut self) {
        if self.queue.pending() != [0, 0] {
            self.idle_since = None;
        } else if self.idle_since.get_or_insert_with(Instant::now).elapsed()
            >= Duration::from_secs(1)
        {
            for lane in self.lanes.iter_mut().flatten() {
                lane.estimate = Estimate::default();
            }
        }
    }

    // Count only pending uploads. A long-lived response with no upload
    // left is not a stalled scheduler. Both lane ticks share one latch.
    fn stall(&mut self, cap: usize) -> Option<Stall> {
        let pending = self.queue.pending();
        if pending == [0, 0] || self.last_progress?.elapsed() <= Duration::from_secs(10) {
            return None;
        }
        self.last_progress = None;
        self.stalls += 1;
        for connection in self.connections.values() {
            // Best-effort telemetry must not disconnect a slow relay.
            let _ = connection
                .control_tx
                .try_send(Frame::control(STALL, 0, &[]).into());
        }
        Some(Stall {
            paced: self.paced(cap),
            pending,
        })
    }

    // One pacing clock for both lanes. On recovery charge the unsent
    // fraction of the previous interval at the new rate. Never erase
    // outstanding bytes or accumulate more than FLUSH of idle credit.
    fn accelerate(&mut self, cap: usize) -> bool {
        let rate = self.paced(cap);
        let now = Instant::now();
        if let Some(p) = &mut self.pacing
            && p.due > now
            && p.rate < rate
        {
            let left = (p.due - now).as_secs_f64() * p.rate as f64;
            p.due = now + Duration::from_secs_f64(left / rate as f64);
            p.rate = rate;
            return true;
        }
        false
    }

    fn sent(&mut self, bytes: usize, cap: usize) {
        let now = Instant::now();
        self.last_progress = Some(now);
        self.idle_since = Some(now);
        let rate = self.paced(cap);
        let start = self
            .pacing
            .as_ref()
            .map_or(now, |p| p.due.max(now - crate::FLUSH));
        self.pacing = Some(Pacing {
            due: start + Duration::from_secs_f64(bytes as f64 / rate as f64),
            rate,
        });
    }

    fn rate(&self, cap: usize) -> usize {
        let measured: usize = self.lanes.iter().flatten().map(|l| l.estimate.rate()).sum();
        if measured == 0 {
            cap
        } else {
            measured.max(MIN_RATE).min(cap)
        }
    }
    fn paced(&self, cap: usize) -> usize {
        (self.rate(cap) * 9 / 10).max(1)
    }
    fn full(
        &mut self,
        tenant: i64,
        size: usize,
        settings: OuterLimits,
        now: Instant,
        deadline: Instant,
    ) -> Option<Reason> {
        let rate = self.rate(settings.rate_bytes_per_second);
        let paced = rate * 9 / 10;
        self.queue
            .full(
                tenant,
                size,
                (paced as u128 * u128::from(settings.max_wait_ms) / 1000) as usize,
                now,
                deadline,
                paced * settings.large_share_percent / 100,
            )
            .or_else(|| {
                // One worker broadcasts the same global sample on both lanes.
                if self.download.recent(now) >= paced
                    || self
                        .lanes
                        .iter()
                        .flatten()
                        .any(|l| l.backlog > rate / 10 && l.fresh(now))
                {
                    Some(Reason::OuterDownlink)
                } else if self.lanes.iter().flatten().any(|l| l.full && l.fresh(now)) {
                    Some(Reason::OuterInnerLoad)
                } else {
                    (self.routes.len() >= MAX_IN_FLIGHT).then_some(Reason::OuterRoutes)
                }
            })
    }
    fn tail(&self, settings: OuterLimits) -> usize {
        settings.cancel_bytes.max(
            (self.paced(settings.rate_bytes_per_second) as u128 * u128::from(settings.cancel_ms)
                / 1000) as usize,
        )
    }
    // Count and log an upload this outer ends without success, its own
    // reason or the inner's, and tell the relay: REFUSED for full, CLOSE
    // with the reason otherwise (observability.md D4).
    fn fail(&mut self, connection: &RelayConnection, local: u64, at: At, reason: Reason) {
        self.record(at, reason);
        let tag = if reason.outcome() == Outcome::Full {
            REFUSED
        } else {
            CLOSE
        };
        connection.deliver(Frame(tag, local, vec![reason.code()].into()));
    }
    fn record(&mut self, at: At, reason: Reason) {
        self.failures.add(reason);
        log_failure(&Failure {
            attempt: crate::reason::AttemptId(at.attempt),
            stream: at.stream,
            lane: at.lane,
            tenant: at.tenant,
            reason,
            detail: reason.as_str(),
        });
    }
    fn fail_route(&mut self, route: &Route, id: u64, reason: Reason) {
        self.fail(&route.connection, route.local, route.at(id), reason);
    }
    fn remove(&mut self, id: u64, disconnected: bool) -> Option<Route> {
        let r = self.routes.remove(&id)?;
        self.ids.remove(&(r.connection_id(), r.local));
        self.queue.remove(r.tenant, id, r.lane, disconnected);
        Some(r)
    }
}
impl Route {
    fn connection_id(&self) -> u64 {
        Arc::as_ptr(&self.connection) as u64
    }
    fn at(&self, id: u64) -> At {
        At {
            attempt: self.attempt,
            stream: id,
            lane: Some(self.lane),
            tenant: self.tenant,
        }
    }
}

// Where a failure line puts an upload: the WAN stream id once assigned.
#[derive(Clone, Copy)]
struct At {
    attempt: u64,
    stream: u64,
    lane: Option<usize>,
    tenant: i64,
}

pub struct Outer {
    timing: [crate::queue::Timings; 2],
    unknown: Unknown,
    handshake_errors: std::sync::atomic::AtomicU64,
    handshakes: Arc<handshakes::Handshakes>,
    lanes: Arc<tokio::sync::Semaphore>,
    state: Mutex<State>,
    pub changed: Notify,
    memory: Memory,
    credit: Pool,
    wan: Pool,
    connections: Pool,
    opens: Pool,
    parsers: WaitingPool,
    packed: WaitingPool,
}
impl Outer {
    /// Size the handshake pool at this process's open file limit.
    #[cfg(any(test, fuzzing))]
    pub fn new(settings: OuterLimits) -> Self {
        Self::sized(settings, handshakes::places(settings.memory_bytes))
    }

    /// `places` is what validating `settings` returned.
    pub fn sized(settings: OuterLimits, places: usize) -> Self {
        // Validated: memory_bytes holds the reserve of `places` and the
        // smallest transfer budget.
        let handshakes = handshakes::Handshakes::with_capacity(places);
        let memory = Memory::new(settings.memory_bytes - handshakes::reserve(handshakes.capacity));
        Self {
            memory,
            unknown: Default::default(),
            handshake_errors: Default::default(),
            handshakes: Arc::new(handshakes),
            lanes: Arc::new(tokio::sync::Semaphore::new(server::LANE_SLOTS)),
            timing: Default::default(),
            state: Mutex::new(State {
                settings,
                ..Default::default()
            }),
            changed: Notify::new(),
            credit: Pool::default(),
            wan: Pool::default(),
            connections: Pool::default(),
            opens: Pool::default(),
            parsers: WaitingPool::new(memory.parsers),
            packed: WaitingPool::new(memory.packed),
        }
    }
    pub fn register(&self, s: &Arc<RelayConnection>) -> io::Result<()> {
        let mut state = self.state.lock().unwrap();
        ensure(!s.stop.is_cancelled(), "closed relay connection")?;
        // Register between timer ticks using the same availability observation
        // as existing relays, even when a LOAD expires during registration.
        state.advertise();
        ensure(
            state
                .connections
                .insert(Arc::as_ptr(s) as u64, s.clone())
                .is_none(),
            "duplicate relay connection",
        )?;
        s.hello(state.advertised.unwrap_or_default());
        narrows_log!(Error, "relay connected");
        Ok(())
    }
    pub fn disconnect(&self, s: &Arc<RelayConnection>) {
        let mut state = self.state.lock().unwrap();
        state.connections.remove(&(Arc::as_ptr(s) as u64));
        let ids = state
            .routes
            .iter()
            .filter_map(|(&id, r)| Arc::ptr_eq(s, &r.connection).then_some(id))
            .collect::<Vec<_>>();
        for id in ids {
            state.remove(id, true);
        }
        self.changed.notify_one();
    }
    pub fn online(
        &self,
        lane: usize,
        mut tx: h2::SendStream<Bytes>,
        volume: Volume,
    ) -> io::Result<Active> {
        let mut state = self.state.lock().unwrap();
        if state.volume != Some(volume) && state.lanes.iter().any(Option::is_some) {
            return Err(io::Error::other(
                "refused second inner: different store UUID",
            ));
        }
        // Only acknowledge the inner after admission. Replace under the same
        // lock as routing, fencing the old reader and its disconnect guard.
        tx.send_data(Frame::control(HELLO, 0, OUTER).bytes(), false)
            .map_err(|_| invalid("WAN HELLO send failed"))?;
        if state.lanes[lane].is_some() {
            Self::detach(&mut state, lane);
            self.changed.notify_one();
        }
        let stop = CancellationToken::new();
        narrows_log!(Error[lane; 2], "WAN lane={lane} online");
        state.lanes[lane] = Some(Lane {
            stop: stop.clone(),
            tx,
            estimate: Estimate::default(),
            backlog: 0,
            load: None,
            full: false,
        });
        state.volume = Some(volume);
        state.advertise();
        Ok(Active { lane, stop })
    }
    pub fn offline(&self, active: &Active) {
        let mut state = self.state.lock().unwrap();
        if !active.stop.is_cancelled() {
            Self::detach(&mut state, active.lane);
            state.advertise();
            self.changed.notify_one();
        }
    }
    fn detach(state: &mut State, lane: usize) {
        state.lanes[lane].take().unwrap().stop.cancel();
        state.queue.offline(lane);
        state.disconnects += 1;
        let ids = state
            .routes
            .iter()
            .filter_map(|(&id, r)| (r.lane == lane).then_some(id))
            .collect::<Vec<_>>();
        narrows_log!(Error[lane; 2], "WAN lane={lane} offline streams={}", ids.len());
        for id in ids {
            let r = state.remove(id, false).unwrap();
            state.fail_route(&r, id, Reason::OuterLaneLost);
        }
    }
    pub fn sample(&self, active: &Active, sample: crate::rate::Sample) {
        let mut state = self.state.lock().unwrap();
        let cap = state.settings.rate_bytes_per_second;
        if !active.stop.is_cancelled()
            && let Some(l) = state.lanes[active.lane].as_mut()
        {
            l.estimate.observe(Instant::now(), sample, cap);
            if state.accelerate(cap) {
                self.changed.notify_one();
            }
        }
    }
    // Both lane samplers tick every 100 ms. Emit at most one aggregate per
    // second across them, including mid-upload refusals from the worker.
    pub fn report(&self) {
        let mut state = self.state.lock().unwrap();
        // A peer can stop sending after OPEN, including with zero WAN
        // capacity. The lane timer runs independently of scheduler polls.
        for id in state.queue.expired(Instant::now()) {
            if let Some(route) = state.remove(id, true) {
                state.fail_route(&route, id, Reason::OuterDeadlineExpired);
                self.changed.notify_one();
            }
        }
        state.expire_idle();
        state.advertise();
        let cap = state.settings.rate_bytes_per_second;
        let stall = state.stall(cap);
        drop(state);
        if let Some(Stall {
            paced,
            pending: [small, large],
        }) = stall
        {
            narrows_log!(
                Warn,
                "STALL paced_bytes_per_second={paced} small_bytes={small} large_bytes={large}"
            );
        }
    }
    pub fn downloaded(&self, n: usize) {
        let mut state = self.state.lock().unwrap();
        state.downlink += n as u64;
        state.download.add(Instant::now(), n)
    }
    #[cfg(any(test, fuzzing))]
    pub fn receive(&self, active: &Active, frame: Frame) -> io::Result<()> {
        self.received(active, frame, Instant::now())
    }
    fn received(&self, active: &Active, mut frame: Frame, arrival: Instant) -> io::Result<()> {
        let mut state = self.state.lock().unwrap();
        ensure(!active.stop.is_cancelled(), "frame on stopped WAN lane")?;
        let lane = active.lane;
        if frame.0 == GRANT {
            ensure(frame.2.len() == 4, "invalid GRANT length")?;
            if let Some(r) = state.routes.get(&frame.1) {
                ensure(r.lane == lane, "GRANT on another lane")?;
                let (tenant, id) = (r.tenant, frame.1);
                state.queue.grant(tenant, id, frame.2.get_u32_le() as usize);
                self.changed.notify_one();
            }
            return Ok(());
        }
        if frame.0 == LOAD {
            ensure(
                frame.1 == 0 && frame.2.len() == 12,
                "invalid LOAD stream id or length",
            )?;
            let l = state.lanes[lane]
                .as_mut()
                .ok_or_else(|| invalid("LOAD on offline lane"))?;
            l.backlog = frame.2.get_u32_le() as usize;
            let bytes = frame.2.get_u32_le();
            let readers = frame.2.get_u32_le();
            if readers == u32::MAX {
                l.backlog = 0;
            }
            l.full = readers != u32::MAX && (bytes >= 192 << 20 || readers >= 32);
            l.load = (readers != u32::MAX).then(Instant::now);
            state.advertise();
            return Ok(());
        }
        let id = frame.1;
        let Some(r) = state.routes.get_mut(&id) else {
            return Ok(());
        };
        ensure(
            r.lane == lane
                && matches!(
                    frame.0,
                    BASE | MISS | READY | STORED | HEADERS | EVENT | CLOSE
                ),
            "unexpected downlink lane or frame tag",
        )?;
        frame.1 = r.local;
        let terminal = matches!(frame.0, BASE | MISS | CLOSE);
        // The inner names its failures. Count them here too and forward
        // the reason unchanged.
        let inner = match (frame.0, frame.2.as_ref()) {
            (CLOSE, &[code]) if code != OK && code != CANCELLED => Some(Reason::from_code(code)?),
            (CLOSE, [_]) => None,
            (CLOSE, _) => return Err(invalid("invalid CLOSE payload")),
            _ => None,
        };
        if let Some(reason) = inner {
            ensure(
                reason.hop() == crate::reason::Hop::Inner,
                "CLOSE with a reason the inner does not decide",
            )?;
            let r = state.remove(id, false).unwrap();
            state.fail_route(&r, id, reason);
            self.changed.notify_one();
            return Ok(());
        }
        let hold = if frame.0 == EVENT {
            r.first_event
                .take()
                .map(|class| Hold::new(arrival, &self.timing[class].hold))
        } else {
            None
        };
        r.connection.deliver_timed(frame, hold);
        if terminal {
            state.remove(id, false);
            self.changed.notify_one();
        }
        Ok(())
    }
    pub async fn schedule(&self) {
        loop {
            let changed = self.changed.notified();
            // Only pacing may hold a ready upload. Queue::batch polls more
            // frames on this turn without waiting for a pending relay body.
            let now = Instant::now();
            let at = {
                let state = self.state.lock().unwrap();
                (!state.queue.is_empty()).then(|| state.pacing.as_ref().map_or(now, |p| p.due))
            };
            let Some(at) = at else {
                changed.await;
                continue;
            };
            if at > now {
                tokio::select! {_=changed=>continue,_=sleep_until(at)=>{}}
            }
            let write = std::future::poll_fn(|cx| {
                let mut state = self.state.lock().unwrap();
                let capacity = std::array::from_fn::<_, 2, _>(|i| {
                    let Some(lane) = state.lanes[i].as_mut() else {
                        return 0;
                    };
                    lane.tx.reserve_capacity(SEND_WINDOW);
                    // Register for the next increase, including when some
                    // space remains but not enough to accept a large frame.
                    while let std::task::Poll::Ready(Some(Ok(_))) = lane.tx.poll_capacity(cx) {}
                    lane.tx.capacity()
                });
                let mut buf = Vec::new();
                let ready = capacity.map(|n| n >= QUANTUM);
                let large_ready = capacity.map(|n| n >= SEND_WINDOW);
                let settings = state.settings;
                let Some(lane) = state.queue.batch(
                    cx,
                    ready,
                    &mut buf,
                    large_ready,
                    settings.large_share_percent,
                ) else {
                    return std::task::Poll::Pending;
                };
                let n = buf.len();
                if state.lanes[lane]
                    .as_mut()
                    .unwrap()
                    .tx
                    .send_data(buf.into(), false)
                    .is_ok()
                {
                    state.written(&self.timing);
                    state.uplink += n as u64;
                    state.sent(n, settings.rate_bytes_per_second);
                }
                std::task::Poll::Ready(())
            });
            tokio::select! {
                biased;
                ()=write=>{}
                _=self.changed.notified()=>{}
            }
        }
    }
}

#[cfg(test)]
mod tests;
