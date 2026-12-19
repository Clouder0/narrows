//! The tunnel owns the WAN byte budget. Neither fingerprints nor application
//! payloads are interpreted here. Every relay and WAN connection has its own
//! stream-id namespace and compression context.
use crate::{
    RATE, Volume,
    carrier::Compression,
    ensure, invalid,
    queue::{DownlinkWindow, Job, MAX_IN_FLIGHT, QUANTUM, Queue, Refusal, SMALL_UPLOAD},
    rate::{Estimate, MIN_RATE},
    wire::*,
};
use bytes::{Buf, Bytes};
use futures_util::{StreamExt, stream::BoxStream};
use std::{
    collections::HashMap,
    io,
    sync::{Arc, Mutex},
    time::Duration,
};
use tokio::{
    sync::{Notify, Semaphore, mpsc},
    time::{Instant, sleep_until},
};
use tokio_util::sync::CancellationToken;

#[derive(Clone, Copy)]
pub struct Settings {
    pub rate: usize,
    pub max_wait: Duration,
    pub big_percent: usize,
    pub cancel_bytes: usize,
    pub cancel_time: Duration,
    pub compression: Compression,
}
impl Default for Settings {
    fn default() -> Self {
        Self {
            rate: RATE,
            max_wait: Duration::from_millis(100),
            big_percent: 30,
            cancel_bytes: 1 << 20,
            cancel_time: Duration::from_secs(1),
            // Outbound relay bytes are metered separately. See T-264.
            compression: Compression {
                level: 5,
                ..Default::default()
            },
        }
    }
}

pub struct Session {
    pub stop: CancellationToken,
    pub timing: Arc<crate::queue::Timings>,
    data_tx: mpsc::Sender<Frame>,
    control_tx: mpsc::Sender<Frame>,
    credit: Arc<Semaphore>,
}
impl Session {
    pub fn new(
        data_tx: mpsc::Sender<Frame>,
        control_tx: mpsc::Sender<Frame>,
        credit: Arc<Semaphore>,
    ) -> Self {
        Self {
            data_tx,
            control_tx,
            credit,
            timing: Default::default(),
            stop: CancellationToken::new(),
        }
    }
    fn deliver(&self, mut frame: Frame) {
        let tx = if matches!(frame.0, REFUSED | HELLO | ADMIT) {
            &self.control_tx
        } else {
            &self.data_tx
        };
        if let Ok(permit) = self
            .credit
            .clone()
            .try_acquire_many_owned((frame.2.len() + 128) as u32)
        {
            frame.2 = crate::held_bytes(frame.2, permit);
            if tx.try_send(frame).is_ok() {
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
    lane: usize,
    session: Arc<Session>,
    local: u64,
    query_size: usize,
    cancelled: bool,
}
// Keep room for priority traffic inside h2 when a loss blocks the socket.
// Excess bulk requires an empty send buffer. The guaranteed share can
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
    full: bool,
}
#[derive(Default)]
struct State {
    lanes: [Option<Lane>; 2],
    queue: Queue,
    routes: HashMap<u64, Route>,
    sessions: HashMap<u64, Arc<Session>>,
    ids: HashMap<(u64, u64), u64>,
    next: u64,
    volume: Option<Volume>,
    download: DownlinkWindow,
    refusals: [u64; 5],
    total_refusals: [u64; 5],
    last_progress: Option<Instant>,
    idle_since: Option<Instant>,
    pacing: Option<Pacing>,
    last_report: Option<Instant>,
}

struct Pacing {
    due: Instant,
    rate: usize,
}

struct Stall {
    paced: usize,
    pending: [usize; 2],
    full: [u64; 5],
}

impl State {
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
        for session in self.sessions.values() {
            // Best-effort telemetry must not disconnect a slow relay.
            let _ = session.control_tx.try_send(Frame::control(STALL, 0, &[]));
        }
        Some(Stall {
            paced: self.paced(cap),
            pending,
            full: self.total_refusals,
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
        settings: Settings,
        now: Instant,
        deadline: Instant,
    ) -> Option<Refusal> {
        let rate = self.rate(settings.rate);
        let paced = rate * 9 / 10;
        self.queue
            .full(
                tenant,
                size,
                (paced as u128 * settings.max_wait.as_millis() / 1000) as usize,
                now,
                deadline,
                paced * settings.big_percent / 100,
            )
            .or_else(|| {
                // One worker broadcasts the same global sample on both lanes.
                if self.download.recent(now) >= paced
                    || self.lanes.iter().flatten().any(|l| l.backlog > rate / 10)
                {
                    Some(Refusal::Downlink)
                } else if self.lanes.iter().flatten().any(|l| l.full) {
                    Some(Refusal::Inner)
                } else {
                    (self.routes.len() >= MAX_IN_FLIGHT).then_some(Refusal::Uplink)
                }
            })
    }
    fn tail(&self, settings: Settings) -> usize {
        settings.cancel_bytes.max(
            (self.paced(settings.rate) as u128 * settings.cancel_time.as_millis() / 1000) as usize,
        )
    }
    fn refuse(&mut self, session: &Session, local: u64, reason: Refusal) {
        self.refusals[reason as usize] += 1;
        self.total_refusals[reason as usize] += 1;
        session.deliver(Frame::full(local));
    }
    fn remove(&mut self, id: u64, disconnected: bool) -> Option<Route> {
        let r = self.routes.remove(&id)?;
        self.ids.remove(&(r.session_id(), r.local));
        self.queue.remove(r.tenant, id, r.lane, disconnected);
        Some(r)
    }
}
impl Route {
    fn session_id(&self) -> u64 {
        Arc::as_ptr(&self.session) as u64
    }
}

fn wan_bytes(bytes: usize, frames: usize, local: u64, id: u64) -> io::Result<usize> {
    ensure(
        frames > 0 && frames * (width(local) + 2) <= bytes,
        "invalid OPEN frame count",
    )?;
    Ok(bytes - frames * width(local) + frames * width(id))
}

fn checked(
    local: u64,
    stream: BoxStream<'static, io::Result<Frame>>,
) -> BoxStream<'static, io::Result<Frame>> {
    stream
        .map(move |result| {
            let frame = result?;
            ensure(
                frame.1 == local
                    && matches!(frame.0, BODY | CANCEL | END)
                    && frame.2.len() <= MAX_BODY_FRAME,
                "invalid upload stream id, tag or length",
            )?;
            Ok(frame)
        })
        .boxed()
}

pub struct Outer {
    settings: Settings,
    state: Mutex<State>,
    pub changed: Notify,
    pub credit: Arc<Semaphore>,
}
impl Outer {
    pub fn new(settings: Settings) -> Self {
        Self {
            settings,
            state: Default::default(),
            changed: Notify::new(),
            credit: Arc::new(Semaphore::new(64 << 20)),
        }
    }
    pub fn register(&self, s: &Arc<Session>) -> io::Result<()> {
        let mut state = self.state.lock().unwrap();
        ensure(
            state
                .sessions
                .insert(Arc::as_ptr(s) as u64, s.clone())
                .is_none(),
            "duplicate relay session",
        )?;
        s.hello(state.volume.unwrap_or_default());
        Ok(())
    }
    pub fn disconnect(&self, s: &Arc<Session>) {
        let mut state = self.state.lock().unwrap();
        state.sessions.remove(&(Arc::as_ptr(s) as u64));
        let ids = state
            .routes
            .iter()
            .filter_map(|(&id, r)| Arc::ptr_eq(s, &r.session).then_some(id))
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
        link_log!("WAN lane={lane} online");
        state.lanes[lane] = Some(Lane {
            stop: stop.clone(),
            tx,
            estimate: Estimate::default(),
            backlog: 0,
            full: false,
        });
        if state.volume != Some(volume) {
            state.volume = Some(volume);
            for s in state.sessions.values() {
                s.hello(volume);
            }
        }
        Ok(Active { lane, stop })
    }
    pub fn offline(&self, active: &Active) {
        let mut state = self.state.lock().unwrap();
        if !active.stop.is_cancelled() {
            Self::detach(&mut state, active.lane);
            self.changed.notify_one();
        }
    }
    fn detach(state: &mut State, lane: usize) {
        state.lanes[lane].take().unwrap().stop.cancel();
        state.queue.offline(lane);
        let ids = state
            .routes
            .iter()
            .filter_map(|(&id, r)| (r.lane == lane).then_some(id))
            .collect::<Vec<_>>();
        link_log!("WAN lane={lane} offline streams={}", ids.len());
        for id in ids {
            let r = state.remove(id, false).unwrap();
            r.session.deliver(Frame::control(CLOSE, r.local, &[FAILED]));
        }
    }
    pub fn sample(&self, active: &Active, sample: crate::rate::Sample) {
        let mut state = self.state.lock().unwrap();
        if !active.stop.is_cancelled()
            && let Some(l) = state.lanes[active.lane].as_mut()
        {
            l.estimate
                .observe(Instant::now(), sample, self.settings.rate);
            if state.accelerate(self.settings.rate) {
                self.changed.notify_one();
            }
        }
    }
    // Both lane samplers tick every 100 ms. Emit at most one aggregate per
    // second across them, including mid-upload refusals from the worker.
    pub fn report(&self) {
        let mut state = self.state.lock().unwrap();
        state.expire_idle();
        let stall = state.stall(self.settings.rate);
        let full = if state.refusals != [0; 5]
            && state
                .last_report
                .is_none_or(|t| t.elapsed() >= Duration::from_secs(1))
        {
            state.last_report = Some(Instant::now());
            Some(std::mem::take(&mut state.refusals))
        } else {
            None
        };
        drop(state);
        if let Some(Stall {
            paced,
            pending: [small, large],
            full: [uplink, downlink, inner, recovery, deadline],
        }) = stall
        {
            link_log!(
                "STALL paced_Bps={paced} small_bytes={small} large_bytes={large} total_uplink_wait={uplink} total_downlink={downlink} total_inner_budget_disk={inner} total_handover_recovery={recovery} total_deadline_size={deadline}"
            );
        }
        if let Some([uplink, downlink, inner, recovery, deadline]) = full {
            link_log!(
                "FULL uplink_wait={uplink} downlink={downlink} inner_budget_disk={inner} handover_recovery={recovery} deadline_size={deadline}"
            );
        }
    }
    pub fn downloaded(&self, n: usize) {
        self.state.lock().unwrap().download.add(Instant::now(), n)
    }
    pub fn receive(&self, active: &Active, mut frame: Frame) -> io::Result<()> {
        let mut state = self.state.lock().unwrap();
        ensure(!active.stop.is_cancelled(), "frame on stopped WAN lane")?;
        let lane = active.lane;
        if frame.0 == LOAD {
            ensure(
                frame.1 == 0 && frame.2.len() == 12,
                "invalid LOAD stream id or length",
            )?;
            let l = state.lanes[lane]
                .as_mut()
                .ok_or_else(|| invalid("LOAD on offline lane"))?;
            l.backlog = frame.2.get_u32() as usize;
            l.full = frame.2.get_u32() >= 192 << 20 || frame.2.get_u32() >= 32;
            return Ok(());
        }
        let id = frame.1;
        let Some(r) = state.routes.get(&id) else {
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
        if frame.0 == CLOSE && matches!(frame.2.as_ref(), [FULL] | [RECOVERING]) {
            let reason = if frame.2[0] == RECOVERING {
                Refusal::Recovery
            } else {
                Refusal::Inner
            };
            let session = r.session.clone();
            state.refuse(&session, frame.1, reason);
        } else {
            r.session.deliver(frame);
        }
        if terminal {
            state.remove(id, false);
            self.changed.notify_one();
        }
        Ok(())
    }
    pub fn cancel(&self, session: &Arc<Session>, local: u64) {
        let mut state = self.state.lock().unwrap();
        if let Some(&id) = state.ids.get(&(Arc::as_ptr(session) as u64, local)) {
            let route = state.routes.get_mut(&id).unwrap();
            if !std::mem::replace(&mut route.cancelled, true) {
                let (tenant_id, lane, query_size) = (route.tenant, route.lane, route.query_size);
                let tail = state.tail(self.settings);
                if query_size > tail || !state.queue.cancel(tenant_id, id, lane, tail) {
                    state.remove(id, true);
                    session.deliver(Frame::control(CLOSE, local, &[FAILED]));
                }
                self.changed.notify_one();
            }
        }
    }
    pub async fn upload(
        &self,
        session: &Arc<Session>,
        mut stream: BoxStream<'static, io::Result<Frame>>,
    ) -> io::Result<()> {
        let Frame(tag, local, mut data) = stream
            .next()
            .await
            .ok_or_else(|| invalid("missing OPEN or RESERVE"))??;
        ensure(
            local != 0 && data.len() >= 16 && matches!(tag, OPEN | RESERVE),
            "invalid OPEN or RESERVE prefix",
        )?;
        let remaining = data.get_u32() as usize;
        let count = if tag == OPEN {
            data.get_u32() as usize
        } else {
            0
        };
        let query_size = if remaining == 0 { count } else { 0 };
        let tenant = (&data[..]).get_i64();
        let now = Instant::now();
        let mut cancelled = false;
        let budget = if tag == RESERVE {
            ensure(
                data.len() == 13 && remaining > DIRECT_UPLOAD,
                "invalid RESERVE size or length",
            )?;
            let ms = (&data[8..]).get_u32();
            cancelled = data[12] != 0;
            Duration::from_millis(ms as u64).min(crate::MAX_UPLOAD_TIME)
        } else {
            crate::MAX_UPLOAD_TIME
        };
        // Allow a second for the grant, WAN round trip and response headers.
        let deadline = now + budget.saturating_sub(Duration::from_secs(1));
        let id = {
            let mut state = self.state.lock().unwrap();
            let sid = Arc::as_ptr(session) as u64;
            ensure(
                state.sessions.contains_key(&sid) && !state.ids.contains_key(&(sid, local)),
                "unknown session or duplicate upload id",
            )?;
            state.last_progress = Some(Instant::now());
            let mut lane = usize::from(blake3::hash(&tenant.to_be_bytes()).as_bytes()[0] & 1);
            if state.lanes[lane].is_none() {
                lane = 1 - lane;
            }
            if state.lanes[lane].is_none() || cancelled && remaining > state.tail(self.settings) {
                session.deliver(Frame::control(CLOSE, local, &[FAILED]));
                return Ok(());
            }
            state.next += 1;
            let id = state.next;
            let remaining = if tag == OPEN && remaining > 0 {
                wan_bytes(remaining, count, local, id)?
            } else {
                remaining
            };
            let open = Frame(tag, id, data);
            let size = if tag == RESERVE {
                remaining
            } else {
                remaining + open.len()
            };
            ensure(
                tag == RESERVE || size <= DIRECT_UPLOAD || remaining == 0,
                "large OPEN without RESERVE",
            )?;
            if let Some(reason) = state.full(tenant, size, self.settings, now, deadline) {
                state.refuse(session, local, reason);
                return Ok(());
            }
            state.ids.insert((sid, local), id);
            state.routes.insert(
                id,
                Route {
                    tenant,
                    lane,
                    session: session.clone(),
                    local,
                    query_size,
                    cancelled,
                },
            );
            let mut job = Job {
                lane,
                id,
                timing: (size <= SMALL_UPLOAD).then(|| session.timing.clone()),
                open: Some(open),
                stream: futures_util::stream::empty().boxed(),
                remaining,
                at: now,
                deadline,
                cancelled,
            };
            if tag == OPEN {
                job.stream = checked(local, stream);
                state.queue.submit(tenant, job);
                self.changed.notify_one();
                return Ok(());
            }
            // Count the upper bound and occupy the FIFO position atomically
            // before granting permission to compress. No WAN OPEN yet.
            state.queue.submit(tenant, job);
            id
        };
        let reservation = scopeguard::guard(id, |id| {
            self.state.lock().unwrap().remove(id, false);
            self.changed.notify_one();
        });
        session.deliver(Frame::control(ADMIT, local, &[]));
        let next = tokio::time::timeout_at(deadline, stream.next()).await;
        let Ok(Some(Ok(Frame(OPEN, actual, mut data)))) = next else {
            let mut state = self.state.lock().unwrap();
            if state.routes.contains_key(&id) {
                if next.is_err() {
                    state.refuse(session, local, Refusal::Deadline);
                } else {
                    session.deliver(Frame::control(CLOSE, local, &[FAILED]));
                }
            }
            return Ok(());
        };
        ensure(
            actual == local && data.len() >= 16,
            "invalid reserved OPEN id or length",
        )?;
        let remaining = wan_bytes(data.get_u32() as usize, data.get_u32() as usize, local, id)?;
        ensure(
            (&data[..]).get_i64() == tenant,
            "reserved OPEN tenant mismatch",
        )?;
        let mut state = self.state.lock().unwrap();
        if state.routes.contains_key(&id) {
            state.last_progress = Some(Instant::now());
            state.queue.activate(
                tenant,
                Frame(OPEN, id, data),
                remaining,
                checked(local, stream),
            )?;
            scopeguard::ScopeGuard::into_inner(reservation);
            self.changed.notify_one();
        }
        Ok(())
    }
    pub async fn schedule(&self) {
        loop {
            let changed = self.changed.notified();
            let now = Instant::now();
            let at = {
                let state = self.state.lock().unwrap();
                state
                    .queue
                    .deadline(now)
                    .map(|at| state.pacing.as_ref().map_or(at, |p| at.max(p.due)))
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
                    // space remains but not enough to accept a bulk frame.
                    while let std::task::Poll::Ready(Some(Ok(_))) = lane.tx.poll_capacity(cx) {}
                    lane.tx.capacity()
                });
                let mut buf = Vec::new();
                let ready = capacity.map(|n| n >= QUANTUM);
                let bulk = capacity.map(|n| n >= SEND_WINDOW);
                let tail = state.tail(self.settings);
                let Some(lane) =
                    state
                        .queue
                        .batch(cx, ready, &mut buf, bulk, self.settings.big_percent, tail)
                else {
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
                    state.sent(n, self.settings.rate);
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
