//! The tunnel owns the WAN byte budget. Neither fingerprints nor application
//! payloads are interpreted here. Every relay and WAN connection has its own
//! stream-id namespace and compression context.
use crate::{
    RATE,
    carrier::{self, Compression},
    ensure,
    index::Volume,
    invalid,
    queue::{Job, MAX_IN_FLIGHT, QUANTUM, Queue, Refusal, SMALL_UPLOAD, Traffic},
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
    pub tx: mpsc::Sender<Frame>,
    pub priority: mpsc::Sender<Frame>,
    credit: Arc<Semaphore>,
}
impl Session {
    pub fn new(
        tx: mpsc::Sender<Frame>,
        priority: mpsc::Sender<Frame>,
        credit: Arc<Semaphore>,
    ) -> Self {
        Self {
            tx,
            priority,
            credit,
            timing: Default::default(),
            stop: CancellationToken::new(),
        }
    }
    fn deliver(&self, mut frame: Frame) {
        let tx = if matches!(frame.0, REFUSED | HELLO | ADMIT) {
            &self.priority
        } else {
            &self.tx
        };
        if let Ok(permit) = self
            .credit
            .clone()
            .try_acquire_many_owned((frame.2.len() + 128) as u32)
        {
            frame.2 = carrier::charged(frame.2, permit);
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
    download: Traffic,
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
            let _ = session.priority.try_send(Frame::control(STALL, 0, &[]));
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
    ensure(frames > 0 && frames * (width(local) + 2) <= bytes)?;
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
            .map_err(|_| invalid())?;
        if state.lanes[lane].is_some() {
            Self::detach(&mut state, lane);
            self.changed.notify_one();
        }
        let stop = CancellationToken::new();
        eprintln!("origin-link: WAN lane={lane} online");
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
        eprintln!("origin-link: WAN lane={lane} offline streams={}", ids.len());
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
            eprintln!(
                "origin-link: STALL paced_Bps={paced} small_bytes={small} large_bytes={large} total_uplink_wait={uplink} total_downlink={downlink} total_inner_budget_disk={inner} total_handover_recovery={recovery} total_deadline_size={deadline}"
            );
        }
        if let Some([uplink, downlink, inner, recovery, deadline]) = full {
            eprintln!(
                "origin-link: FULL uplink_wait={uplink} downlink={downlink} inner_budget_disk={inner} handover_recovery={recovery} deadline_size={deadline}"
            );
        }
    }
    pub fn downloaded(&self, n: usize) {
        self.state.lock().unwrap().download.add(Instant::now(), n)
    }
    pub fn receive(&self, active: &Active, mut frame: Frame) -> io::Result<()> {
        let mut state = self.state.lock().unwrap();
        ensure(!active.stop.is_cancelled())?;
        let lane = active.lane;
        if frame.0 == LOAD {
            ensure(frame.1 == 0 && frame.2.len() == 12)?;
            let l = state.lanes[lane].as_mut().ok_or_else(invalid)?;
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
                let (key, lane, query_size) = (route.tenant, route.lane, route.query_size);
                let tail = state.tail(self.settings);
                if query_size > tail || !state.queue.cancel(key, id, lane, tail) {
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
        let Frame(tag, local, mut data) = stream.next().await.ok_or_else(invalid)??;
        ensure(local != 0 && data.len() >= 16 && matches!(tag, OPEN | RESERVE))?;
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
            ensure(data.len() == 13 && remaining > DIRECT_UPLOAD)?;
            let ms = (&data[8..]).get_u32();
            cancelled = data[12] != 0;
            Duration::from_millis(ms.min(120000) as u64)
        } else {
            Duration::from_secs(120)
        };
        // Allow a second for the grant, WAN round trip and response headers.
        let deadline = now + budget.saturating_sub(Duration::from_secs(1));
        let id = {
            let mut state = self.state.lock().unwrap();
            let sid = Arc::as_ptr(session) as u64;
            ensure(state.sessions.contains_key(&sid) && !state.ids.contains_key(&(sid, local)))?;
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
            ensure(tag == RESERVE || size <= DIRECT_UPLOAD || remaining == 0)?;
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
        ensure(actual == local && data.len() >= 16)?;
        let remaining = wan_bytes(data.get_u32() as usize, data.get_u32() as usize, local, id)?;
        ensure((&data[..]).get_i64() == tenant)?;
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
mod tests {
    use super::*;
    use futures_util::stream;

    async fn busy_sample(outer: &Outer, lane: &Active, sample: &mut crate::rate::Sample) {
        tokio::time::advance(Duration::from_millis(100)).await;
        sample.busy_us += 100_000;
        sample.acked += (sample.rate / 10) as u64;
        outer.report();
        outer.sample(lane, *sample);
    }

    async fn sender() -> h2::SendStream<Bytes> {
        let (io, peer) = tokio::io::duplex(1 << 20);
        tokio::spawn(async move {
            let mut server = h2::server::handshake(peer).await.unwrap();
            while let Some(Ok(req)) = server.accept().await {
                drop(req);
            }
        });
        let (mut client, driver) = h2::client::handshake(io).await.unwrap();
        tokio::spawn(driver);
        client
            .send_request(http::Request::post("/link/v7").body(()).unwrap(), false)
            .unwrap()
            .1
    }
    fn session(outer: &Outer) -> (Arc<Session>, mpsc::Receiver<Frame>, mpsc::Receiver<Frame>) {
        let (tx, rx) = mpsc::channel(10);
        let (priority, control) = mpsc::channel(10);
        let session = Arc::new(Session::new(tx, priority, outer.credit.clone()));
        outer.register(&session).unwrap();
        (session, rx, control)
    }
    fn request(tenant: i64, id: u64, n: u32) -> BoxStream<'static, io::Result<Frame>> {
        let mut bytes = n.to_be_bytes().to_vec();
        bytes.extend_from_slice(&(if n == 0 { 100u32 } else { 2 }).to_be_bytes());
        bytes.extend_from_slice(&tenant.to_be_bytes());
        let mut frames = vec![];
        if n as usize > DIRECT_UPLOAD {
            let reserve = [
                &(n + 32).to_be_bytes()[..],
                &tenant.to_be_bytes(),
                &120000u32.to_be_bytes(),
                &[0],
            ]
            .concat();
            frames.push(Ok(Frame(RESERVE, id, reserve.into())));
        }
        frames.push(Ok(Frame(OPEN, id, bytes.into())));
        stream::iter(frames).chain(stream::pending()).boxed()
    }

    #[tokio::test(start_paused = true)]
    async fn sparse_acks_do_not_freeze_admitted_uploads_or_refuse_the_next_open() {
        let outer = Outer::new(Settings::default());
        let active = outer.online(0, sender().await, [1; 16]).unwrap();
        let (relay, _rx, mut control) = session(&outer);
        assert_eq!(control.recv().await.unwrap().0, HELLO);
        outer.upload(&relay, request(1, 1, 200_000)).await.unwrap();
        assert_eq!(control.recv().await.unwrap().0, ADMIT);
        let sample = crate::rate::Sample {
            rate: RATE,
            ..Default::default()
        };
        outer.sample(&active, sample);
        tokio::time::advance(Duration::from_millis(100)).await;
        // A sparse ACK interval on an application-limited TCP flow.
        outer.sample(
            &active,
            crate::rate::Sample {
                acked: 226,
                limited: true,
                queue_us: 12_001,
                ..sample
            },
        );
        let paced = outer.state.lock().unwrap().paced(RATE);
        let wait = Duration::from_secs_f64(12_336.0 / paced as f64);
        outer.downloaded(1024);
        outer.upload(&relay, request(2, 2, 100)).await.unwrap();
        let full = control.try_recv().is_ok_and(|f| f.0 == REFUSED);
        assert!(
            wait < Duration::from_millis(10) && !full,
            "paced={paced} wait={wait:?} full={full}"
        );
        for _ in 0..8 {
            tokio::time::advance(Duration::from_millis(100)).await;
            outer.sample(
                &active,
                crate::rate::Sample {
                    acked: 226,
                    limited: true,
                    queue_us: 12_001,
                    ..sample
                },
            );
            assert_eq!(outer.state.lock().unwrap().paced(RATE), RATE * 9 / 10);
        }
    }

    #[tokio::test(start_paused = true)]
    async fn shared_floor_never_multiplies_by_lane_or_exceeds_configured_cap() {
        let outer = Outer::new(Default::default());
        let lanes = [
            outer.online(0, sender().await, [1; 16]).unwrap(),
            outer.online(1, sender().await, [1; 16]).unwrap(),
        ];
        let mut sample = crate::rate::Sample {
            rate: RATE,
            queue_us: 12_001,
            ..Default::default()
        };
        let tick = |s| {
            for lane in &lanes {
                outer.sample(lane, s);
            }
        };
        tick(sample);
        for _ in 0..2 {
            tokio::time::advance(Duration::from_millis(100)).await;
            sample.acked += 113;
            sample.busy_us += 100_000;
            tick(sample);
        }
        {
            let mut state = outer.state.lock().unwrap();
            assert_eq!(state.paced(RATE), 112500);
            let now = Instant::now();
            // Even the largest batch must leave time for the next turn.
            state.sent(MAX_FRAME + QUANTUM + 16, RATE);
            assert!(state.pacing.as_ref().unwrap().due - now < Duration::from_secs(1));
            assert_eq!(
                state.full(1, 200000, outer.settings, now, now + Duration::from_secs(2)),
                Some(Refusal::Deadline)
            );
        }
        // A real lower rate on both flows still constrains the aggregate.
        for _ in 0..2 {
            tokio::time::advance(Duration::from_millis(100)).await;
            sample.acked += 25_000;
            sample.busy_us += 100_000;
            tick(sample);
        }
        {
            let state = outer.state.lock().unwrap();
            assert_eq!(state.paced(RATE), 450000);
            assert_eq!(state.paced(MIN_RATE), 112500);
        }
        // Both lanes expire together after a full second of idleness.
        tokio::time::advance(Duration::from_secs(1)).await;
        outer.report();
        assert_eq!(outer.state.lock().unwrap().paced(RATE), RATE * 9 / 10);
    }

    #[tokio::test(start_paused = true)]
    async fn recovery_wakes_pacing_sleep_and_finishes_admitted_body_before_deadline() {
        let (io, peer) = tokio::io::duplex(1 << 20);
        let (tx, mut rx) = mpsc::unbounded_channel();
        tokio::spawn(async move {
            let mut server = h2::server::Builder::new()
                .initial_window_size(1 << 20)
                .initial_connection_window_size(1 << 20)
                .handshake::<_, Bytes>(peer)
                .await
                .unwrap();
            let (req, _response) = server.accept().await.unwrap().unwrap();
            let mut body = req.into_body();
            let read = async move {
                let mut frames = Frames::default();
                while let Some(item) = body.data().await {
                    frames.push(&item.unwrap());
                    while let Some(f) = frames.next().unwrap() {
                        tx.send(f).unwrap();
                    }
                }
            };
            tokio::select! { _=read=>{}, _=server.accept()=>{} }
        });
        let (mut client, driver) = h2::client::handshake(io).await.unwrap();
        tokio::spawn(driver);
        let (_response, sender) = client
            .send_request(http::Request::post(carrier::PATH).body(()).unwrap(), false)
            .unwrap();
        let outer = Outer::new(Default::default());
        let active = outer.online(0, sender, [1; 16]).unwrap();
        let (relay, _rx, mut ctl) = session(&outer);
        assert_eq!(ctl.recv().await.unwrap().0, HELLO);
        assert_eq!(rx.recv().await.unwrap().0, HELLO);

        let mut sample = crate::rate::Sample {
            rate: 1000,
            ..Default::default()
        };
        outer.sample(&active, sample);
        busy_sample(&outer, &active, &mut sample).await;
        assert_eq!(outer.state.lock().unwrap().rate(RATE), RATE);
        // Reserve a 128 KiB upload with 280 ms after the 1 s safety margin.
        let deadline = Instant::now() + Duration::from_millis(280);
        let mut frames = (0..8)
            .map(|_| Frame(BODY, 1, vec![0; MAX_BODY_FRAME].into()))
            .collect::<Vec<_>>();
        frames.push(Frame::control(END, 1, &[]));
        let n = frames.iter().map(Frame::len).sum::<usize>() as u32;
        let upload = request(1, 1, n)
            .take(2)
            .map(|r| {
                let Frame(tag, id, bytes) = r.unwrap();
                let mut data = bytes.to_vec();
                if tag == RESERVE {
                    data[12..16].copy_from_slice(&1280u32.to_be_bytes());
                } else {
                    data[4..8].copy_from_slice(&9u32.to_be_bytes());
                }
                Ok(Frame(tag, id, data.into()))
            })
            .chain(stream::iter(frames.into_iter().map(Ok)))
            .boxed();
        outer.upload(&relay, upload).await.unwrap();
        assert_eq!(ctl.recv().await.unwrap().0, ADMIT);
        busy_sample(&outer, &active, &mut sample).await;
        assert_eq!(outer.state.lock().unwrap().rate(RATE), MIN_RATE);

        let verify = async {
            assert_eq!(rx.recv().await.unwrap().0, OPEN);
            assert_eq!(rx.recv().await.unwrap().0, BODY);
            // At the floor the next frame is 145 ms away. A new healthy
            // sample must shorten that wait without gifting a free frame.
            sample.rate = RATE;
            busy_sample(&outer, &active, &mut sample).await;
            let recovered = Instant::now();
            assert_eq!(rx.recv().await.unwrap().0, BODY);
            assert!(Instant::now() > recovered);
            for _ in 0..6 {
                assert_eq!(rx.recv().await.unwrap().0, BODY);
            }
            assert_eq!(rx.recv().await.unwrap().0, END);
            assert!(Instant::now() < deadline);
        };
        tokio::select! {
            _=outer.schedule()=>panic!("scheduler stopped"),
            result=tokio::time::timeout_at(deadline,verify)=>result.unwrap(),
        }
    }

    #[tokio::test(start_paused = true)]
    async fn one_stall_notification_per_inactive_period_across_both_lane_ticks() {
        let outer = Outer::new(Default::default());
        let active = outer.online(0, sender().await, [1; 16]).unwrap();
        let (relay, _rx, mut ctl) = session(&outer);
        let (other, _data, mut second) = session(&outer);
        assert_eq!(ctl.recv().await.unwrap().0, HELLO);
        assert_eq!(second.recv().await.unwrap().0, HELLO);
        tokio::time::advance(Duration::from_secs(60)).await;
        outer.report();
        assert!(ctl.try_recv().is_err());
        outer.upload(&relay, request(1, 1, 100)).await.unwrap();
        outer.upload(&relay, request(2, 2, 200000)).await.unwrap();
        assert_eq!(ctl.recv().await.unwrap().0, ADMIT);
        outer.downloaded(RATE);
        outer.upload(&relay, request(3, 3, 100)).await.unwrap();
        assert_eq!(ctl.recv().await.unwrap().0, REFUSED);
        outer.report(); // consume the one-second FULL counters
        tokio::time::advance(Duration::from_secs(10)).await;
        outer.report();
        assert!(ctl.try_recv().is_err());
        tokio::time::advance(Duration::from_millis(1)).await;
        {
            let mut state = outer.state.lock().unwrap();
            let stall = state.stall(RATE).unwrap();
            assert_eq!(stall.paced, RATE * 9 / 10);
            assert_eq!(stall.pending, [111, 200011]);
            assert_eq!(stall.full, [0, 1, 0, 0, 0]);
        }
        for _ in 0..3 {
            outer.report();
            tokio::time::advance(Duration::from_secs(11)).await;
        }
        for rx in [&mut ctl, &mut second] {
            let f = rx.try_recv().unwrap();
            assert_eq!(f.bytes(), Frame::control(STALL, 0, &[]).bytes());
            assert!(rx.try_recv().is_err());
        }
        outer.state.lock().unwrap().sent(1024, RATE);
        tokio::time::advance(Duration::from_secs(9)).await;
        outer.report();
        assert!(ctl.try_recv().is_err());
        tokio::time::advance(Duration::from_secs(2)).await;
        outer.report();
        outer.report();
        assert_eq!(ctl.try_recv().unwrap().0, STALL);
        assert!(ctl.try_recv().is_err());
        outer
            .receive(&active, Frame::control(CLOSE, 1, &[FAILED]))
            .unwrap();
        outer
            .receive(&active, Frame::control(CLOSE, 2, &[FAILED]))
            .unwrap();
        outer.disconnect(&other);
        outer.state.lock().unwrap().sent(1024, RATE);
        tokio::time::advance(Duration::from_secs(11)).await;
        outer.report();
        assert!(ctl.try_recv().is_err());
    }

    #[tokio::test(start_paused = true)]
    async fn pacing_limited_tcp_cannot_expire_a_busy_link_back_to_the_cap() {
        let outer = Outer::new(Settings::default());
        let active = outer.online(0, sender().await, [1; 16]).unwrap();
        let (relay, _rx, mut control) = session(&outer);
        assert_eq!(control.recv().await.unwrap().0, HELLO);
        outer
            .upload(&relay, request(1, 1, 1_000_000))
            .await
            .unwrap();
        assert_eq!(control.recv().await.unwrap().0, ADMIT);
        let mut sample = crate::rate::Sample {
            rate: 625_000,
            ..Default::default()
        };
        outer.sample(&active, sample);
        for _ in 0..2 {
            busy_sample(&outer, &active, &mut sample).await;
        }
        assert_eq!(outer.state.lock().unwrap().rate(RATE), 625_000);
        // Pacing at 90% can itself make TCP report application-limited
        // samples. The upload is still backlogged and ACKs still advance.
        sample.limited = true;
        for _ in 0..11 {
            busy_sample(&outer, &active, &mut sample).await;
        }
        {
            let mut state = outer.state.lock().unwrap();
            assert_eq!(state.rate(RATE), 625_000);
            let now = Instant::now();
            assert_eq!(
                state.full(
                    2,
                    5_000_000,
                    outer.settings,
                    now,
                    now + Duration::from_secs(10)
                ),
                Some(Refusal::Deadline)
            );
        }
        outer
            .receive(&active, Frame::control(CLOSE, 1, &[FAILED]))
            .unwrap();
        // A stream of short uploads can also leave both classes empty
        // at every sample. Writes between ticks still count as activity.
        for _ in 0..11 {
            outer.state.lock().unwrap().sent(1024, RATE);
            busy_sample(&outer, &active, &mut sample).await;
        }
        assert_eq!(outer.state.lock().unwrap().rate(RATE), 625_000);
        sample.rate = 750_000;
        busy_sample(&outer, &active, &mut sample).await;
        assert_eq!(outer.state.lock().unwrap().rate(RATE), 750_000);
        for _ in 0..11 {
            busy_sample(&outer, &active, &mut sample).await;
        }
        assert_eq!(outer.state.lock().unwrap().rate(RATE), RATE);
    }

    #[test]
    fn charge_the_rewritten_stream_id_on_every_frame() {
        let n = wan_bytes(100, 5, 1, 16384).unwrap();
        assert_eq!(n, 110);
        assert_eq!(wan_bytes(n, 5, 16384, 1).unwrap(), 100);
        assert!(wan_bytes(3, 2, 1, 1).is_err());
    }

    #[tokio::test(start_paused = true)]
    async fn full_is_counted_once_per_cause_including_worker_refusals() {
        let outer = Outer::new(Default::default());
        let lane = outer.online(0, sender().await, [1; 16]).unwrap();
        let (relay, _rx, mut control) = session(&outer);
        assert_eq!(control.try_recv().unwrap().0, HELLO);
        for (id, code) in [(1, FULL), (2, RECOVERING)] {
            outer.upload(&relay, request(1, id, 100)).await.unwrap();
            outer
                .receive(&lane, Frame(CLOSE, id, vec![code].into()))
                .unwrap();
            assert_eq!(control.try_recv().unwrap().0, REFUSED);
        }
        outer
            .upload(&relay, request(1, 3, 140_000_000))
            .await
            .unwrap();
        assert_eq!(control.try_recv().unwrap().0, REFUSED);
        outer.upload(&relay, request(1, 4, 500_000)).await.unwrap();
        assert_eq!(control.try_recv().unwrap().0, ADMIT);
        outer.upload(&relay, request(1, 5, 500_000)).await.unwrap();
        assert_eq!(control.try_recv().unwrap().0, REFUSED);
        outer.downloaded(RATE);
        outer.upload(&relay, request(2, 6, 100)).await.unwrap();
        assert_eq!(control.try_recv().unwrap().0, REFUSED);
        assert_eq!(outer.state.lock().unwrap().refusals, [1; 5]);
        outer.report();
        assert_eq!(outer.state.lock().unwrap().refusals, [0; 5]);
    }

    #[tokio::test(start_paused = true)]
    async fn cancelled_base_query_drops_large_source_without_waiting_for_inner() {
        let outer = Outer::new(Default::default());
        let _lane = outer.online(0, sender().await, [1; 16]).unwrap();
        let (relay, mut data, _ctl) = session(&outer);
        let bytes = [
            &0u32.to_be_bytes()[..],
            &50_000_000u32.to_be_bytes(),
            &1i64.to_be_bytes(),
        ]
        .concat();
        outer
            .upload(
                &relay,
                stream::iter([Ok(Frame(OPEN, 1, bytes.into()))]).boxed(),
            )
            .await
            .unwrap();
        outer.cancel(&relay, 1);
        assert_eq!(data.try_recv().unwrap().0, CLOSE);
        let state = outer.state.lock().unwrap();
        assert!(state.routes.is_empty() && state.ids.is_empty());
        assert!(state.queue.deadline(Instant::now()).is_none());
    }

    #[tokio::test(start_paused = true)]
    async fn reservation_charged_before_encoding_and_released_on_abort_timeout_or_bad_open() {
        let outer = Outer::new(Default::default());
        let _lane = outer.online(0, sender().await, [1; 16]).unwrap();
        let (relay, _rx, mut ctl) = session(&outer);
        assert_eq!(ctl.try_recv().unwrap().0, HELLO);
        let waiting = || {
            request(1, 1, 5_000_000)
                .take(1)
                .chain(stream::pending())
                .boxed()
        };
        {
            let upload = outer.upload(&relay, waiting());
            tokio::pin!(upload);
            assert!(futures_util::poll!(&mut upload).is_pending());
            assert_eq!(ctl.try_recv().unwrap().0, ADMIT);
            outer
                .upload(&relay, request(1, 2, 1_000_000))
                .await
                .unwrap();
            assert_eq!(ctl.try_recv().unwrap().0, REFUSED);
            outer.cancel(&relay, 1);
            assert!(outer.state.lock().unwrap().routes.is_empty());
        }
        outer.upload(&relay, waiting()).await.unwrap();
        assert_eq!(ctl.try_recv().unwrap().0, ADMIT);
        assert_eq!(ctl.try_recv().unwrap().0, REFUSED);
        for (key, n) in [(2, 100), (1, 6_000_000)] {
            let bad = request(1, 1, 5_000_000)
                .take(1)
                .chain(
                    request(key, 1, n)
                        .filter(|frame| std::future::ready(frame.as_ref().unwrap().0 == OPEN)),
                )
                .boxed();
            assert!(outer.upload(&relay, bad).await.is_err());
            assert_eq!(ctl.try_recv().unwrap().0, ADMIT);
            let state = outer.state.lock().unwrap();
            assert!(state.routes.is_empty() && state.ids.is_empty());
            assert!(state.queue.deadline(Instant::now()).is_none());
        }
    }

    #[tokio::test(start_paused = true)]
    async fn duplicate_worker_load_and_completion_cap() {
        let outer = Outer::new(Default::default());
        let lanes = [
            outer.online(0, sender().await, [1; 16]).unwrap(),
            outer.online(1, sender().await, [1; 16]).unwrap(),
        ];
        let (relay, _rx, mut ctl) = session(&outer);
        assert_eq!(ctl.try_recv().unwrap().0, HELLO);
        for (id, backlog) in [(1, 200000u32), (2, 375001)] {
            for lane in &lanes {
                let load = [backlog, 0, 0].map(u32::to_be_bytes).concat();
                outer.receive(lane, Frame(LOAD, 0, load.into())).unwrap();
            }
            outer.upload(&relay, request(1, id, 100)).await.unwrap();
        }
        let frame = ctl.try_recv().unwrap();
        assert_eq!((frame.0, frame.1), (REFUSED, 2));
        assert!(ctl.try_recv().is_err());
        for lane in &lanes {
            outer
                .receive(lane, Frame::control(LOAD, 0, &[0; 12]))
                .unwrap();
        }
        let now = Instant::now();
        let mut state = outer.state.lock().unwrap();
        assert_eq!(
            state.full(
                2,
                100_000_000,
                outer.settings,
                now,
                now + Duration::from_secs(90)
            ),
            Some(Refusal::Deadline)
        );
        assert!(
            state
                .full(
                    2,
                    100_000_000,
                    outer.settings,
                    now,
                    now + Duration::from_secs(119)
                )
                .is_none()
        );
    }

    #[tokio::test(start_paused = true)]
    async fn cancel_aborts_long_upload_and_finishes_only_a_bounded_tail() {
        let outer = Outer::new(Default::default());
        let lane = outer.online(0, sender().await, [1; 16]).unwrap();
        let (relay, mut data, _ctl) = session(&outer);
        let next = || {
            let mut buf = vec![];
            outer.state.lock().unwrap().queue.batch(
                &mut std::task::Context::from_waker(std::task::Waker::noop()),
                [true; 2],
                &mut buf,
                [true; 2],
                30,
                1 << 20,
            );
            let mut frames = Frames::default();
            frames.push(&buf);
            frames.next().unwrap()
        };
        outer
            .upload(&relay, request(1, 1, 50_000_000))
            .await
            .unwrap();
        assert_eq!(next().unwrap().0, OPEN);
        outer.cancel(&relay, 1);
        assert!(outer.state.lock().unwrap().routes.is_empty());
        assert_eq!(data.try_recv().unwrap().0, CLOSE);
        assert_eq!(next().unwrap().0, CANCEL);
        let Frame(END, 1, invalid) = next().unwrap() else {
            panic!()
        };
        assert!(!invalid.is_empty());
        assert!(next().is_none());
        let mut sample = crate::rate::Sample::default();
        outer.sample(&lane, sample);
        for (id, rate, tail) in [(2, RATE, 3_375_000), (3, 125000, 1 << 20)] {
            sample.rate = rate;
            for _ in 0..2 {
                busy_sample(&outer, &lane, &mut sample).await;
            }
            assert_eq!(outer.state.lock().unwrap().rate(RATE), rate);
            outer.upload(&relay, request(1, id, tail)).await.unwrap();
            assert_eq!(next().unwrap().0, OPEN);
            outer.cancel(&relay, id);
            assert_eq!(next().unwrap().0, CANCEL);
            assert!(outer.state.lock().unwrap().routes.contains_key(&id));
            outer
                .receive(&lane, Frame::control(CLOSE, id, &[FAILED]))
                .unwrap();
        }
    }

    #[tokio::test(start_paused = true)]
    async fn measured_rate_download_and_inner_pressure_refuse_at_open() {
        let outer = Outer::new(Default::default());
        let active = outer.online(0, sender().await, [1; 16]).unwrap();
        let (relay, mut data, mut control) = session(&outer);
        assert_eq!(control.recv().await.unwrap().0, HELLO);
        outer.sample(&active, crate::rate::Sample::default());
        outer.upload(&relay, request(0, 1, 230000)).await.unwrap();
        assert_eq!(control.try_recv().unwrap().0, ADMIT);
        let mut sample = crate::rate::Sample {
            rate: RATE / 2,
            ..Default::default()
        };
        for _ in 0..2 {
            busy_sample(&outer, &active, &mut sample).await;
        }
        let start = Instant::now();
        outer
            .upload(&relay, request(0, 2, DIRECT_UPLOAD as u32 + 1))
            .await
            .unwrap();
        assert_eq!(control.try_recv().unwrap().1, 2);
        outer.upload(&relay, request(1, 3, 2000)).await.unwrap();
        assert!(control.try_recv().is_err());
        outer.downloaded(RATE / 2 * 9 / 10);
        outer.upload(&relay, request(2, 4, 1500)).await.unwrap();
        let frame = control.try_recv().unwrap();
        assert_eq!((frame.0, frame.1, frame.2.as_ref()), (REFUSED, 4, &[1][..]));
        assert_eq!(start, Instant::now());
        for _ in 0..10 {
            busy_sample(&outer, &active, &mut sample).await;
        }
        for (i, payload) in [[187501u32, 0, 0], [0, 192 << 20, 0], [0, 0, 32]]
            .into_iter()
            .enumerate()
        {
            outer
                .receive(
                    &active,
                    Frame(LOAD, 0, payload.map(u32::to_be_bytes).concat().into()),
                )
                .unwrap();
            let id = 5 + i as u64;
            outer.upload(&relay, request(2, id, 1500)).await.unwrap();
            assert_eq!(control.try_recv().unwrap().1, id);
        }
        assert_eq!(outer.state.lock().unwrap().routes.len(), 2);
        outer.offline(&active);
        for _ in 0..2 {
            assert_eq!(data.try_recv().unwrap().0, CLOSE);
        }
        assert!(outer.state.lock().unwrap().routes.is_empty());
    }
    #[tokio::test]
    async fn same_local_id_different_relays_and_disk_change() {
        let outer = Outer::new(Default::default());
        let active = outer.online(0, sender().await, [1; 16]).unwrap();
        // Neither a vacant nor an occupied lane can admit another store.
        for lane in [0, 1] {
            assert!(outer.online(lane, sender().await, [2; 16]).is_err());
        }
        let replacement = outer.online(0, sender().await, [1; 16]).unwrap();
        assert!(active.stop.is_cancelled());
        outer.offline(&active);
        assert!(
            outer
                .receive(&active, Frame::control(LOAD, 0, &[0; 12]))
                .is_err()
        );
        let active = replacement;
        let (a, mut a_rx, mut a_control) = session(&outer);
        let (b, mut b_rx, mut b_control) = session(&outer);
        for s in [&a, &b] {
            outer.upload(s, request(1, 7, 0)).await.unwrap();
        }
        outer
            .receive(&active, Frame::control(BASE, 2, b"second"))
            .unwrap();
        outer
            .receive(&active, Frame::control(BASE, 1, b"first"))
            .unwrap();
        let left = a_rx.recv().await.unwrap();
        let right = b_rx.recv().await.unwrap();
        assert_eq!((left.1, left.2.as_ref()), (7, b"first".as_slice()));
        assert_eq!((right.1, right.2.as_ref()), (7, b"second".as_slice()));
        outer.offline(&active);
        outer.online(1, sender().await, [2; 16]).unwrap();
        for rx in [&mut a_control, &mut b_control] {
            for v in [1, 2] {
                let frame = rx.try_recv().unwrap();
                assert_eq!(frame.0, HELLO);
                assert_eq!(frame.2[2..], [v; 16]);
            }
        }
    }
}
