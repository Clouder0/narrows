//! Route each WAN stream to one worker generation. Process startup belongs to generation.
use super::status::{Counters, Live, Sample};
use crate::reason::Reason;
use crate::{
    Volume,
    budget::{Charge, InnerMemory, Pool},
    ensure, invalid,
    queue::MAX_IN_FLIGHT,
    transport::{Downstream, Hold, Queued},
    wire::*,
};
use bytes::Buf;
use futures_util::{StreamExt, stream::BoxStream};
use std::{
    collections::HashMap,
    io,
    sync::{Arc, Mutex},
};
use tokio::{io::AsyncWriteExt, net::UnixStream, sync::mpsc};
use tokio_util::sync::CancellationToken;
pub(super) type Up = mpsc::UnboundedSender<(Frame, Option<Charge>)>;
type Down = mpsc::Sender<Queued>;

const FRAME_OVERHEAD: usize = 128;

pub(crate) fn wan_queues(memory: InnerMemory) -> (Down, Down, Downstream<Queued>) {
    // Each queued frame pays at least FRAME_OVERHEAD. Even a burst of
    // tiny events must hit the byte budget before it runs out of slots.
    let slots = memory.lane / FRAME_OVERHEAD;
    let (data_tx, data) = mpsc::channel(slots);
    let (control_tx, control) = mpsc::channel(slots);
    (data_tx, control_tx, Downstream { control, data })
}

struct Lane {
    number: usize,
    data: Down,
    control: Down,
    credit: Pool,
    limit: usize,
    control_reserve: usize,
    stop: CancellationToken,
}

impl Lane {
    // Never wait for WAN capacity on a worker's shared read loop. After
    // losing a frame, nothing (especially CLOSE) may overtake that gap.
    fn deliver(&self, tx: &Down, frame: Frame) {
        self.deliver_timed(tx, frame, None);
    }
    fn deliver_timed(&self, tx: &Down, mut frame: Frame, hold: Option<Hold>) {
        if self.stop.is_cancelled() {
            return;
        }
        let cost = frame.len() + FRAME_OVERHEAD;
        // Keep room for small controls even through a burst of BASE replies.
        let limit = if matches!(frame.0, EVENT | HEADERS | BASE) {
            self.limit - self.control_reserve
        } else {
            self.limit
        };
        if let Ok(permit) = self.credit.take(limit, cost) {
            frame.2 = crate::held_bytes(frame.2, permit);
            if tx.try_send(Queued { frame, hold }).is_ok() {
                return;
            }
        }
        self.stop.cancel();
    }
}

struct Route {
    peer: u64,
    remote: u64,
    tenant: i64,
    attempt: u64,
    worker: Up,
    lane: Arc<Lane>,
    ended: Option<u64>,
    release: Option<u64>,
    first: Option<u64>,
    hold: Option<Hold>,
}

impl Route {
    fn abort(&self, id: u64) {
        let _ = self.worker.send((Frame::control(CANCEL, id, &[]), None));
        if self.ended.is_none() {
            // Unblock a waiting upload without providing a valid END.
            let _ = self.worker.send((Frame::control(END, id, &[1]), None));
        }
    }
}

#[derive(Default)]
struct Routes {
    counters: Arc<Counters>,
    sample: Sample,
    last_load: Option<tokio::time::Instant>,
    peers: HashMap<u64, Arc<Lane>>,
    current: Option<Up>,
    next: u64,
    by_remote: HashMap<(u64, u64), u64>,
    by_local: HashMap<u64, Route>,
}

// Count and log an upload the inner ends without success, decided by the
// bridge or by the worker.
// `who` is the upload's (attempt, tenant) from its OPEN.
fn failed(counters: &Counters, who: (u64, i64), lane: usize, stream: u64, reason: Reason) {
    counters.failures.add(reason);
    crate::reason::log_failure(&crate::reason::Failure {
        attempt: crate::reason::AttemptId(who.0),
        stream,
        lane: Some(lane),
        tenant: who.1,
        reason,
        detail: reason.as_str(),
    });
}

impl Routes {
    fn remove(&mut self, id: u64) {
        if let Some(r) = self.by_local.remove(&id) {
            self.by_remote.remove(&(r.peer, r.remote));
        }
    }
}

#[derive(Clone)]
pub(super) struct Bridge {
    pub volume: Volume,
    routes: Arc<Mutex<Routes>>,
    budget: Pool,
    memory: InnerMemory,
}

impl Bridge {
    pub(super) fn new(volume: Volume, counters: Arc<Counters>, memory: InnerMemory) -> Self {
        Self {
            volume,
            routes: Arc::new(Mutex::new(Routes {
                counters,
                ..Default::default()
            })),
            budget: Pool::default(),
            memory,
        }
    }

    pub(super) fn attach(
        &self,
        socket: UnixStream,
        notice: mpsc::Sender<Notice>,
        tasks: &mut tokio::task::JoinSet<io::Result<bool>>,
    ) -> Up {
        let (tx, rx) = mpsc::unbounded_channel();
        tasks.spawn(pump(
            socket,
            rx,
            self.routes.clone(),
            notice,
            tx.downgrade(),
        ));
        tx
    }

    pub(super) fn activate(&self, worker: Up, sample: Option<Sample>) {
        let mut routes = self.routes.lock().unwrap();
        if let Some(sample) = sample {
            routes.sample = sample;
        }
        routes.current = Some(worker);
        routes.last_load = Some(tokio::time::Instant::now());
    }

    pub(super) fn snapshot(&self) -> Live {
        let routes = self.routes.lock().unwrap();
        let mut live = Live {
            worker: routes.current.as_ref().is_some_and(|tx| !tx.is_closed())
                && routes
                    .last_load
                    .is_some_and(|at| at.elapsed() < crate::transport::DEAD),
            sample: routes.sample,
            streams: routes.by_local.len(),
            ipc: self.budget.used(),
            ..Default::default()
        };
        for peer in routes.peers.values() {
            if !peer.stop.is_cancelled() {
                live.lanes[peer.number] = true;
                live.queued[peer.number] = peer.credit.used();
            }
        }
        live
    }

    // The same FIFO carries policy changes and OPEN. Acquire byte credit
    // even for a local control so repeated HUP cannot grow the queue.
    pub(super) fn configure(&self, bytes: bytes::Bytes) -> io::Result<()> {
        let permit = self
            .budget
            .take(self.memory.ipc, bytes.len() + FRAME_OVERHEAD)
            .map_err(|_| invalid("worker IPC full"))?;
        let routes = self.routes.lock().unwrap();
        routes
            .current
            .as_ref()
            .ok_or_else(|| invalid("worker recovering"))?
            .send((Frame(ADMIT, 0, bytes), Some(permit)))
            .map_err(|_| invalid("worker stopped"))
    }

    pub(super) fn drain(&self) -> io::Result<Up> {
        // Serial with OPEN. The marker follows every admitted header, but
        // may precede its last BODY or END.
        let mut routes = self.routes.lock().unwrap();
        let old = routes
            .current
            .take()
            .ok_or_else(|| invalid("no current worker for handover"))?;
        old.send((Frame::control(HELLO, 0, &[]), None))
            .map_err(|_| invalid("worker drain channel closed"))?;
        // A reader count outside the worker range withdraws readiness
        // without changing the LOAD length or disturbing existing streams.
        for peer in routes.peers.values() {
            peer.deliver(&peer.control, Frame::control(LOAD, 0, &[255; 12]));
        }
        Ok(old)
    }

    pub fn lane_routes(self, data: Down, control: Down, number: usize) -> LaneRoutes {
        let lane = Arc::new(Lane {
            number,
            data,
            control,
            credit: Pool::default(),
            limit: self.memory.lane,
            control_reserve: self.memory.control,
            stop: CancellationToken::new(),
        });
        let peer = {
            let mut r = self.routes.lock().unwrap();
            r.next += 1;
            let id = r.next;
            r.peers.insert(id, lane.clone());
            id
        };
        LaneRoutes {
            peer,
            bridge: self,
            lane,
        }
    }
}

pub(super) struct LaneRoutes {
    peer: u64,
    bridge: Bridge,
    lane: Arc<Lane>,
}

impl Drop for LaneRoutes {
    fn drop(&mut self) {
        let mut routes = self.bridge.routes.lock().unwrap();
        routes.peers.remove(&self.peer);
        routes.by_local.retain(|&id, r| {
            if r.peer != self.peer {
                return true;
            }
            r.abort(id);
            false
        });
        routes.by_remote.retain(|&(peer, _), _| peer != self.peer);
    }
}

impl LaneRoutes {
    pub async fn run(self, mut input: BoxStream<'static, io::Result<Frame>>) -> io::Result<()> {
        loop {
            let frame = tokio::select! {
                biased;
                _ = self.lane.stop.cancelled() => return Err(invalid("WAN lane stopped")),
                frame = input.next() => frame,
            };
            let Some(frame) = frame else { return Ok(()) };
            let frame = frame?;
            ensure(
                frame.1 != 0 && frame.0 != HELLO,
                "unexpected WAN stream zero or HELLO",
            )?;
            self.receive(frame)?;
        }
    }

    fn receive(&self, frame: Frame) -> io::Result<()> {
        let id = frame.1;
        if let Some(code) = self.route(frame)? {
            self.lane
                .deliver(&self.lane.control, Frame(CLOSE, id, vec![code].into()));
        }
        Ok(())
    }

    // The CLOSE code for an upload the bridge ends here, if any.
    fn route(&self, Frame(tag, remote, bytes): Frame) -> io::Result<Option<u8>> {
        if tag == HELLO {
            return Ok(None);
        }
        ensure(
            matches!(tag, OPEN | BODY | END | CANCEL),
            "unexpected worker upload tag",
        )?;
        let key = (self.peer, remote);
        let mut routes = self.bridge.routes.lock().unwrap();
        let routes = &mut *routes;
        let lane = self.lane.number;
        let id = if tag == OPEN {
            ensure(
                !routes.by_remote.contains_key(&key),
                "duplicate WAN OPEN stream id",
            )?;
            ensure(bytes.len() >= 16, "truncated WAN OPEN prefix")?;
            let tenant = (&bytes[..]).get_i64_le();
            let attempt = (&bytes[8..]).get_u64_le();
            let refuse = |reason: Reason| {
                failed(&routes.counters, (attempt, tenant), lane, remote, reason);
                Ok(Some(reason.code()))
            };
            if routes.by_local.len() >= MAX_IN_FLIGHT {
                return refuse(Reason::InnerRoutes);
            }
            let Some(worker) = routes.current.clone() else {
                return refuse(Reason::InnerRecovering);
            };
            routes.next += 1;
            let id = routes.next;
            routes.by_remote.insert(key, id);
            routes.by_local.insert(
                id,
                Route {
                    peer: self.peer,
                    remote,
                    tenant,
                    attempt,
                    worker,
                    lane: self.lane.clone(),
                    ended: None,
                    release: None,
                    first: None,
                    hold: None,
                },
            );
            id
        } else if let Some(&id) = routes.by_remote.get(&key) {
            id
        } else {
            return Ok(None);
        };
        // Charge payloads through the socket write, including the frame header.
        let route = routes.by_local.get_mut(&id).unwrap();
        let size = if tag == BODY {
            crate::upload::charge(&bytes)
        } else {
            bytes.len()
        };
        let permit = match self
            .bridge
            .budget
            .take(self.bridge.memory.ipc, FRAME_OVERHEAD + size)
        {
            Ok(permit) => permit,
            Err(_) if tag == CANCEL => {
                route.abort(id);
                routes.remove(id);
                // The worker's terminal reply can no longer reach outer.
                return Ok(Some(CANCELLED));
            }
            Err(full) => {
                if tag != OPEN {
                    route.abort(id);
                }
                let reason = Reason::InnerIpc.or_oversize(&full);
                failed(
                    &routes.counters,
                    (route.attempt, route.tenant),
                    lane,
                    remote,
                    reason,
                );
                routes.remove(id);
                return Ok(Some(reason.code()));
            }
        };
        if tag == END {
            route.ended = Some(super::status::micros());
        }
        route
            .worker
            .send((Frame(tag, id, bytes), Some(permit)))
            .map_err(|_| invalid("worker upload channel closed"))?;
        Ok(None)
    }
}

pub(super) async fn send(
    socket: &mut (impl tokio::io::AsyncWrite + Unpin),
    frame: Frame,
) -> io::Result<()> {
    let mut buf = Vec::with_capacity(frame.2.len() + 20);
    frame.write(&mut buf);
    socket.write_all(&buf).await
}

pub(super) enum Notice {
    Aborted,
    Ready(Box<Sample>),
    Released,
}

async fn pump(
    socket: UnixStream,
    mut rx: mpsc::UnboundedReceiver<(Frame, Option<Charge>)>,
    routes: Arc<Mutex<Routes>>,
    notice: mpsc::Sender<Notice>,
    source: mpsc::WeakUnboundedSender<(Frame, Option<Charge>)>,
) -> io::Result<bool> {
    let (mut read, mut write) = socket.into_split();
    let outgoing = async {
        while let Some((frame, _budget)) = rx.recv().await {
            send(&mut write, frame).await?;
        }
        write.shutdown().await?;
        Ok(false)
    };
    let incoming = async {
        let mut input = Frames::default();
        let counters = routes.lock().unwrap().counters.clone();
        let mut previous = Sample::default();
        while let Some(Frame(tag, id, bytes)) = input.read(&mut read).await? {
            if id == 0 {
                let event = match tag {
                    ADMIT => {
                        let mut sample = Sample::decode(&bytes)?;
                        counters.merge(&mut previous, sample);
                        let mut r = routes.lock().unwrap();
                        if let Some(worker) = source.upgrade()
                            && r.current
                                .as_ref()
                                .is_some_and(|up| up.same_channel(&worker))
                        {
                            sample.store = sample.store.or(r.sample.store);
                            r.sample = sample;
                        }
                        continue;
                    }
                    LOAD => {
                        let mut routes = routes.lock().unwrap();
                        // Ignore the draining generation. Its final stats
                        // must never overwrite the new writer's LOAD.
                        if let Some(worker) = source.upgrade()
                            && routes
                                .current
                                .as_ref()
                                .is_some_and(|up| up.same_channel(&worker))
                        {
                            routes.last_load = Some(tokio::time::Instant::now());
                            for peer in routes.peers.values() {
                                peer.deliver(&peer.control, Frame(LOAD, 0, bytes.clone()));
                            }
                        }
                        continue;
                    }
                    HELLO => Notice::Aborted,
                    MISS => return Ok(true),
                    READY => {
                        let sample = Sample::decode(&bytes)?;
                        counters.merge(&mut previous, sample);
                        Notice::Ready(Box::new(sample))
                    }
                    CLOSE => Notice::Released,
                    _ => return Err(invalid("unknown worker notice tag")),
                };
                notice
                    .send(event)
                    .await
                    .map_err(|_| invalid("worker notice channel closed"))?;
                continue;
            }
            counters.record(tag, &bytes);
            let mut routes = routes.lock().unwrap();
            // The worker names its failures in CLOSE; count them here,
            // where the route still knows the attempt.
            if let (CLOSE, &[code]) = (tag, &bytes[..])
                && code != OK
                && code != CANCELLED
            {
                let reason = Reason::from_code(code)?;
                ensure(
                    reason.hop() == crate::reason::Hop::Inner,
                    "worker CLOSE with a reason it does not decide",
                )?;
                let (who, lane, remote) = routes.by_local.get(&id).map_or(((0, 0), 0, id), |r| {
                    ((r.attempt, r.tenant), r.lane.number, r.remote)
                });
                failed(&counters, who, lane, remote, reason);
            }
            let Some(r) = routes.by_local.get_mut(&id) else {
                continue;
            };
            // READY is priority traffic. The first body byte marker on
            // the data FIFO can arrive before it, so join in either order.
            let mut bytes = bytes;
            if matches!(tag, READY | ADMIT) {
                let at = u64::from_le_bytes(
                    bytes
                        .as_ref()
                        .try_into()
                        .map_err(|_| invalid("invalid worker timestamp"))?,
                );
                if tag == READY {
                    if let Some(end) = r.ended {
                        counters.rebuild.observe(at.saturating_sub(end));
                    }
                    r.release = Some(at);
                } else {
                    r.first = Some(at);
                    let age = super::status::micros().saturating_sub(at);
                    r.hold = Some(Hold::new(
                        tokio::time::Instant::now() - std::time::Duration::from_micros(age),
                        &counters.hold,
                    ));
                }
                if let (Some(start), Some(first)) = (r.release, r.first)
                    && first >= start
                {
                    counters.upstream.observe(first - start);
                }
                if tag == ADMIT {
                    continue;
                }
                bytes = bytes::Bytes::new();
            }
            let hold = if tag == EVENT { r.hold.take() } else { None };
            let tx = if matches!(tag, BASE | MISS | READY | STORED | GRANT) {
                &r.lane.control
            } else {
                &r.lane.data
            };
            r.lane.deliver_timed(tx, Frame(tag, r.remote, bytes), hold);
            if matches!(tag, BASE | MISS | CLOSE) {
                routes.remove(id);
            }
        }
        Err(invalid("worker socket closed"))
    };
    tokio::select! {biased;r=outgoing=>r,r=incoming=>r}
}

#[cfg(test)]
mod tests;
