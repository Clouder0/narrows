//! A WAN POST outlives deployments and carries many multiplexed calls.
//! Keep TLS, h2 and zstd in the parent. Route each OPEN to exactly one
//! generation over a private socketpair, including its later END/CANCEL.
//! Only the worker processes have the journal open or connect to a GPU.
use super::*;
use crate::store::Store;
use std::{
    collections::HashMap,
    os::fd::OwnedFd,
    path::PathBuf,
    process::{Command, Stdio},
    sync::Mutex,
};
use tokio::{
    io::{AsyncReadExt, AsyncWriteExt},
    net::UnixStream,
    signal::unix::{SignalKind, signal},
    sync::OwnedSemaphorePermit,
    task::JoinSet,
};
use tokio_util::sync::CancellationToken;

type Up = mpsc::UnboundedSender<(Frame, Option<OwnedSemaphorePermit>)>;
type Down = mpsc::Sender<Frame>;

const LANE_BYTES: usize = 32 << 20;
const FRAME_OVERHEAD: usize = 128;
// Keep room for small controls even through a burst of large BASE replies.
const CONTROL_RESERVE: usize = 1 << 20;

pub(super) fn wan_queues() -> (Down, Down, Downstream) {
    // Each queued frame pays at least FRAME_OVERHEAD. Even a burst of
    // tiny events must hit the byte budget before it runs out of slots.
    let slots = LANE_BYTES / FRAME_OVERHEAD;
    let (data_tx, data) = mpsc::channel(slots);
    let (control_tx, control) = mpsc::channel(slots);
    (data_tx, control_tx, Downstream { control, data })
}

struct Lane {
    data: Down,
    control: Down,
    credit: Arc<Semaphore>,
    stop: CancellationToken,
}

impl Lane {
    // Never wait for WAN capacity on a worker's shared read loop. After
    // losing a frame, nothing (especially CLOSE) may overtake that gap.
    fn deliver(&self, tx: &Down, mut frame: Frame) {
        if self.stop.is_cancelled() {
            return;
        }
        let cost = frame.len() + FRAME_OVERHEAD;
        if let Ok(permit) = self.credit.clone().try_acquire_many_owned(cost as u32)
            && (!matches!(frame.0, EVENT | HEADERS | BASE)
                || self.credit.available_permits() >= CONTROL_RESERVE)
        {
            frame.2 = crate::held_bytes(frame.2, permit);
            if tx.try_send(frame).is_ok() {
                return;
            }
        }
        self.stop.cancel();
    }
}

struct Route {
    peer: u64,
    remote: u64,
    worker: Up,
    lane: Arc<Lane>,
    ended: bool,
}

impl Route {
    fn abort(&self, id: u64) {
        let _ = self.worker.send((Frame::control(CANCEL, id, &[]), None));
        if !self.ended {
            // Unblock a waiting upload without providing a valid END.
            let _ = self.worker.send((Frame::control(END, id, &[1]), None));
        }
    }
}

#[derive(Default)]
struct Routes {
    peers: HashMap<u64, Arc<Lane>>,
    current: Option<Up>,
    next: u64,
    by_remote: HashMap<(u64, u64), u64>,
    by_local: HashMap<u64, Route>,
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
    budget: Arc<Semaphore>,
}

impl Bridge {
    pub fn session(self, data: Down, control: Down) -> Session {
        let lane = Arc::new(Lane {
            data,
            control,
            credit: Arc::new(Semaphore::new(LANE_BYTES)),
            stop: CancellationToken::new(),
        });
        let peer = {
            let mut r = self.routes.lock().unwrap();
            r.next += 1;
            let id = r.next;
            r.peers.insert(id, lane.clone());
            id
        };
        Session {
            peer,
            bridge: self,
            lane,
        }
    }
}

pub(super) struct Session {
    peer: u64,
    bridge: Bridge,
    lane: Arc<Lane>,
}

impl Drop for Session {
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

impl Session {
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
        let id = if tag == OPEN {
            ensure(
                !routes.by_remote.contains_key(&key),
                "duplicate WAN OPEN stream id",
            )?;
            if routes.by_local.len() >= MAX_IN_FLIGHT {
                return Ok(Some(FULL));
            }
            routes.next += 1;
            let id = routes.next;
            let Some(worker) = routes.current.clone() else {
                return Ok(Some(RECOVERING));
            };
            routes.by_remote.insert(key, id);
            routes.by_local.insert(
                id,
                Route {
                    peer: self.peer,
                    remote,
                    worker,
                    lane: self.lane.clone(),
                    ended: false,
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
        let Ok(permit) = self
            .bridge
            .budget
            .clone()
            .try_acquire_many_owned((128 + size) as u32)
        else {
            if tag == CANCEL {
                route.abort(id);
                routes.remove(id);
                // The worker's terminal reply can no longer reach outer.
                return Ok(Some(FAILED));
            }
            if tag != OPEN {
                route.abort(id);
            }
            routes.remove(id);
            return Ok(Some(FULL));
        };
        if tag == END {
            route.ended = true;
        }
        route
            .worker
            .send((Frame(tag, id, bytes), Some(permit)))
            .map_err(|_| invalid("worker upload channel closed"))?;
        Ok(None)
    }
}

async fn send(socket: &mut (impl tokio::io::AsyncWrite + Unpin), frame: Frame) -> io::Result<()> {
    let mut buf = Vec::with_capacity(frame.2.len() + 20);
    frame.write(&mut buf);
    socket.write_all(&buf).await
}

pub async fn inner_worker(root: PathBuf, targets: Vec<SocketAddr>) -> io::Result<()> {
    let fd = rustix::io::dup(std::io::stdin())?;
    let socket = std::os::unix::net::UnixStream::from(fd);
    socket.set_nonblocking(true)?;
    worker(UnixStream::from_std(socket)?, root, targets).await
}

async fn dispatch(
    receiver: &mut Receiver,
    read: &mut (impl tokio::io::AsyncRead + Unpin),
    inner: &Inner,
    drain: mpsc::Sender<()>,
) -> io::Result<()> {
    let mut input = Frames::default();
    let mut deadline = None;
    loop {
        let next = if let Some(at) = deadline {
            tokio::select! {
                biased;
                _=tokio::time::sleep_until(at)=>{
                    receiver.abort_uploads();
                    deadline=None;
                    continue;
                }
                next=input.read(read)=>next?,
            }
        } else {
            input.read(read).await?
        };
        let Some(frame) = next else { return Ok(()) };
        if frame.0 == HELLO {
            deadline = Some(Instant::now() + Duration::from_secs(5));
            drain
                .try_send(())
                .map_err(|_| invalid("worker drain notification failed"))?;
        } else {
            if frame.0 == OPEN {
                ensure(!inner.writes.is_closed(), "OPEN while worker draining")?;
                // A failed checkpoint resumed admission on the old writer.
                deadline = None;
            }
            receiver.receive(frame).await?;
        }
    }
}

async fn worker(mut socket: UnixStream, root: PathBuf, targets: Vec<SocketAddr>) -> io::Result<()> {
    socket.write_u8(VERSION).await?;
    match socket.read_u8().await? {
        0 => return Ok(()), // handover aborted, previous worker kept the lock
        1 => {}
        _ => return Err(invalid("invalid worker acquisition command")),
    }
    let store = tokio::task::spawn_blocking(move || Store::discover(&root)).await??;
    socket.write_all(&store.volume).await?;
    let mut inner = Inner::with_store(targets, store);
    if let Ok(ms) = std::env::var("ORIGIN_UPSTREAM_WRITE_MS") {
        inner.set_remote_write(&ms)?;
    }
    let inner = Arc::new(inner);
    let (data_tx, data) = mpsc::channel(2048);
    let (control_tx, control) = mpsc::channel(2 * MAX_IN_FLIGHT);
    let mut receiver = Receiver::new(inner.clone(), data_tx, control_tx.clone());
    let load = receiver.load_reports(control_tx.clone());
    let mut output = Downstream { control, data };
    let (mut read, mut write) = socket.split();
    let (drain, mut draining) = mpsc::channel(1);
    let incoming = dispatch(&mut receiver, &mut read, &inner, drain);
    let outgoing = async {
        // Drain only frames already queued. No second timer before the
        // parent's 2 ms batch. Bound the extra copy to one batch + one frame.
        let mut buf = Vec::with_capacity(RESPONSE_BATCH);
        while let Some(frame) = output.next().await {
            buf.clear();
            frame.write(&mut buf);
            while buf.len() < RESPONSE_BATCH {
                let Ok(ready) = output
                    .control
                    .try_recv()
                    .or_else(|_| output.data.try_recv())
                else {
                    break;
                };
                ready.write(&mut buf);
            }
            write.write_all(&buf).await?;
        }
        Ok(())
    };
    let state = inner.clone();
    let maintenance = async {
        let state = inner.clone();
        tokio::task::spawn_blocking(move || state.store.recover()).await??;
        inner
            .ready
            .store(true, std::sync::atomic::Ordering::Release);
        control_tx
            .send(Frame::control(READY, 0, &[]))
            .await
            .map_err(|_| invalid("worker READY channel closed"))?;
        loop {
            maintain(&inner, &mut draining).await?;
            let writer = inner.clone();
            if tokio::task::spawn_blocking(move || writer.store.release())
                .await?
                .is_ok()
            {
                break;
            }
            // Failed to make a durable checkpoint. Keep serving from
            // the same writer and lock. Never undo clock invalidation.
            inner.store.clock()?;
            inner.writes.reopen();
            control_tx
                .send(Frame::control(HELLO, 0, &[]))
                .await
                .map_err(|_| invalid("worker abort notice channel closed"))?;
        }
        control_tx
            .send(Frame::control(CLOSE, 0, &[]))
            .await
            .map_err(|_| invalid("worker release notice channel closed"))?;
        std::future::pending::<io::Result<()>>().await
    };
    tokio::pin!(outgoing, incoming);
    tokio::select! {
        r=&mut incoming=>r,r=&mut outgoing=>r,
        _=load=>Err(invalid("worker LOAD reporter stopped")),
        r=maintenance=>{
            if r.is_err() && state.store.invalidated() {
                // Invalidation has fenced all writers and released the lock.
                // Force fresh WAN HELLOs with the replacement UUID.
                control_tx.send(Frame::control(MISS,0,&[])).await.map_err(|_|invalid("worker invalidation channel closed"))?;
                tokio::select!{r=outgoing=>r, r=incoming=>r}
            } else {r}
        }
    }
}

async fn maintain(inner: &Arc<Inner>, draining: &mut mpsc::Receiver<()>) -> io::Result<()> {
    let mut tick = tokio::time::interval(Duration::from_secs(1));
    tick.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Skip);
    let mut due = Instant::now() + Duration::from_secs(60);
    // A slow or abandoned upload must not suspend expiry or clock checks.
    let finished = async {
        draining.recv().await;
        inner.writes.close();
        inner.writes.wait().await;
    };
    tokio::pin!(finished);
    loop {
        tokio::select! {
            _=&mut finished=>return Ok(()),
            _=tick.tick()=>{}
        }
        let state = inner.clone();
        let checkpoint = Instant::now() >= due;
        if checkpoint {
            due = Instant::now() + Duration::from_secs(60);
        }
        tokio::task::spawn_blocking(move || {
            state.store.clock()?;
            if (checkpoint || state.store.full()) && state.store.checkpoint().is_err() {
                // A failed checkpoint keeps its victims until a durable
                // successor. Continue forwarding as on other write errors.
                state.store.clock()?;
                link_log!("checkpoint failed");
            }
            Ok::<_, io::Error>(())
        })
        .await??;
    }
}

pub async fn run_inner(
    addr: SocketAddr,
    targets: Vec<SocketAddr>,
    tls: Option<(Tls, String)>,
    config: Compression,
    root: PathBuf,
) -> io::Result<()> {
    serve(addr, targets, tls, config, root, true).await
}

struct Launch {
    root: PathBuf,
    targets: Vec<SocketAddr>,
    process: bool,
}

impl Launch {
    async fn start(&self) -> io::Result<UnixStream> {
        let (mut socket, other) = UnixStream::pair()?;
        if self.process {
            let fd: OwnedFd = other.into_std()?.into();
            let mut child = Command::new(
                std::env::args_os()
                    .next()
                    .ok_or_else(|| invalid("missing worker executable name"))?,
            )
            .arg("--worker")
            .arg(&self.root)
            .args(self.targets.iter().map(ToString::to_string))
            .stdin(Stdio::from(fd))
            .spawn()?;
            std::thread::spawn(move || {
                let _ = child.wait();
            });
        } else {
            tokio::spawn(worker(other, self.root.clone(), self.targets.clone()));
        }
        ensure(
            timeout(CONNECT, socket.read_u8()).await?? == VERSION,
            "worker protocol version mismatch",
        )?;
        Ok(socket)
    }
}

enum Notice {
    Aborted,
    Ready,
    Released,
}

async fn relay(
    socket: UnixStream,
    mut rx: mpsc::UnboundedReceiver<(Frame, Option<OwnedSemaphorePermit>)>,
    routes: Arc<Mutex<Routes>>,
    notice: mpsc::Sender<Notice>,
    source: mpsc::WeakUnboundedSender<(Frame, Option<OwnedSemaphorePermit>)>,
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
        while let Some(Frame(tag, id, bytes)) = input.read(&mut read).await? {
            if id == 0 {
                let event = match tag {
                    LOAD => {
                        let routes = routes.lock().unwrap();
                        // Ignore the draining generation. Its final stats
                        // must never overwrite the new writer's LOAD.
                        if let Some(worker) = source.upgrade()
                            && routes
                                .current
                                .as_ref()
                                .is_some_and(|up| up.same_channel(&worker))
                        {
                            for peer in routes.peers.values() {
                                peer.deliver(&peer.control, Frame(LOAD, 0, bytes.clone()));
                            }
                        }
                        continue;
                    }
                    HELLO => Notice::Aborted,
                    MISS => return Ok(true),
                    READY => Notice::Ready,
                    CLOSE => Notice::Released,
                    _ => return Err(invalid("unknown worker notice tag")),
                };
                notice
                    .send(event)
                    .await
                    .map_err(|_| invalid("worker notice channel closed"))?;
                continue;
            }
            let mut routes = routes.lock().unwrap();
            let Some(r) = routes.by_local.get(&id) else {
                continue;
            };
            let tx = if matches!(tag, BASE | MISS | READY | STORED) {
                &r.lane.control
            } else {
                &r.lane.data
            };
            r.lane.deliver(tx, Frame(tag, r.remote, bytes));
            if matches!(tag, BASE | MISS | CLOSE) {
                routes.remove(id);
            }
        }
        Err(invalid("worker socket closed"))
    };
    tokio::select! {biased;r=outgoing=>r,r=incoming=>r}
}

async fn acquire(socket: &mut UnixStream) -> io::Result<Volume> {
    socket.write_u8(1).await?;
    let mut volume = [0; 16];
    socket.read_exact(&mut volume).await?;
    Ok(volume)
}

pub(super) async fn serve(
    addr: SocketAddr,
    targets: Vec<SocketAddr>,
    tls: Option<(Tls, String)>,
    config: Compression,
    root: PathBuf,
    process: bool,
) -> io::Result<()> {
    check_wan(addr, tls.is_some())?;
    if targets.is_empty() {
        link_log!("empty allowlist, authenticated relay may select any upstream");
    }
    let tls = match tls {
        Some((tls, name)) => Some((
            tls.client()?,
            ServerName::try_from(name).map_err(|_| invalid("invalid WAN TLS name"))?,
        )),
        None => None,
    };
    let start = Launch {
        targets,
        root,
        process,
    };
    let mut hup = if process {
        Some(signal(SignalKind::hangup())?)
    } else {
        None
    };
    loop {
        let mut socket = start.start().await?;
        let volume = acquire(&mut socket).await?;
        let (tx, rx) = mpsc::unbounded_channel();
        let routes = Arc::new(Mutex::new(Routes::default()));
        let bridge = Bridge {
            volume,
            routes: routes.clone(),
            budget: Arc::new(Semaphore::new(32 << 20)),
        };
        let (notice, mut events) = mpsc::channel(4);
        let mut tasks = JoinSet::new();
        tasks.spawn(relay(
            socket,
            rx,
            routes.clone(),
            notice.clone(),
            tx.downgrade(),
        ));
        let mut pending = None;
        let mut waiting = Some(tx);
        let mut since = Instant::now();
        // Owned by the parent across worker swaps, including while acquire
        // waits for a new worker. A volume change drops both dialers.
        let mut lanes = JoinSet::new();
        for lane in 0..2 {
            lanes.spawn(dial(addr, tls.clone(), config, bridge.clone(), lane));
        }
        loop {
            tokio::select! {
                _=lanes.join_next()=>return Err(invalid("WAN lane task stopped")),
                Some(done)=tasks.join_next()=>{if done?? {break;}link_log!("drained");}
                _=async{hup.as_mut().unwrap().recv().await},if process && waiting.is_none() && pending.is_none() && tasks.len()==1=>{
                    let socket=match start.start().await {
                        Ok(s)=>s,
                        Err(_)=>{link_log!("replacement failed to start");continue;}
                    };
                    let mut r=routes.lock().unwrap();
                    since=Instant::now();
                    // Serial with OPEN. The marker follows every admitted
                    // upload header, but may precede its last BODY or END.
                    let old=r.current.take().ok_or_else(|| invalid("no current worker for handover"))?;
                    old.send((Frame::control(HELLO,0,&[]),None)).map_err(|_|invalid("worker drain channel closed"))?;
                    pending=Some((old,socket));
                    link_log!("switching");
                }
                event=events.recv()=>match event.ok_or_else(|| invalid("handover event channel closed"))? {
                    Notice::Aborted=>{
                        let (old,mut socket)=pending.take().ok_or_else(|| invalid("abort without pending handover"))?;
                        routes.lock().unwrap().current=Some(old);
                        let _=socket.write_u8(0).await;
                        link_log!("handover aborted, checkpoint failed");
                    }
                    Notice::Ready=>{
                        routes.lock().unwrap().current=waiting.take();
                        link_log!("ready in {} us",since.elapsed().as_micros());
                    }
                    Notice::Released=>{
                        let (_old,mut socket)=pending.take().ok_or_else(|| invalid("release without pending handover"))?;
                        let (tx,rx)=mpsc::unbounded_channel();
                        waiting=Some(tx);
                        if acquire(&mut socket).await?!=volume {break;}
                        tasks.spawn(relay(socket,rx,routes.clone(),notice.clone(),waiting.as_ref().unwrap().downgrade()));
                    }
                }
            }
        }
    }
}

#[cfg(test)]
mod tests;
