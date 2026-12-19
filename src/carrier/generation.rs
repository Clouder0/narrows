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
    let (tx, data) = mpsc::channel(slots);
    let (priority, control) = mpsc::channel(slots);
    (tx, priority, Downstream { control, data })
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
            frame.2 = charged(frame.2, permit);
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
                _ = self.lane.stop.cancelled() => return Err(invalid()),
                frame = input.next() => frame,
            };
            let Some(frame) = frame else { return Ok(()) };
            let frame = frame?;
            ensure(frame.1 != 0 && frame.0 != HELLO)?;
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
        ensure(matches!(tag, OPEN | BODY | END | CANCEL))?;
        let key = (self.peer, remote);
        let mut routes = self.bridge.routes.lock().unwrap();
        let id = if tag == OPEN {
            ensure(!routes.by_remote.contains_key(&key))?;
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
            .map_err(|_| invalid())?;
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
            drain.try_send(()).map_err(|_| invalid())?;
        } else {
            if frame.0 == OPEN {
                ensure(!inner.writes.is_closed())?;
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
        _ => return Err(invalid()),
    }
    let store = tokio::task::spawn_blocking(move || Store::discover(&root)).await??;
    socket.write_all(&store.volume).await?;
    let mut inner = Inner::with_store(targets, store);
    if let Ok(ms) = std::env::var("ORIGIN_UPSTREAM_WRITE_MS") {
        inner.set_remote_write(&ms)?;
    }
    let inner = Arc::new(inner);
    let (tx, data) = mpsc::channel(2048);
    let (priority, control) = mpsc::channel(2 * MAX_IN_FLIGHT);
    let mut receiver = Receiver::new(inner.clone(), tx, priority.clone());
    let load = receiver.load_reports(priority.clone());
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
        priority
            .send(Frame::control(READY, 0, &[]))
            .await
            .map_err(|_| invalid())?;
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
            priority
                .send(Frame::control(HELLO, 0, &[]))
                .await
                .map_err(|_| invalid())?;
        }
        priority
            .send(Frame::control(CLOSE, 0, &[]))
            .await
            .map_err(|_| invalid())?;
        std::future::pending::<io::Result<()>>().await
    };
    tokio::pin!(outgoing, incoming);
    tokio::select! {
        r=&mut incoming=>r,r=&mut outgoing=>r,
        _=load=>Err(invalid()),
        r=maintenance=>{
            if r.is_err() && state.store.invalidated() {
                // Invalidation has fenced all writers and released the lock.
                // Force fresh WAN HELLOs with the replacement UUID.
                priority.send(Frame::control(MISS,0,&[])).await.map_err(|_|invalid())?;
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
                eprintln!("origin-link: checkpoint failed");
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
            let mut child = Command::new(std::env::args_os().next().ok_or_else(invalid)?)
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
        ensure(timeout(CONNECT, socket.read_u8()).await?? == VERSION)?;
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
                    _ => return Err(invalid()),
                };
                notice.send(event).await.map_err(|_| invalid())?;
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
        Err(invalid())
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
        eprintln!("origin-link: empty allowlist, authenticated relay may select any upstream");
    }
    let tls = match tls {
        Some((tls, name)) => Some((
            tls.client()?,
            ServerName::try_from(name).map_err(|_| invalid())?,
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
                _=lanes.join_next()=>return Err(invalid()),
                Some(done)=tasks.join_next()=>{if done?? {break;}eprintln!("origin-link: drained");}
                _=async{hup.as_mut().unwrap().recv().await},if process && waiting.is_none() && pending.is_none() && tasks.len()==1=>{
                    let socket=match start.start().await {
                        Ok(s)=>s,
                        Err(_)=>{eprintln!("origin-link: replacement failed to start");continue;}
                    };
                    let mut r=routes.lock().unwrap();
                    since=Instant::now();
                    // Serial with OPEN. The marker follows every admitted
                    // upload header, but may precede its last BODY or END.
                    let old=r.current.take().ok_or_else(invalid)?;
                    old.send((Frame::control(HELLO,0,&[]),None)).map_err(|_|invalid())?;
                    pending=Some((old,socket));
                    eprintln!("origin-link: switching");
                }
                event=events.recv()=>match event.ok_or_else(invalid)? {
                    Notice::Aborted=>{
                        let (old,mut socket)=pending.take().ok_or_else(invalid)?;
                        routes.lock().unwrap().current=Some(old);
                        let _=socket.write_u8(0).await;
                        eprintln!("origin-link: handover aborted, checkpoint failed");
                    }
                    Notice::Ready=>{
                        routes.lock().unwrap().current=waiting.take();
                        eprintln!("origin-link: ready in {} us",since.elapsed().as_micros());
                    }
                    Notice::Released=>{
                        let (_old,mut socket)=pending.take().ok_or_else(invalid)?;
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
mod tests {
    use super::*;
    #[tokio::test(start_paused = true)]
    async fn inner_redials_silent_peer_with_bounded_backoff() {
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let bridge = Bridge {
            volume: [1; 16],
            routes: Default::default(),
            budget: Arc::new(Semaphore::new(1 << 20)),
        };
        let task = tokio::spawn(dial(
            listener.local_addr().unwrap(),
            None,
            Compression::default(),
            bridge,
            1,
        ));
        let mut peer = listener.accept().await.unwrap();
        for ms in [100, 200, 400, 800, 1600, 2000, 2000] {
            // The peer accepts TCP but never sends an h2 preface.
            let start = Instant::now();
            let next = listener.accept().await.unwrap();
            assert_eq!(start.elapsed(), DEAD + Duration::from_millis(ms));
            drop(peer);
            peer = next;
        }
        task.abort();
    }

    #[tokio::test]
    async fn cancel_at_bridge_capacity_still_terminates_both_routes() {
        let (worker, mut frames) = mpsc::unbounded_channel();
        let bridge = Bridge {
            volume: [1; 16],
            routes: Default::default(),
            budget: Arc::new(Semaphore::new(128)),
        };
        bridge.routes.lock().unwrap().current = Some(worker);
        let (tx, mut replies) = mpsc::channel(2);
        let session = bridge.session(tx.clone(), tx);
        session.receive(Frame::control(OPEN, 3, &[])).unwrap();
        session.receive(Frame::control(CANCEL, 3, &[])).unwrap();
        for tag in [OPEN, CANCEL, END] {
            assert_eq!(frames.try_recv().unwrap().0.0, tag);
        }
        let Frame(tag, id, code) = replies.try_recv().unwrap();
        assert_eq!((tag, id, code.as_ref()), (CLOSE, 3, &[FAILED][..]));
    }

    #[tokio::test(start_paused = true)]
    async fn only_current_worker_load_reaches_both_wan_sessions() {
        let (mut worker, socket) = UnixStream::pair().unwrap();
        let (tx, rx) = mpsc::unbounded_channel();
        let routes = Arc::new(Mutex::new(Routes {
            current: Some(tx.clone()),
            next: 0,
            peers: HashMap::new(),
            by_remote: HashMap::new(),
            by_local: HashMap::new(),
        }));
        let (notice, mut markers) = mpsc::channel(1);
        let bridge = Bridge {
            volume: [1; 16],
            routes: routes.clone(),
            budget: Arc::new(Semaphore::new(1 << 20)),
        };
        let (a, mut a_rx) = mpsc::channel(2);
        let (b, mut b_rx) = mpsc::channel(2);
        let _a = bridge.clone().session(a.clone(), a);
        let _b = bridge.session(b.clone(), b);
        let task = tokio::spawn(relay(socket, rx, routes.clone(), notice, tx.downgrade()));
        send(&mut worker, Frame::control(LOAD, 0, &[1; 12]))
            .await
            .unwrap();
        for peer in [&mut a_rx, &mut b_rx] {
            let Frame(tag, id, payload) = peer.recv().await.unwrap();
            assert_eq!((tag, id, payload.as_ref()), (LOAD, 0, &[1; 12][..]));
        }
        let (replacement, _new) = mpsc::unbounded_channel();
        routes.lock().unwrap().current = Some(replacement);
        send(&mut worker, Frame::control(LOAD, 0, &[2; 12]))
            .await
            .unwrap();
        send(&mut worker, Frame::control(CLOSE, 0, &[]))
            .await
            .unwrap();
        assert!(matches!(markers.recv().await, Some(Notice::Released)));
        assert!(a_rx.try_recv().is_err() && b_rx.try_recv().is_err());
        task.abort();
    }

    #[tokio::test(start_paused = true)]
    async fn small_event_burst_fits_the_lane_byte_budget() {
        let (data, control, mut output) = wan_queues();
        let bridge = Bridge {
            volume: [1; 16],
            routes: Default::default(),
            budget: Arc::new(Semaphore::new(1 << 20)),
        };
        let session = bridge.session(data, control);
        let lane = &session.lane;
        // Hold the WAN consumer until the whole burst has arrived.
        for seq in 0..4096 {
            let mut payload = vec![];
            varint(seq, &mut payload);
            payload.resize(128, 0);
            lane.deliver(&lane.data, Frame(EVENT, 1, payload.into()));
        }
        lane.deliver(&lane.control, Frame::control(READY, 2, &[]));
        assert!(!lane.stop.is_cancelled());
        assert_eq!(output.data.len(), 4096);
        assert_eq!(output.next().await.unwrap().0, READY);
        for seq in 0..4096 {
            let Frame(tag, id, bytes) = output.next().await.unwrap();
            assert_eq!((tag, id), (EVENT, 1));
            assert_eq!(number(&mut &bytes[..]).unwrap(), Some(seq));
        }
        assert_eq!(lane.credit.available_permits(), LANE_BYTES);
    }

    #[tokio::test(start_paused = true)]
    async fn slow_lane_exhausts_bytes() {
        slow_lane(8).await;
    }

    #[tokio::test(start_paused = true)]
    async fn slow_lane_exhausts_slots() {
        slow_lane(2).await;
    }

    async fn slow_lane(slots: usize) {
        let (mut worker, socket) = UnixStream::pair().unwrap();
        let (tx, rx) = mpsc::unbounded_channel();
        let routes = Arc::new(Mutex::new(Routes {
            current: Some(tx.clone()),
            ..Default::default()
        }));
        let (notice, mut markers) = mpsc::channel(2);
        let bridge = Bridge {
            volume: [1; 16],
            routes: routes.clone(),
            budget: Arc::new(Semaphore::new(1 << 20)),
        };
        let task = tokio::spawn(relay(socket, rx, routes.clone(), notice, tx.downgrade()));
        drop(tx);
        let (data, mut stalled) = mpsc::channel(slots);
        let (control, mut priority) = mpsc::channel(4);
        let a = bridge.clone().session(data, control);
        let (data, mut healthy) = mpsc::channel(4);
        let (control, mut load) = mpsc::channel(2);
        let b = bridge.session(data, control);
        let mut frames = Frames::default();
        for session in [&a, &b] {
            session.receive(Frame::control(OPEN, 7, &[])).unwrap();
        }
        let first = frames.read(&mut worker).await.unwrap().unwrap().1;
        let second = frames.read(&mut worker).await.unwrap().unwrap().1;
        a.receive(Frame::control(END, 7, &[])).unwrap();
        assert_eq!(frames.read(&mut worker).await.unwrap().unwrap().0, END);
        let credit = a.lane.credit.clone();
        let cost = Frame::control(EVENT, 7, &[1]).len() + 128;
        let held = if slots > 2 {
            // Exhaust byte credit with slots to spare.
            Some(
                credit
                    .try_acquire_many((LANE_BYTES - CONTROL_RESERVE - 2 * cost) as u32)
                    .unwrap(),
            )
        } else {
            None
        };
        let slow = tokio::spawn(a.run(futures_util::stream::pending().boxed()));

        // Fill A's data queue exactly. A control must still fit.
        for tag in [HEADERS, EVENT, READY] {
            send(&mut worker, Frame::control(tag, first, &[1]))
                .await
                .unwrap();
        }
        let ready = priority.recv().await.unwrap();
        assert_eq!(ready.0, READY);
        if held.is_some() {
            assert_eq!(credit.available_permits(), CONTROL_RESERVE - cost);
        }
        drop(ready);
        assert_eq!(stalled.len(), 2);
        assert!(!slow.is_finished());
        send(&mut worker, Frame::control(EVENT, first, &[2]))
            .await
            .unwrap();
        send(&mut worker, Frame::control(LOAD, 0, &[3; 12]))
            .await
            .unwrap();
        send(&mut worker, Frame::control(CLOSE, 0, &[]))
            .await
            .unwrap();
        assert!(matches!(
            timeout(DEAD, markers.recv()).await,
            Ok(Some(Notice::Released))
        ));
        assert!(timeout(DEAD, slow).await.unwrap().unwrap().is_err());
        assert_eq!(load.recv().await.unwrap().2.as_ref(), &[3; 12]);
        assert!(priority.try_recv().is_err());
        assert_eq!(stalled.try_recv().unwrap().0, HEADERS);
        assert_eq!(stalled.try_recv().unwrap().0, EVENT);
        assert!(stalled.try_recv().is_err());
        drop(held);
        assert_eq!(credit.available_permits(), LANE_BYTES);
        {
            let r = routes.lock().unwrap();
            assert_eq!(r.peers.len(), 1);
            assert_eq!(r.by_local.len(), 1);
            assert!(r.by_local.contains_key(&second));
            assert_eq!(r.by_remote.len(), 1);
            assert_eq!(r.by_remote[&(b.peer, 7)], second);
        }
        let frame = frames.read(&mut worker).await.unwrap().unwrap();
        assert_eq!((frame.0, frame.1), (CANCEL, first));

        // The old worker drains B's stream in FIFO order after handover.
        let (replacement, _rx) = mpsc::unbounded_channel();
        routes.lock().unwrap().current = Some(replacement);
        send(&mut worker, Frame::control(LOAD, 0, &[4; 12]))
            .await
            .unwrap();
        let burst = [(HEADERS, 0), (EVENT, 1), (EVENT, 2), (CLOSE, OK)];
        for (tag, payload) in burst {
            send(&mut worker, Frame(tag, second, vec![payload].into()))
                .await
                .unwrap();
        }
        assert!(!timeout(DEAD, task).await.unwrap().unwrap().unwrap());
        for (tag, payload) in burst {
            let frame = healthy.try_recv().unwrap();
            assert_eq!((frame.0, frame.1, frame.2[0]), (tag, 7, payload));
        }
        assert!(load.try_recv().is_err());
        let r = routes.lock().unwrap();
        assert!(r.by_local.is_empty() && r.by_remote.is_empty());
    }

    #[tokio::test(start_paused = true)]
    async fn drain_deadline_aborts_only_unfinished_uploads() {
        let gpu = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let target = gpu.local_addr().unwrap();
        let state = Arc::new(Inner::with_store(vec![target], Store::default()));
        state
            .ready
            .store(true, std::sync::atomic::Ordering::Release);
        let (tx, mut data) = mpsc::channel(8);
        let (priority, mut control) = mpsc::channel(8);
        let mut receiver = Receiver::new(state.clone(), tx, priority);
        let (mut client, mut socket) = tokio::io::duplex(4096);
        let (drain, mut draining) = mpsc::channel(1);
        let task = tokio::spawn({
            let state = state.clone();
            async move { dispatch(&mut receiver, &mut socket, &state, drain).await }
        });
        let open = Open {
            method: http::Method::POST,
            tenant: 1,
            session: None,
            target: target.into(),
            path: "/".parse().unwrap(),
            size: 3,
            hash: *blake3::hash(b"abc").as_bytes(),
            headers: Default::default(),
            points: Default::default(),
            base: crate::dedup::Base::None,
        };
        send(&mut client, Frame(OPEN, 1, open.encode().unwrap()))
            .await
            .unwrap();
        send(&mut client, Frame::control(BODY, 1, b"\0abc"))
            .await
            .unwrap();
        send(&mut client, Frame::control(HELLO, 0, &[]))
            .await
            .unwrap();
        draining.recv().await.unwrap();
        tokio::time::advance(Duration::from_millis(4999)).await;
        assert!(control.try_recv().is_err());
        assert_eq!(state.writes.len(), 1);
        tokio::time::advance(Duration::from_millis(1)).await;
        let Frame(tag, id, _) = control.recv().await.unwrap();
        assert_eq!((tag, id), (MISS, 1));
        send(&mut client, Frame::control(END, 1, &[]))
            .await
            .unwrap();
        drop(client);
        task.await.unwrap().unwrap();
        assert!(state.writes.is_empty());
        assert!(state.store.read(1, open.hash).is_none());
        assert!(data.try_recv().is_err() && control.try_recv().is_err());
    }

    #[tokio::test(start_paused = true)]
    async fn maintenance_ticks_without_real_time() {
        let state = Arc::new(Inner::with_store(vec![], Store::default()));
        let (drain, mut draining) = mpsc::channel(1);
        let task = tokio::spawn({
            let state = state.clone();
            async move { maintain(&state, &mut draining).await }
        });
        tokio::task::yield_now().await;
        tokio::time::advance(Duration::from_secs(59)).await;
        assert_eq!(state.store.test_sequence(), 0);
        tokio::time::advance(Duration::from_secs(2)).await;
        while state.store.test_sequence() == 0 {
            assert!(!task.is_finished());
            tokio::task::yield_now().await;
        }
        assert_eq!(state.store.test_sequence(), 1);
        drain.send(()).await.unwrap();
        task.await.unwrap().unwrap();
    }
}
