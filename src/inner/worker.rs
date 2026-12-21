//! Own the volume lock, dispatch uploads and maintain the store. The parent owns WAN sockets.
use super::{Inner, Receiver, status::Sample};
use crate::{
    budget::InnerMemory,
    ensure, invalid,
    queue::MAX_IN_FLIGHT,
    store::Store,
    transport::{Downstream, RESPONSE_BATCH},
    wire::*,
};
use std::{io, net::SocketAddr, path::PathBuf, sync::Arc, time::Duration};
use tokio::{
    io::{AsyncReadExt, AsyncWriteExt},
    net::UnixStream,
    sync::mpsc,
    time::Instant,
};
/// Settings inherited by each inner worker generation. Build it with
/// [`WorkerConfig::new`] and set fields; later releases may add some.
#[derive(Clone, serde::Deserialize)]
#[serde(deny_unknown_fields)]
#[non_exhaustive]
pub struct WorkerConfig {
    /// Transfer and store work budget for the bridge and active worker.
    /// Restart to change it. A role file sets it with top-level `memory_bytes`.
    #[serde(skip, default = "default_memory")]
    pub memory_bytes: usize,
    /// Existing private directory on the dedicated store volume.
    pub store: PathBuf,
    /// Exact upstream sockets, or empty for any target including DNS names.
    /// The TOML list is required: it allows any target only as `["*"]`.
    #[serde(deserialize_with = "allowlist")]
    pub allowlist: Vec<SocketAddr>,
    /// How long any upstream may stop reading a request body, in milliseconds.
    #[serde(default = "write_timeout")]
    pub upstream_write_ms: std::num::NonZeroU32,
}
// An open proxy is a deliberate choice: an empty list is refused, and "*"
// alone allows any target.
fn allowlist<'de, D: serde::Deserializer<'de>>(d: D) -> Result<Vec<SocketAddr>, D::Error> {
    use serde::de::Error;
    let entries = <Vec<String> as serde::Deserialize>::deserialize(d)?;
    match &entries[..] {
        [] => Err(D::Error::custom(
            "empty allowlist: list upstream IP:port entries, or [\"*\"] to allow any target",
        )),
        [any] if any == "*" => Ok(vec![]),
        _ => entries
            .iter()
            .map(|e| e.parse())
            .collect::<Result<_, _>>()
            .map_err(|_| D::Error::custom("allowlist entries are IP:port, or \"*\" alone")),
    }
}
fn default_memory() -> usize {
    InnerMemory::DEFAULT
}
pub(super) fn write_timeout() -> std::num::NonZeroU32 {
    std::num::NonZeroU32::new(1000).unwrap()
}
impl WorkerConfig {
    pub(super) fn policy(&self, level: crate::logging::Level) -> io::Result<bytes::Bytes> {
        let bytes = serde_json::to_vec(&(&self.allowlist, self.upstream_write_ms, level))
            .map_err(|_| invalid("worker policy encoding failed"))?;
        ensure(
            bytes.len() <= MAX_FRAME,
            "worker.allowlist exceeds IPC frame",
        )?;
        Ok(bytes.into())
    }

    /// Create worker settings with the default upstream write timeout.
    /// An empty `allowlist` allows any target.
    pub fn new(store: PathBuf, allowlist: Vec<SocketAddr>) -> Self {
        Self {
            store,
            memory_bytes: default_memory(),
            allowlist,
            upstream_write_ms: write_timeout(),
        }
    }
}
/// Run the private worker entry point with a connected Unix socket on stdin.
/// The parent controls volume acquisition and draining over that socket.
pub async fn inner_worker(config: WorkerConfig) -> io::Result<()> {
    let memory = InnerMemory::new(config.memory_bytes)?;
    let fd = rustix::io::dup(std::io::stdin())?;
    let socket = std::os::unix::net::UnixStream::from(fd);
    socket.set_nonblocking(true)?;
    worker(UnixStream::from_std(socket)?, config, memory).await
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
        if frame.0 == ADMIT && frame.1 == 0 {
            let (allowed, ms, level): (Vec<SocketAddr>, _, crate::logging::Level) =
                serde_json::from_slice(&frame.2).map_err(|_| invalid("invalid worker policy"))?;
            receiver.allowed = Arc::new(allowed.into_iter().collect());
            receiver.upstream.set_write_timeout(ms);
            level.install();
        } else if frame.0 == HELLO {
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

// A later EVENT of a response may wait up to FLUSH for company, so one IPC
// write, WAN batch, zstd flush and relay delivery carries several events
// (about a third less outer and inner CPU per event). Anything else, including HEADERS and each response's first
// EVENT, sends the batch as soon as the ready frames are drained. Bound the
// extra copy to one batch + one frame.
async fn egress(
    output: &mut Downstream,
    write: &mut (impl tokio::io::AsyncWrite + Unpin),
) -> io::Result<()> {
    // The first record of a response has sequence number zero (ir.rs).
    let later = |f: &Frame| f.0 == EVENT && f.2.first().is_some_and(|&seq| seq != 0);
    let mut buf = Vec::with_capacity(RESPONSE_BATCH);
    let mut open = true;
    while open && let Some(frame) = output.next().await {
        buf.clear();
        // One timer per batch, armed only if the batch has to wait.
        let flush = tokio::time::sleep_until(Instant::now() + crate::FLUSH);
        tokio::pin!(flush);
        let mut wait = later(&frame);
        frame.write(&mut buf);
        while buf.len() < RESPONSE_BATCH {
            let next = match output.try_next() {
                Some(next) => next,
                None if wait => tokio::select! {
                    biased;
                    next = output.next() => match next {
                        Some(next) => next,
                        None => {
                            open = false;
                            break;
                        }
                    },
                    () = &mut flush => break,
                },
                None => break,
            };
            wait &= later(&next);
            next.write(&mut buf);
        }
        write.write_all(&buf).await?;
    }
    Ok(())
}

pub(super) async fn worker(
    mut socket: UnixStream,
    config: WorkerConfig,
    memory: InnerMemory,
) -> io::Result<()> {
    // The same fingerprint as HELLO: an executable handover may start a
    // worker built with other wire bytes, and the parent refuses it.
    socket.write_all(&crate::wire::FORMAT).await?;
    match socket.read_u8().await? {
        0 => return Ok(()), // handover aborted, previous worker kept the lock
        1 => {}
        _ => return Err(invalid("invalid worker acquisition command")),
    }
    let store = tokio::task::spawn_blocking(move || {
        Store::discover(&config.store, memory)
            .inspect_err(|_| narrows_log!(Error, "store open failed"))
    })
    .await??;
    socket.write_all(&store.volume).await?;
    let inner = Arc::new(Inner::configured(
        config.allowlist,
        store,
        config.upstream_write_ms,
    ));
    let (data_tx, data) = mpsc::channel(2048);
    let (control_tx, control) = mpsc::channel(2 * MAX_IN_FLIGHT);
    let mut receiver = Receiver::new(inner.clone(), data_tx, control_tx.clone());
    let load = receiver.load_reports(control_tx.clone());
    let queue = receiver.queued.clone();
    let mut output = Downstream { control, data };
    let (mut read, mut write) = socket.split();
    let (drain, mut draining) = mpsc::channel(1);
    let incoming = dispatch(&mut receiver, &mut read, &inner, drain);
    let outgoing = egress(&mut output, &mut write);
    let state = inner.clone();
    let maintenance = async {
        let state = inner.clone();
        tokio::task::spawn_blocking(move || {
            state
                .store
                .recover()
                .inspect_err(|_| narrows_log!(Error, "store recovery failed"))
        })
        .await??;
        inner
            .ready
            .store(true, std::sync::atomic::Ordering::Release);
        control_tx
            .send(Frame(READY, 0, Sample::capture(&inner, &queue).encode()))
            .await
            .map_err(|_| invalid("worker READY channel closed"))?;
        let report = || async {
            control_tx
                .send(Frame(ADMIT, 0, Sample::capture(&inner, &queue).encode()))
                .await
                .map_err(|_| invalid("worker metrics channel closed"))
        };
        loop {
            let updates = async {
                loop {
                    tokio::time::sleep(Duration::from_secs(1)).await;
                    report().await?;
                }
            };
            tokio::select! {
                result=maintain(&inner,&mut draining)=>result?,
                result=updates=>return result,
            }
            let writer = inner.clone();
            match tokio::task::spawn_blocking(move || writer.store.release()).await? {
                Ok(_) => {
                    report().await?;
                    break;
                }
                Err(e) => {
                    inner.store.error(crate::store::Op::Checkpoint, &e);
                }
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
            if (checkpoint || state.store.full())
                && let Err(e) = state.store.checkpoint()
            {
                // A failed checkpoint keeps its victims until a durable
                // successor. Continue forwarding as on other write errors.
                state.store.clock()?;
                let kind = state.store.error(crate::store::Op::Checkpoint, &e);
                narrows_log!(Error, "checkpoint failed kind={kind}");
            }
            Ok::<_, io::Error>(())
        })
        .await??;
    }
}

#[cfg(test)]
mod tests;
