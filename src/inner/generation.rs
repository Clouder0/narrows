//! Start and hand over worker generations. The bridge owns stream routing across swaps.
use super::{
    bridge::{Bridge, Notice},
    lane::dial,
    worker::{WorkerConfig, worker},
};
use crate::{
    Compression, Tls, Volume,
    budget::InnerMemory,
    ensure, invalid,
    logging::Level,
    transport::{CONNECT, check_wan},
};
use rustls::pki_types::ServerName;
use std::{
    io,
    net::SocketAddr,
    os::fd::OwnedFd,
    process::{Command, Stdio},
    sync::{Arc, Mutex},
};
use tokio::{
    io::{AsyncReadExt, AsyncWriteExt},
    net::UnixStream,
    signal::unix::{SignalKind, signal},
    sync::mpsc,
    task::JoinSet,
    time::{Instant, timeout},
};
use tokio_rustls::TlsConnector;
/// Validated outer endpoint, WAN transport, worker policy and downlink compression.
pub struct InnerConfig {
    pub(super) outer: SocketAddr,
    pub(super) tls: Option<(TlsConnector, ServerName<'static>)>,
    worker: WorkerConfig,
    pub(super) memory: InnerMemory,
    pub(super) compression: Compression,
    policy: bytes::Bytes,
}
impl InnerConfig {
    /// Configure the reverse connection to an outer IP and port. Supply a client identity
    /// and server name for mTLS. Omit them only inside a trusted encrypted tunnel.
    pub fn new(
        outer: SocketAddr,
        tls: Option<(Tls, String)>,
        worker: WorkerConfig,
        compression: Compression,
    ) -> io::Result<Self> {
        Self::with_log_level(outer, tls, worker, compression, Level::Info)
    }
    /// Build the worker policy with the exact level that will be sent over IPC.
    pub fn with_log_level(
        outer: SocketAddr,
        tls: Option<(Tls, String)>,
        worker: WorkerConfig,
        compression: Compression,
        level: Level,
    ) -> io::Result<Self> {
        check_wan(outer, tls.is_some())?;
        ensure(
            !worker.store.as_os_str().is_empty(),
            "missing store directory",
        )?;
        let memory = InnerMemory::new(worker.memory_bytes)?;
        let policy = worker.policy(level)?;
        let tls = match tls {
            Some((tls, name)) => Some((
                tls.client()?,
                ServerName::try_from(name).map_err(|_| invalid("invalid WAN TLS name"))?,
            )),
            None => None,
        };
        Ok(Self {
            outer,
            memory,
            policy,
            tls,
            worker,
            compression,
        })
    }
}
/// Execution model for the inner store owner.
#[non_exhaustive]
pub enum WorkerMode {
    /// Run the worker on the current runtime without signal-driven handover.
    Embedded,
    /// Re-execute the narrows binary for each worker. SIGHUP starts a handover.
    /// Requires the narrows CLI worker entry point in the current executable.
    Process,
}
struct Launch {
    config: Arc<InnerConfig>,
    process: bool,
    lost: Arc<tokio::sync::Notify>,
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
            .args(["inner", "--worker"])
            .arg(&self.config.worker.store)
            .arg(self.config.worker.upstream_write_ms.to_string())
            .arg(self.config.worker.memory_bytes.to_string())
            .args(self.config.worker.allowlist.iter().map(ToString::to_string))
            .stdin(Stdio::from(fd))
            .spawn()?;
            let lost = self.lost.clone();
            std::thread::spawn(move || {
                // A drained worker exits 0. Anything else is a lost worker,
                // and the parent waits for this line before it exits.
                use std::os::unix::process::ExitStatusExt;
                match child.wait() {
                    Ok(status) if status.success() => return,
                    Ok(status) => match status.signal() {
                        Some(signal) => {
                            narrows_log!(Event, "worker lost code=signal signal={signal}")
                        }
                        None => narrows_log!(
                            Event,
                            "worker lost code=exit status={}",
                            status.code().unwrap_or(-1)
                        ),
                    },
                    Err(_) => narrows_log!(Event, "worker lost code=unknown"),
                }
                lost.notify_one();
            });
        } else {
            tokio::spawn(worker(
                other,
                self.config.worker.clone(),
                self.config.memory,
            ));
        }
        worker_format(&mut socket).await?;
        Ok(socket)
    }
}

// A worker built with other wire bytes is refused, with no compatibility path.
async fn worker_format(socket: &mut UnixStream) -> io::Result<()> {
    let mut format = [0; 8];
    timeout(CONNECT, socket.read_exact(&mut format)).await??;
    ensure(format == crate::wire::FORMAT, "worker format mismatch")
}

async fn acquire(socket: &mut UnixStream) -> io::Result<Volume> {
    socket.write_u8(1).await?;
    let mut volume = [0; 16];
    socket.read_exact(&mut volume).await?;
    Ok(volume)
}

struct Parent {
    config: Arc<InnerConfig>,
    bridge: Option<Bridge>,
    generation: u64,
    switching: bool,
    draining: bool,
}

/// Long-lived WAN parent. The active worker and its draining predecessor share lanes.
#[derive(Clone)]
pub struct InnerService {
    state: Arc<Mutex<Parent>>,
    switch: Arc<tokio::sync::Notify>,
    // Signalled after a worker process ended other than by draining.
    lost: Arc<tokio::sync::Notify>,
    pub(super) counters: Arc<super::status::Counters>,
}

impl InnerService {
    /// Build the parent before opening the store.
    pub fn new(config: InnerConfig) -> Self {
        Self {
            state: Arc::new(Mutex::new(Parent {
                config: Arc::new(config),
                bridge: None,
                generation: 0,
                switching: false,
                draining: false,
            })),
            switch: Default::default(),
            lost: Default::default(),
            counters: Default::default(),
        }
    }
    pub(super) fn config(&self) -> Arc<InnerConfig> {
        self.state.lock().unwrap().config.clone()
    }

    /// Enqueue a typed policy in OPEN order and update future WAN handshakes.
    /// An unchanged file also requests the existing executable handover.
    pub fn reload(&self, config: InnerConfig, handover: bool) -> io::Result<()> {
        let mut state = self.state.lock().unwrap();
        let old = &state.config;
        let changes = [
            ("outer", old.outer != config.outer),
            (
                "memory_bytes",
                old.worker.memory_bytes != config.worker.memory_bytes,
            ),
            ("worker.store", old.worker.store != config.worker.store),
            ("tunnel", old.tls.is_some() != config.tls.is_some()),
            (
                "server_name",
                old.tls.as_ref().map(|x| &x.1) != config.tls.as_ref().map(|x| &x.1),
            ),
        ];
        crate::require_unchanged(&changes)?;
        ensure(!state.switching, "worker switching")?;
        let bridge = state
            .bridge
            .as_ref()
            .ok_or_else(|| invalid("worker starting"))?;
        bridge.configure(config.policy.clone())?;
        state.config = Arc::new(config);
        if handover {
            self.switch.notify_one();
        }
        Ok(())
    }

    /// Capture active worker gauges and counters across all generations.
    pub fn report(&self) -> crate::observe::Report {
        let state = self.state.lock().unwrap();
        let live = state
            .bridge
            .as_ref()
            .map(Bridge::snapshot)
            .unwrap_or_default();
        let (generation, draining) = (state.generation, state.draining);
        let memory = state.config.memory;
        drop(state);
        live.report(&self.counters, generation, draining, memory)
    }

    /// Drive both dialers and the worker IPC. The CLI owns signals.
    pub async fn serve(&self, mode: WorkerMode) -> io::Result<()> {
        let process = matches!(mode, WorkerMode::Process);
        if self.config().worker.allowlist.is_empty() {
            narrows_log!(
                Warn,
                "allowlist is [\"*\"]: an authenticated relay may select any upstream"
            );
        }
        loop {
            let start = Launch {
                config: self.config(),
                process,
                lost: self.lost.clone(),
            };
            let mut socket = start.start().await?;
            let volume = acquire(&mut socket).await?;
            let bridge = Bridge::new(volume, self.counters.clone(), start.config.memory);
            {
                let mut state = self.state.lock().unwrap();
                state.bridge = Some(bridge.clone());
                state.switching = false;
                state.draining = false;
            }
            let _clean = scopeguard::guard((), |_| self.state.lock().unwrap().bridge = None);
            let (notice, mut events) = mpsc::channel(4);
            let mut tasks = JoinSet::new();
            let tx = bridge.attach(socket, notice.clone(), &mut tasks);
            let mut pending = None;
            let mut waiting = Some(tx);
            let mut since = Instant::now();
            // Owned by the parent across worker swaps, including while acquire
            // waits for a new worker. A volume change drops both dialers.
            let mut lanes = JoinSet::new();
            for lane in 0..2 {
                lanes.spawn(dial(self.clone(), bridge.clone(), lane));
            }
            loop {
                tokio::select! {
                    _=lanes.join_next()=>return Err(invalid("WAN lane task stopped")),
                    Some(done)=tasks.join_next()=>{
                        let done = match done? {
                            Ok(done) => done,
                            Err(e) => {
                                // Name the worker's exit before the parent goes.
                                if process {
                                    let _ = tokio::time::timeout(std::time::Duration::from_secs(1), self.lost.notified()).await;
                                }
                                return Err(e);
                            }
                        };
                        if done {break;}self.state.lock().unwrap().draining=false;narrows_log!(Event, "drained");}
                    _=self.switch.notified(),if process && waiting.is_none() && pending.is_none() && tasks.len()==1=>{
                        self.state.lock().unwrap().switching=true;
                        let next=Launch{config:self.config(),process,lost:self.lost.clone()};
                        let socket=match next.start().await {
                            Ok(s)=>s,
                            Err(_)=>{self.state.lock().unwrap().switching=false;narrows_log!(Error, "replacement failed to start");continue;}
                        };
                        since=Instant::now();
                        let old=bridge.drain()?;
                        pending=Some((old,socket));
                        self.state.lock().unwrap().draining=true;
                        narrows_log!(Event, "switching");
                    }
                    event=events.recv()=>match event.ok_or_else(|| invalid("handover event channel closed"))? {
                        Notice::Aborted=>{
                            let (old,mut socket)=pending.take().ok_or_else(|| invalid("abort without pending handover"))?;
                            bridge.activate(old,None);
                            {
                                let mut state=self.state.lock().unwrap();
                                state.switching=false;
                                state.draining=false;
                            }
                            let _=socket.write_u8(0).await;
                            narrows_log!(Error, "handover aborted, checkpoint failed");
                        }
                        Notice::Ready(sample)=>{
                            let mut state=self.state.lock().unwrap();
                            bridge.activate(waiting.take().ok_or_else(||invalid("unexpected worker READY"))?,Some(*sample));
                            if process {bridge.configure(state.config.policy.clone())?;}
                            state.generation+=1;
                            state.switching=false;
                            narrows_log!(Event, "ready in {} us generation={}",since.elapsed().as_micros(),state.generation);
                        }
                        Notice::Released=>{
                            let (_old,mut socket)=pending.take().ok_or_else(|| invalid("release without pending handover"))?;
                            if acquire(&mut socket).await?!=volume {break;}
                            waiting=Some(bridge.attach(socket,notice.clone(), &mut tasks));
                        }
                    }
                }
            }
        }
    }
}

/// Maintain two outbound WAN lanes and one active worker for the volume.
/// Process mode permits SIGHUP executable handover without a file loader.
pub async fn serve_inner(config: InnerConfig, mode: WorkerMode) -> io::Result<()> {
    let parent = InnerService::new(config);
    if matches!(mode, WorkerMode::Embedded) {
        return parent.serve(mode).await;
    }
    let mut hup = signal(SignalKind::hangup())?;
    tokio::select! {
        r=parent.serve(mode)=>r,
        _=async {while hup.recv().await.is_some(){parent.switch.notify_one();}}=>Ok(())
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use tokio::io::AsyncWriteExt;

    #[tokio::test]
    async fn a_worker_with_another_format_is_refused() {
        let mut other = crate::wire::FORMAT;
        other[7] ^= 1;
        // The old one-byte IPC version, another fingerprint, this one.
        for (hello, ok) in [
            (&[1][..], false),
            (&other[..], false),
            (&crate::wire::FORMAT[..], true),
        ] {
            let (mut parent, mut worker) = UnixStream::pair().unwrap();
            worker.write_all(hello).await.unwrap();
            drop(worker);
            assert_eq!(worker_format(&mut parent).await.is_ok(), ok, "{hello:?}");
        }
    }
}
