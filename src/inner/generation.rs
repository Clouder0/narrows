//! Start and hand over worker generations. The bridge owns stream routing across swaps.
use super::{
    bridge::{Bridge, Notice},
    lane::dial,
    worker::{WorkerConfig, worker},
};
use crate::{
    Compression, Tls, Volume, ensure, invalid,
    transport::{CONNECT, check_wan},
    wire::VERSION,
};
use rustls::pki_types::ServerName;
use std::{
    io,
    net::SocketAddr,
    os::fd::OwnedFd,
    process::{Command, Stdio},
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
    outer: SocketAddr,
    tls: Option<(TlsConnector, ServerName<'static>)>,
    worker: WorkerConfig,
    compression: Compression,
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
        check_wan(outer, tls.is_some())?;
        ensure(
            !worker.store.as_os_str().is_empty(),
            "missing store directory",
        )?;
        let tls = match tls {
            Some((tls, name)) => Some((
                tls.client()?,
                ServerName::try_from(name).map_err(|_| invalid("invalid WAN TLS name"))?,
            )),
            None => None,
        };
        Ok(Self {
            outer,
            tls,
            worker,
            compression,
        })
    }
}
/// Execution model for the inner store owner.
pub enum WorkerMode {
    /// Run the worker on the current runtime without signal-driven handover.
    Embedded,
    /// Re-execute the narrows binary for each worker. SIGHUP starts a handover.
    /// Requires the narrows CLI worker entry point in the current executable.
    Process,
}
struct Launch {
    worker: WorkerConfig,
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
            .args(["inner", "--worker"])
            .arg(&self.worker.store)
            .arg(self.worker.upstream_write_ms.to_string())
            .args(self.worker.allowlist.iter().map(ToString::to_string))
            .stdin(Stdio::from(fd))
            .spawn()?;
            std::thread::spawn(move || {
                let _ = child.wait();
            });
        } else {
            tokio::spawn(worker(other, self.worker.clone()));
        }
        ensure(
            timeout(CONNECT, socket.read_u8()).await?? == VERSION,
            "worker protocol version mismatch",
        )?;
        Ok(socket)
    }
}

async fn acquire(socket: &mut UnixStream) -> io::Result<Volume> {
    socket.write_u8(1).await?;
    let mut volume = [0; 16];
    socket.read_exact(&mut volume).await?;
    Ok(volume)
}

/// Maintain two outbound WAN lanes and one active worker for the volume.
/// Run inside Tokio. The returned future drives the parent until failure or cancellation.
pub async fn serve_inner(config: InnerConfig, mode: WorkerMode) -> io::Result<()> {
    let InnerConfig {
        outer: addr,
        tls,
        worker,
        compression,
    } = config;
    let process = matches!(mode, WorkerMode::Process);
    if worker.allowlist.is_empty() {
        narrows_log!("empty allowlist, authenticated relay may select any upstream");
    }
    let start = Launch { worker, process };
    let mut hup = if process {
        Some(signal(SignalKind::hangup())?)
    } else {
        None
    };
    loop {
        let mut socket = start.start().await?;
        let volume = acquire(&mut socket).await?;
        let bridge = Bridge::new(volume);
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
            lanes.spawn(dial(addr, tls.clone(), compression, bridge.clone(), lane));
        }
        loop {
            tokio::select! {
                _=lanes.join_next()=>return Err(invalid("WAN lane task stopped")),
                Some(done)=tasks.join_next()=>{if done?? {break;}narrows_log!("drained");}
                _=async{hup.as_mut().unwrap().recv().await},if process && waiting.is_none() && pending.is_none() && tasks.len()==1=>{
                    let socket=match start.start().await {
                        Ok(s)=>s,
                        Err(_)=>{narrows_log!("replacement failed to start");continue;}
                    };
                    since=Instant::now();
                    let old=bridge.drain()?;
                    pending=Some((old,socket));
                    narrows_log!("switching");
                }
                event=events.recv()=>match event.ok_or_else(|| invalid("handover event channel closed"))? {
                    Notice::Aborted=>{
                        let (old,mut socket)=pending.take().ok_or_else(|| invalid("abort without pending handover"))?;
                        bridge.activate(old);
                        let _=socket.write_u8(0).await;
                        narrows_log!("handover aborted, checkpoint failed");
                    }
                    Notice::Ready=>{
                        bridge.activate(waiting.take().ok_or_else(||invalid("unexpected worker READY"))?);
                        narrows_log!("ready in {} us",since.elapsed().as_micros());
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
