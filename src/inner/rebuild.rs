//! Rebuild and verify one request before committing it. Upstream owns the HTTP connection.
use super::upstream::{WriteBudget, reserve_upstream, send_upstream};
use super::{Inner, Piece, enqueue};
use crate::budget::{Charge, WaitingPool};
use crate::reason::Reason;
use crate::{
    dedup::{Base, Op},
    ensure, invalid,
    wire::*,
};
use bytes::Bytes;
use std::{io, sync::Arc};
use tokio::sync::{mpsc, oneshot};
use tokio_util::sync::CancellationToken;

struct Gate {
    expected: [u8; 32],
    remaining: usize,
    hash: blake3::Hasher,
    last: Option<u8>,
}
impl Gate {
    fn new(open: &Open) -> Self {
        Self {
            expected: open.hash,
            remaining: open.size,
            hash: blake3::Hasher::new(),
            last: None,
        }
    }

    fn accept<'a>(&mut self, bytes: &'a [u8]) -> io::Result<&'a [u8]> {
        ensure(
            !bytes.is_empty() && bytes.len() <= self.remaining,
            "invalid rebuilt range or remaining body",
        )?;
        self.remaining -= bytes.len();
        if self.remaining == 0 {
            self.last = bytes.last().copied();
            return Ok(&bytes[..bytes.len() - 1]);
        }
        Ok(bytes)
    }

    fn end(mut self, tail: &[u8]) -> io::Result<u8> {
        // END may already be queued, leaving a short batch unflushed.
        self.hash.update(tail);
        let last = self
            .last
            .ok_or_else(|| invalid("END size or digest mismatch"))?;
        self.hash.update(&[last]);
        ensure(
            self.hash.finalize().as_bytes() == &self.expected,
            "END size or digest mismatch",
        )?;
        Ok(last)
    }
}

// One bounded batch per handoff. Flush on idle as well as on size:
// an uploader may wait for its prefix to arrive before producing END.
const BATCH: usize = 256 << 10;

// Reserve before opening a version or entering the blocking pool. At
// most one pread and one encoded DATA (each <= 1041 KiB), two 1 MiB
// decoded windows and, on COPY, a 16 KiB literal tail. No plaintext
// record on upload. The balance covers zstd contexts, span tables and
// BASE scanning scratch. Publication releases the reader and literals
// before allocating compaction buffers. Not charged: the literal
// compression context (about 117 KiB) that upload::compress keeps per
// blocking thread until the thread exits, as the relay's threads do.
const REBUILD: usize = 9 << 20;
// HTTP/1 input (64 KiB), IR pending + old/new templates and header scratch
// outlive the reader. Queued records pay separately until their last slice.
const RESPONSE: usize = 256 << 10;

#[derive(Default)]
struct Batch {
    bytes: Vec<u8>,
    charge: Option<Charge>,
}

impl Batch {
    fn push(
        &mut self,
        store: &crate::store::Store,
        size: usize,
        hash: &mut blake3::Hasher,
        mut data: &[u8],
        mut send: impl FnMut(Bytes) -> Result<bool, Stop>,
    ) -> Result<(), Stop> {
        let limit = BATCH.min(size);
        while !data.is_empty() {
            let n = data.len().min(limit - self.bytes.len());
            if self.bytes.is_empty() {
                self.charge = Some(
                    store
                        .reserve(limit)
                        .ok_or(Some(Reason::InnerRebuildMemory))?,
                );
                self.bytes.reserve_exact(limit);
            }
            self.bytes.extend_from_slice(&data[..n]);
            data = &data[n..];
            if self.bytes.len() == limit {
                send(self.take(hash).into_bytes())?;
            }
        }
        Ok(())
    }

    // The gate's digest advances here, one whole batch at a time and in
    // byte order: every byte leaves the batch through take or discard.
    fn take(&mut self, hash: &mut blake3::Hasher) -> Self {
        hash.update(&self.bytes);
        std::mem::take(self)
    }

    // The upstream is cancelled but store publication still needs the
    // digest: hash the queued bytes first, then the new ones directly,
    // without reserving another batch.
    fn discard(&mut self, hash: &mut blake3::Hasher, data: &[u8]) {
        drop(self.take(hash));
        hash.update(data);
    }

    fn into_bytes(self) -> Bytes {
        crate::held_bytes(self.bytes, self.charge.unwrap())
    }
}

pub(super) struct Rebuild {
    pub(super) upstream: super::Upstream,
    pub(super) inner: Arc<Inner>,
    pub(super) open: Open,
    pub(super) id: u64,
    pub(super) stop: CancellationToken,
    pub(super) rx: mpsc::UnboundedReceiver<Piece>,
    pub(super) control: mpsc::Sender<Frame>,
    pub(super) output: mpsc::Sender<Frame>,
    pub(super) queued: WaitingPool,
    // This upload's window, reserved until the rebuild ends. A quarter
    // consumed returns as GRANT, so the outer, blocked only within one
    // piece of the window, always gets one.
    pub(super) window: Arc<super::Window>,
}

// Why delivery to the upstream stopped: a reason, or None when the
// upstream task ended and its own result names the reason.
type Stop = Option<Reason>;

enum ResultFrame {
    Control(u8, Bytes),
    Close(Reason),
    Upstream(tokio::task::JoinHandle<Option<Result<(), Reason>>>),
}

impl Rebuild {
    pub(super) async fn run(
        self,
        header: Charge,
        writing: tokio_util::task::task_tracker::TaskTrackerToken,
    ) {
        let budget = self.queued.clone();
        let (id, control, output) = (self.id, self.control.clone(), self.output.clone());
        let admission = match self.inner.reader(&self.open) {
            None => Err(Reason::InnerReaders),
            Some(reader) => {
                // Small literal-only bodies cannot pin a full base window.
                let scratch = if self.open.base == Base::None && self.open.size <= DIRECT_UPLOAD {
                    REBUILD / 2
                } else {
                    REBUILD
                };
                let work = self.inner.store.reserve(scratch + RESPONSE);
                work.map(|work| (reader, work))
                    .ok_or(Reason::InnerRebuildMemory)
            }
        };
        let result = match admission {
            Ok((reader, mut work)) => tokio::task::spawn_blocking(move || {
                let _reader = reader;
                self.process(work.split(RESPONSE))
            })
            .await
            .unwrap_or(ResultFrame::Close(Reason::InnerInternal)),
            Err(reason) => ResultFrame::Close(reason),
        };
        drop(writing);
        drop(header);
        match result {
            ResultFrame::Control(tag, data) => {
                let _ = enqueue(&control, &budget, tag, id, data.len(), || data).await;
            }
            ResultFrame::Close(reason) => {
                let _ = control
                    .send(Frame(CLOSE, id, vec![reason.code()].into()))
                    .await;
            }
            ResultFrame::Upstream(task) => {
                // The terminal frame must follow STORED even for an
                // upstream that answers immediately.
                let code = match task.await {
                    Ok(Some(Ok(()))) => OK,
                    Ok(None) => CANCELLED,
                    Ok(Some(Err(reason))) => reason.code(),
                    Err(_) => Reason::InnerInternal.code(),
                };
                let _ = output.send(Frame(CLOSE, id, vec![code].into())).await;
            }
        }
    }

    fn process(mut self, response: Charge) -> ResultFrame {
        let suggest = || match self.inner.store.best(&self.open) {
            Some(reply) => ResultFrame::Control(BASE, reply),
            None => ResultFrame::Close(Reason::InnerReplies),
        };
        let miss = || ResultFrame::Control(MISS, Bytes::new());
        if self.open.base == Base::Ask {
            return suggest();
        }
        // An empty request has no final byte to withhold. Verify END before
        // even starting HTTP, and never put an empty entry in the store.
        let write = if self.open.size == 0 {
            if !self
                .rx
                .blocking_recv()
                .is_some_and(|p| p.end && p.data.is_empty())
            {
                return miss();
            }
            None
        } else {
            match self.inner.store.begin(&self.open) {
                Err(_) => return miss(),
                Ok(None) if matches!(self.open.base, Base::Named { selected: true, .. }) => {
                    return miss();
                }
                Ok(None) => return suggest(),
                Ok(Some(write)) => Some(write),
            }
        };
        let (tx, rx) = mpsc::channel(2);
        let (stop, output, open, id) = (
            self.stop.clone(),
            self.output.clone(),
            self.open.clone(),
            self.id,
        );
        let queued = self.queued.clone();
        let (connected, pending) = oneshot::channel();
        let mut budget = WriteBudget::Connecting(pending);
        let upstream = self.upstream;
        // For an empty request the verified request itself is handed off.
        let mut release = write.is_none().then(super::status::micros);
        let task = tokio::spawn(async move {
            let _response = response;
            tokio::select! {
                biased;
                _=stop.cancelled()=>None,
                done=send_upstream(open,id,rx,&output,&queued,upstream,connected)=>Some(done),
            }
        });
        let ready = |at: u64| Frame(READY, id, Bytes::copy_from_slice(&at.to_le_bytes()));
        let Some(mut write) = write else {
            drop(tx);
            let _ = self.control.blocking_send(ready(release.unwrap()));
            return ResultFrame::Upstream(task);
        };
        let abort = scopeguard::guard(self.stop.clone(), |token| token.cancel());
        let mut gate = Gate::new(&self.open);
        let mut prefix = std::collections::VecDeque::with_capacity(LIT_PREFIX);
        let mut failure = None;
        let mut batch = Batch::default();
        let mut decoder = crate::upload::Expansion::default();
        let mut consumed = 0;
        let mut send =
            |bytes: Bytes, last: bool| {
                if bytes.is_empty() || self.stop.is_cancelled() {
                    return Ok(false);
                }
                let permit =
                    match tx.try_reserve() {
                        Ok(permit) => permit,
                        Err(mpsc::error::TrySendError::Closed(_)) if self.stop.is_cancelled() => {
                            return Ok(false);
                        }
                        Err(mpsc::error::TrySendError::Closed(_)) => return Err(None),
                        Err(mpsc::error::TrySendError::Full(_)) => {
                            let wait = tokio::runtime::Handle::current()
                                .block_on(reserve_upstream(&tx, &self.stop, &mut budget))?;
                            let Some(permit) = wait else { return Ok(false) };
                            permit
                        }
                    };
                // Release point: after all waits, immediately before the
                // infallible handoff. Cancellation during a wait wins.
                if self.stop.is_cancelled() {
                    return Ok(false);
                }
                if last {
                    release = Some(super::status::micros());
                }
                permit.send(bytes);
                Ok(true)
            };
        loop {
            let Some(piece) = self.rx.blocking_recv() else {
                // The upload sender was dropped without END at the
                // handover deadline. No byte can pass the final gate.
                return miss();
            };
            if piece.end {
                if !piece.data.is_empty() {
                    return miss();
                }
                break;
            }
            let Ok(data) = decoder.expand(&piece.data, prefix.make_contiguous()) else {
                return miss();
            };
            let Ok(op) = Op::decode(data) else {
                return miss();
            };
            if let Op::Lit(..) = op {
                write.literal(&data[1..], &piece.data, prefix.make_contiguous());
            }
            // Only the tail of a long COPY can be referenced by the next LIT.
            let mut skip = match op {
                Op::Copy(_, n) => (n as usize).saturating_sub(LIT_PREFIX),
                Op::Lit(..) => 0,
            };
            let mut emit = |b: &[u8]| -> io::Result<()> {
                let tail = &b[skip.min(b.len())..];
                skip = skip.saturating_sub(b.len());
                prefix.drain(..(prefix.len() + tail.len()).saturating_sub(LIT_PREFIX));
                prefix.extend(tail);
                let accepted = gate.accept(b)?;
                if self.stop.is_cancelled() {
                    batch.discard(&mut gate.hash, accepted);
                } else if let Err(code) = batch.push(
                    &self.inner.store,
                    self.open.size,
                    &mut gate.hash,
                    accepted,
                    |bytes| send(bytes, false),
                ) {
                    failure = Some(code);
                    return Err(invalid("upstream body delivery failed"));
                }
                Ok(())
            };
            let result = match op {
                Op::Lit(..) => emit(&data[1..]),
                Op::Copy(at, len) => write.copy(at, len, emit),
            };
            // Return the window once a quarter of it is consumed. A piece
            // counts only after its charge is released: the outer may send
            // a granted byte at once, and the window refuses what it still
            // holds (otherwise a descheduled rebuild failed uploads with
            // inner_uploads). The other three quarters stay in flight while
            // this piece's bytes go upstream.
            consumed += crate::upload::piece_cost(&piece.data);
            drop(piece);
            if consumed >= self.window.size / 4 {
                let grant = (consumed as u32).to_le_bytes();
                let _ = self
                    .control
                    .blocking_send(Frame(GRANT, self.id, grant.to_vec().into()));
                consumed = 0;
            }
            if result.is_ok() && self.rx.is_empty() && !batch.bytes.is_empty() {
                failure = send(batch.take(&mut gate.hash).into_bytes(), false).err();
            }
            if result.is_err() || failure.is_some() {
                return match failure {
                    Some(Some(reason)) => ResultFrame::Close(reason),
                    Some(None) => {
                        let _ = scopeguard::ScopeGuard::into_inner(abort);
                        ResultFrame::Upstream(task)
                    }
                    None => miss(),
                };
            }
        }
        let Ok(last) = gate.end(&batch.bytes) else {
            return miss();
        };
        if !self.stop.is_cancelled() {
            let bytes = if batch.bytes.is_empty() {
                Bytes::copy_from_slice(&[last])
            } else {
                batch.bytes.push(last);
                batch.into_bytes()
            };
            match send(bytes, true) {
                Err(Some(reason)) => return ResultFrame::Close(reason),
                Err(None) => {
                    let _ = scopeguard::ScopeGuard::into_inner(abort);
                    return ResultFrame::Upstream(task);
                }
                Ok(true) => {
                    let _ = self.control.blocking_send(ready(release.unwrap()));
                }
                _ => {}
            }
        }
        drop(tx);
        let _ = scopeguard::ScopeGuard::into_inner(abort);
        let _ = self
            .control
            .blocking_send(Frame(STORED, self.id, write.commit()));
        ResultFrame::Upstream(task)
    }
}

#[cfg(test)]
mod differential;
#[cfg(test)]
mod tests;
