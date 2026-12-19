//! Rebuild and verify one request before committing it. Upstream owns the HTTP connection.
use super::upstream::{WriteBudget, reserve_upstream, send_upstream};
use super::{Inner, Piece, enqueue};
use crate::{
    dedup::{Base, MAX_LITERAL, Op},
    ensure, invalid,
    wire::*,
};
use bytes::Bytes;
use std::{io, sync::Arc};
use tokio::sync::{OwnedSemaphorePermit, Semaphore, mpsc, oneshot};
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

    fn literal(&mut self, mut bytes: Bytes) -> io::Result<Bytes> {
        ensure(
            !bytes.is_empty() && bytes.len() <= MAX_LITERAL && bytes.len() <= self.remaining,
            "invalid literal length or remaining body",
        )?;
        self.hash.update(&bytes);
        self.remaining -= bytes.len();
        if self.remaining == 0 {
            self.last = bytes.last().copied();
            bytes.truncate(bytes.len() - 1);
        }
        Ok(bytes)
    }
    fn end(self) -> io::Result<u8> {
        ensure(
            self.remaining == 0 && self.hash.finalize().as_bytes() == &self.expected,
            "END size or digest mismatch",
        )?;
        self.last.ok_or_else(|| invalid("END without final byte"))
    }
}

pub(super) struct Rebuild {
    pub(super) upstream: super::Upstream,
    pub(super) inner: Arc<Inner>,
    pub(super) open: Open,
    pub(super) id: u64,
    pub(super) stop: CancellationToken,
    pub(super) rx: mpsc::Receiver<Piece>,
    pub(super) control: mpsc::Sender<Frame>,
    pub(super) output: mpsc::Sender<Frame>,
    pub(super) queued: Arc<Semaphore>,
}

enum ResultFrame {
    Control(u8, Bytes),
    Close(u8),
    Upstream(tokio::task::JoinHandle<Option<io::Result<()>>>),
}

impl Rebuild {
    pub(super) async fn run(
        self,
        header: OwnedSemaphorePermit,
        writing: tokio_util::task::task_tracker::TaskTrackerToken,
    ) {
        let budget = self.queued.clone();
        let (id, control, output) = (self.id, self.control.clone(), self.output.clone());
        let admission = self.inner.readers.clone().try_acquire_owned();
        let result = match admission {
            Ok(permit) => tokio::task::spawn_blocking(move || {
                let _reader = permit;
                self.process()
            })
            .await
            .unwrap_or(ResultFrame::Close(FAILED)),
            _ => ResultFrame::Close(FULL),
        };
        drop(writing);
        drop(header);
        match result {
            ResultFrame::Control(tag, data) => {
                let _ = enqueue(&control, &budget, Frame(tag, id, data)).await;
            }
            ResultFrame::Close(code) => {
                let _ = control.send(Frame(CLOSE, id, vec![code].into())).await;
            }
            ResultFrame::Upstream(task) => {
                // The terminal frame must follow STORED even for an
                // upstream that answers immediately.
                let code = if matches!(task.await, Ok(Some(Ok(())))) {
                    OK
                } else {
                    FAILED
                };
                let _ = output.send(Frame(CLOSE, id, vec![code].into())).await;
            }
        }
    }

    fn process(mut self) -> ResultFrame {
        let suggest = || match self.inner.store.best(&self.open) {
            Some(reply) => ResultFrame::Control(BASE, reply),
            None => ResultFrame::Close(FULL),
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
        let (tx, rx) = mpsc::channel(16);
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
        let task = tokio::spawn(async move {
            tokio::select! {
                biased;
                _=stop.cancelled()=>None,
                done=send_upstream(open,id,rx,&output,&queued,upstream,connected)=>Some(done),
            }
        });
        let Some(mut write) = write else {
            drop(tx);
            let _ = self
                .control
                .blocking_send(Frame::control(READY, self.id, &[]));
            return ResultFrame::Upstream(task);
        };
        let abort = scopeguard::guard(self.stop.clone(), |token| token.cancel());
        let mut gate = Gate::new(&self.open);
        let mut prefix = std::collections::VecDeque::with_capacity(LIT_PREFIX);
        let mut failure = None;
        let mut send =
            |bytes: Bytes| {
                if bytes.is_empty() || self.stop.is_cancelled() {
                    return Ok(false);
                }
                let permit =
                    match tx.try_reserve() {
                        Ok(permit) => permit,
                        Err(mpsc::error::TrySendError::Closed(_)) if self.stop.is_cancelled() => {
                            return Ok(false);
                        }
                        Err(mpsc::error::TrySendError::Closed(_)) => return Err(FAILED),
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
            let Ok(data) = crate::upload::expand(piece.data, prefix.make_contiguous()) else {
                return miss();
            };
            let Ok(op) = Op::decode(&data) else {
                return miss();
            };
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
                for chunk in b.chunks(MAX_LITERAL) {
                    if let Err(code) = send(gate.literal(Bytes::copy_from_slice(chunk))?) {
                        failure = Some(code);
                        return Err(invalid("upstream body delivery failed"));
                    }
                }
                Ok(())
            };
            let result = match op {
                Op::Lit(..) => {
                    write.append(&data[1..]);
                    emit(&data[1..])
                }
                Op::Copy(at, len) => write.copy(at, len, emit),
            };
            if result.is_err() {
                return match failure {
                    Some(FULL) => ResultFrame::Close(FULL),
                    Some(_) => {
                        let _ = scopeguard::ScopeGuard::into_inner(abort);
                        ResultFrame::Upstream(task)
                    }
                    None => miss(),
                };
            }
        }
        let Ok(last) = gate.end() else { return miss() };
        if !self.stop.is_cancelled() {
            match send(vec![last].into()) {
                Err(FULL) => return ResultFrame::Close(FULL),
                Err(_) => {
                    let _ = scopeguard::ScopeGuard::into_inner(abort);
                    return ResultFrame::Upstream(task);
                }
                Ok(true) => {
                    let _ = self
                        .control
                        .blocking_send(Frame::control(READY, self.id, &[]));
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
