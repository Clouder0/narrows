//! Admit, account and cancel relay uploads. The scheduler decides when an admitted frame is sent.
use super::{Outer, RelayConnection, Route};
use crate::{
    ensure, invalid,
    queue::{Job, SMALL_UPLOAD},
    reason::Reason,
    wire::*,
};
use bytes::Buf;
use futures_util::{StreamExt, stream::BoxStream};
use std::{io, sync::Arc, time::Duration};
use tokio::time::Instant;

pub(super) fn wan_bytes(bytes: usize, frames: usize, local: u64, id: u64) -> io::Result<usize> {
    ensure(
        frames > 0 && frames * (width(local) + 2) <= bytes,
        "invalid OPEN frame count",
    )?;
    Ok(bytes - frames * width(local) + frames * width(id))
}

pub(super) fn checked(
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

impl Outer {
    pub fn cancel(&self, connection: &Arc<RelayConnection>, local: u64) {
        let mut state = self.state.lock().unwrap();
        if let Some(&id) = state.ids.get(&(Arc::as_ptr(connection) as u64, local)) {
            let route = state.routes.get_mut(&id).unwrap();
            if !std::mem::replace(&mut route.cancelled, true) {
                let (tenant_id, lane, query_size) = (route.tenant, route.lane, route.query_size);
                let tail = route.tail;
                if query_size > tail || !state.queue.cancel(tenant_id, id, lane, tail) {
                    state.remove(id, true);
                    connection.deliver(Frame::control(CLOSE, local, &[FAILED]));
                }
                self.changed.notify_one();
            }
        }
    }
    /// Admit or refuse one upload POST. `Some` refuses it before its first
    /// frame, so the reply goes in the POST response instead of on control.
    pub async fn upload(
        &self,
        connection: &Arc<RelayConnection>,
        stream: BoxStream<'static, io::Result<Frame>>,
    ) -> io::Result<Option<Reason>> {
        // One incomplete frame plus one h2 DATA, doubling room, one
        // extracted payload and parser overhead. Control has its own window.
        let first = async {
            let parser = self.parsers.wait(256 << 10).await;
            let mut stream = stream
                .map(move |item| {
                    let _held = &parser;
                    item
                })
                .boxed();
            let first = stream.next().await;
            (stream, first)
        };
        let Ok((mut stream, first)) = tokio::time::timeout(crate::transport::CONNECT, first).await
        else {
            self.state.lock().unwrap().count(Reason::OuterFirstFrame);
            return Ok(Some(Reason::OuterFirstFrame));
        };
        let Frame(tag, local, mut data) =
            first.ok_or_else(|| invalid("missing OPEN or RESERVE"))??;
        ensure(
            local != 0 && data.len() >= 16 && matches!(tag, OPEN | RESERVE),
            "invalid OPEN or RESERVE prefix",
        )?;
        let remaining = data.get_u32_le() as usize;
        let count = if tag == OPEN {
            data.get_u32_le() as usize
        } else {
            0
        };
        let query_size = if remaining == 0 { count } else { 0 };
        let tenant = (&data[..]).get_i64_le();
        let now = Instant::now();
        let mut cancelled = false;
        let budget = if tag == RESERVE {
            ensure(
                data.len() == 13 && remaining > DIRECT_UPLOAD,
                "invalid RESERVE size or length",
            )?;
            let ms = (&data[8..]).get_u32_le();
            cancelled = data[12] != 0;
            Duration::from_millis(ms as u64).min(crate::MAX_UPLOAD_TIME)
        } else {
            crate::MAX_UPLOAD_TIME
        };
        // Allow a second for the grant, WAN round trip and response headers.
        let deadline = now + budget.saturating_sub(Duration::from_secs(1));
        let (id, open_credit, wait_removed) = {
            let mut state = self.state.lock().unwrap();
            let sid = Arc::as_ptr(connection) as u64;
            ensure(
                state.connections.contains_key(&sid) && !state.ids.contains_key(&(sid, local)),
                "unknown relay connection or duplicate upload id",
            )?;
            state.last_progress = Some(Instant::now());
            let settings = state.settings;
            let tail = state.tail(settings);
            if cancelled && remaining > tail {
                connection.deliver(Frame::control(CLOSE, local, &[FAILED]));
                return Ok(None);
            }
            state.next += 1;
            let id = state.next;
            let remaining = if tag == OPEN && remaining > 0 {
                wan_bytes(remaining, count, local, id)?
            } else {
                remaining
            };
            let mut open = Frame(tag, id, data);
            let size = if tag == RESERVE {
                remaining
            } else {
                remaining + open.len()
            };
            ensure(
                tag == RESERVE || size <= DIRECT_UPLOAD || remaining == 0,
                "large OPEN without RESERVE",
            )?;
            // Small uploads have lane 0 to themselves and large ones lane 1,
            // so a small one never queues behind large bytes in a socket or
            // the inner's lane reader. Either takes the other lane while its
            // own is down.
            let mut lane = usize::from(size > SMALL_UPLOAD);
            if !state.usable(lane, now) {
                lane = 1 - lane;
            }
            if !state.usable(lane, now) {
                connection.deliver(Frame::control(CLOSE, local, &[FAILED]));
                return Ok(None);
            }
            if let Some(reason) = state.full(tenant, size, settings, now, deadline) {
                state.refuse(connection, local, reason);
                return Ok(None);
            }
            // RESERVE occupies a FIFO position before the actual OPEN
            // length is known. Share its permit with the waiting parser.
            let space = if tag == RESERVE {
                MAX_FRAME + 17
            } else {
                open.2.len() + 8
            };
            let Ok(credit) = self.opens.take(self.memory.opens, space + 256) else {
                state.refuse(connection, local, Reason::OuterOpens);
                return Ok(None);
            };
            let credit = Arc::new(credit);
            let (removed, wait_removed) = tokio::sync::oneshot::channel::<()>();
            open.2 = crate::held_bytes(open.2, (credit.clone(), removed));
            state.ids.insert((sid, local), id);
            state.routes.insert(
                id,
                Route {
                    tenant,
                    lane,
                    connection: connection.clone(),
                    local,
                    query_size,
                    tail,
                    cancelled,
                },
            );
            let mut job = Job {
                lane,
                id,
                tail,
                timing: (size <= SMALL_UPLOAD).then(|| self.timing.clone()),
                open: Some(open),
                stream: futures_util::stream::empty().boxed(),
                remaining,
                at: now,
                deadline,
                cancelled,
                credit: INITIAL_WINDOW,
                held: None,
            };
            if tag == OPEN {
                job.stream = checked(local, stream);
                state.queue.submit(tenant, job);
                self.changed.notify_one();
                return Ok(None);
            }
            // Count the upper bound and occupy the FIFO position atomically
            // before granting permission to compress. No WAN OPEN yet.
            // Removing this unactivated job wakes the POST even when
            // a cancelled or detached relay never sends its second frame.
            state.queue.submit(tenant, job);
            (id, credit, wait_removed)
        };
        let reservation = scopeguard::guard(id, |id| {
            self.state.lock().unwrap().remove(id, false);
            self.changed.notify_one();
        });
        connection.deliver(Frame::control(ADMIT, local, &[]));
        let next = tokio::select! {
            _ = wait_removed => return Ok(None),
            item = tokio::time::timeout_at(deadline, stream.next()) => item,
        };
        let Ok(Some(Ok(Frame(OPEN, actual, mut data)))) = next else {
            let mut state = self.state.lock().unwrap();
            if state.remove(id, false).is_some() {
                if next.is_err() {
                    state.refuse(connection, local, Reason::OuterDeadlineExpired);
                } else {
                    connection.deliver(Frame::control(CLOSE, local, &[FAILED]));
                }
            }
            return Ok(None);
        };
        ensure(
            actual == local && data.len() >= 16,
            "invalid reserved OPEN id or length",
        )?;
        let remaining = wan_bytes(
            data.get_u32_le() as usize,
            data.get_u32_le() as usize,
            local,
            id,
        )?;
        ensure(
            (&data[..]).get_i64_le() == tenant,
            "reserved OPEN tenant mismatch",
        )?;
        let mut state = self.state.lock().unwrap();
        if state.routes.contains_key(&id) {
            state.last_progress = Some(Instant::now());
            state.queue.activate(
                tenant,
                Frame(OPEN, id, crate::held_bytes(data, open_credit)),
                remaining,
                checked(local, stream),
            )?;
            scopeguard::ScopeGuard::into_inner(reservation);
            self.changed.notify_one();
        }
        Ok(None)
    }
}
