//! One scheduler for both WAN sockets. Only poll a relay's h2 body on
//! its turn. Tenants share a class by bytes, and a tenant's uploads share
//! its turns, so an upload waiting for its relay body or behind a long one
//! never holds back another upload. Every admitted upload is polled, so h2
//! window held by an unread body is always released.
use crate::{FLUSH, reason::Reason, wire::*};
use futures_util::stream::BoxStream;
use std::sync::{Arc, atomic::Ordering::Relaxed};
use std::{
    collections::{HashMap, VecDeque},
    io,
    task::{Context, Poll},
    time::Duration,
};
use tokio::time::Instant;

// "just vectors-tuned" recompiles the tests with smaller local limits.
pub const TEST_SMALL_QUEUES: bool =
    cfg!(test) && option_env!("NARROWS_TEST_SMALL_QUEUES").is_some();
pub const MAX_IN_FLIGHT: usize = if TEST_SMALL_QUEUES { 4096 } else { 8192 };
pub const UPLOAD_BLOCK: usize = if TEST_SMALL_QUEUES { 512 } else { 16 * 1024 };
pub const QUANTUM: usize = if TEST_SMALL_QUEUES { 8192 } else { 16 * 1024 };
pub const SMALL_UPLOAD: usize = if TEST_SMALL_QUEUES { 4096 } else { 64 * 1024 };
// Queue::activate looks up every RESERVE in the large class.
const _: () = assert!(SMALL_UPLOAD <= DIRECT_UPLOAD);

#[derive(Default)]
pub struct Timings {
    pub queue: crate::observe::Histogram,
    pub drain: crate::observe::Histogram,
    pub hold: Arc<crate::observe::Histogram>,
}

// Set when an upload may have a frame: its relay body woke it, a GRANT
// widened its window, or ADMIT gave it its OPEN. Only flagged uploads
// are polled, so a turn costs one poll per ready upload, not one per
// waiting upload.
pub struct Wake {
    flag: std::sync::atomic::AtomicBool,
    scheduler: futures_util::task::AtomicWaker,
}

impl Default for Wake {
    fn default() -> Self {
        Self {
            flag: true.into(),
            scheduler: Default::default(),
        }
    }
}

impl futures_util::task::ArcWake for Wake {
    fn wake_by_ref(arc: &Arc<Self>) {
        arc.flag.store(true, Relaxed);
        arc.scheduler.wake();
    }
}

impl Wake {
    fn set(&self) {
        self.flag.store(true, Relaxed);
    }
}

pub struct Job {
    pub wake: Arc<Wake>,
    pub lane: usize,
    pub id: u64,
    pub open: Option<Frame>,
    pub stream: BoxStream<'static, io::Result<Frame>>,
    pub remaining: usize,
    pub at: Instant,
    pub deadline: Instant,
    pub cancelled: bool,
    pub tail: usize,
    // Piece cost the inner can still take (wire::INITIAL_WINDOW at first).
    pub credit: usize,
    // A relay frame read but beyond the credit, sent after the next GRANT.
    pub held: Option<Frame>,
}

pub enum Mark {
    Open(u64, Instant),
    End(u64),
}

impl Job {
    fn poll(
        &mut self,
        cx: &mut Context<'_>,
        out: &mut Vec<u8>,
        marks: &mut Vec<Mark>,
    ) -> Poll<bool> {
        if self.open.as_ref().is_some_and(|f| f.0 == RESERVE) {
            return Poll::Pending; // Outer::upload wakes us after encoding.
        }
        if let Some(open) = self.open.take() {
            open.write(out);
            marks.push(Mark::Open(self.id, self.at));
            if self.cancelled {
                Frame::control(CANCEL, self.id, &[]).write(out);
            }
            return Poll::Ready(self.remaining == 0);
        }
        let item = match self.held.take() {
            Some(frame) => Some(Ok(frame)),
            None => std::task::ready!(self.stream.as_mut().poll_next(cx)),
        };
        if let Some(Ok(mut frame)) = item {
            if matches!(frame.0, BODY | END) {
                let cost = crate::upload::piece_cost(&frame.2);
                if cost > self.credit {
                    // Outer::receive wakes the scheduler on GRANT.
                    self.held = Some(frame);
                    return Poll::Pending;
                }
                self.credit -= cost;
            }
            if frame.0 == CANCEL {
                // Inline CANCEL can beat the independent control stream.
                Frame::control(CANCEL, self.id, &[]).write(out);
                if self.remaining > self.tail {
                    Frame::control(END, self.id, &[1]).write(out);
                    return Poll::Ready(true);
                }
                return Poll::Ready(false);
            }
            let end = frame.0 == END;
            frame.1 = self.id;
            let n = frame.len();
            // `remaining` is an upper bound: END may leave some unused
            // (uplink.md §8), and the scheduler releases it with the job.
            if n <= self.remaining && (end || n < self.remaining) {
                self.remaining -= n;
                frame.write(out);
                if end {
                    marks.push(Mark::End(self.id));
                }
                return Poll::Ready(end);
            }
        }
        // A truncated relay stream must also unblock the inner reader.
        Frame::control(CANCEL, self.id, &[]).write(out);
        Frame::control(END, self.id, &[1]).write(out);
        Poll::Ready(true)
    }
    fn pending(&self) -> usize {
        self.remaining
            + self
                .open
                .as_ref()
                .filter(|f| f.0 != RESERVE)
                .map_or(0, Frame::len)
    }
    // The most the next turn sends: the OPEN (bounded by MAX_FRAME while
    // only RESERVE is known) or one BODY.
    fn turn(&self) -> usize {
        match &self.open {
            Some(open) if open.0 != RESERVE => open.len(),
            Some(_) => Frame::encoded_len(self.id, MAX_FRAME),
            None => self.body(),
        }
    }
    fn body(&self) -> usize {
        self.remaining
            .min(Frame::encoded_len(self.id, MAX_BODY_FRAME))
    }
    // The largest single frame this upload can still send.
    fn largest(&self) -> usize {
        self.turn().max(self.body())
    }
}

#[derive(Default)]
struct Tenant {
    deficit: isize,
    jobs: VecDeque<Job>,
}
#[derive(Default)]
struct Class {
    active: VecDeque<i64>,
    tenants: HashMap<i64, Tenant>,
    pending: usize,
    // The OPENs and ENDs in this batch. A failed h2 write counts neither.
    marks: Vec<Mark>,
}
impl Class {
    fn push(&mut self, tenant_id: i64, job: Job) {
        self.pending += job.pending();
        self.tenants
            .entry(tenant_id)
            .or_insert_with(|| {
                self.active.push_back(tenant_id);
                Tenant {
                    deficit: QUANTUM as isize,
                    ..Default::default()
                }
            })
            .jobs
            .push_back(job);
    }
    fn remove(&mut self, tenant_id: i64, id: u64) -> Option<Job> {
        let tenant = self.tenants.get_mut(&tenant_id)?;
        let i = tenant.jobs.iter().position(|j| j.id == id)?;
        let job = tenant.jobs.remove(i)?;
        self.pending -= job.pending();
        if tenant.jobs.is_empty() {
            self.tenants.remove(&tenant_id);
            self.active.retain(|k| *k != tenant_id);
        }
        Some(job)
    }
    fn emit(
        &mut self,
        cx: &mut Context<'_>,
        ready: [bool; 2],
        batch_lane: Option<usize>,
        buf: &mut Vec<u8>,
    ) -> Option<usize> {
        let mut blocked = 0;
        while blocked < self.active.len() {
            let tenant_id = self.active[0];
            let a = self.tenants.get_mut(&tenant_id).unwrap();
            if a.deficit <= 0 {
                a.deficit += QUANTUM as isize;
                self.active.rotate_left(1);
                blocked = 0;
                continue;
            }
            // Oldest first, skipping uploads whose relay body has not
            // arrived. A served upload moves behind its siblings.
            let offset = buf.len();
            let mut served = None;
            for (i, job) in a.jobs.iter_mut().enumerate() {
                // A fallback lane can still have uploads after recovery.
                // Flush before their turn instead of rotating past them
                // and refilling another tenant's deficit in this batch.
                if batch_lane.is_some_and(|lane| lane != job.lane) {
                    return None;
                }
                if !ready[job.lane] || !job.wake.flag.swap(false, Relaxed) {
                    continue;
                }
                let before = job.pending();
                job.wake.scheduler.register(cx.waker());
                let waker = futures_util::task::waker(job.wake.clone());
                if let Poll::Ready(done) =
                    job.poll(&mut Context::from_waker(&waker), buf, &mut self.marks)
                {
                    // It may have another frame on its next turn.
                    job.wake.set();
                    served = Some((i, before, done));
                    break;
                }
            }
            if let Some((i, before, done)) = served {
                let job = a.jobs.remove(i).unwrap();
                let lane = job.lane;
                self.pending -= before - job.pending();
                a.deficit -= (buf.len() - offset) as isize;
                if done {
                    self.pending -= job.pending();
                    if a.jobs.is_empty() {
                        self.tenants.remove(&tenant_id);
                        self.active.pop_front();
                    }
                } else {
                    a.jobs.push_back(job);
                }
                return Some(lane);
            }
            self.active.rotate_left(1);
            blocked += 1;
        }
        None
    }
}
/// One sample per millisecond, even for a long stream of tiny events.
#[derive(Default)]
pub struct DownlinkWindow {
    samples: VecDeque<(Instant, usize)>,
    bytes: usize,
}

impl DownlinkWindow {
    pub fn recent(&mut self, now: Instant) -> usize {
        while self
            .samples
            .front()
            .is_some_and(|(at, _)| now.duration_since(*at) >= Duration::from_secs(1))
        {
            self.bytes -= self.samples.pop_front().unwrap().1;
        }
        self.bytes
    }
    pub fn add(&mut self, now: Instant, n: usize) {
        self.recent(now);
        self.bytes += n;
        if let Some((at, count)) = self.samples.back_mut()
            && now.duration_since(*at) < Duration::from_millis(1)
        {
            *count += n;
        } else {
            self.samples.push_back((now, n));
        }
    }
}

#[derive(Default)]
pub struct Queue {
    small: Class,
    large: Class,
    control: VecDeque<(usize, Frame)>,
    // Hundredths of a byte owed to large uploads while both classes are busy.
    debt: isize,
}
impl Queue {
    pub fn expired(&self, now: Instant) -> Vec<u64> {
        self.small
            .tenants
            .values()
            .chain(self.large.tenants.values())
            .flat_map(|tenant| &tenant.jobs)
            .filter(|job| job.deadline <= now)
            .map(|job| job.id)
            .collect()
    }

    pub fn pending(&self) -> [usize; 2] {
        [self.small.pending, self.large.pending]
    }

    // Hold `n` independent controls, as a burst of cancellations would.
    #[cfg(test)]
    pub fn fill_control(&mut self, n: usize) {
        for id in 0..n as u64 {
            self.control.push_back((0, Frame::control(CANCEL, id, &[])));
        }
    }
    pub fn full(
        &self,
        tenant_id: i64,
        size: usize,
        limit: usize,
        now: Instant,
        deadline: Instant,
        guaranteed: usize,
    ) -> Option<Reason> {
        if self.control.len() >= MAX_IN_FLIGHT {
            return Some(Reason::OuterControlQueue);
        }
        if self.small.pending > limit {
            return Some(Reason::OuterSmallBacklog);
        }
        if size <= SMALL_UPLOAD {
            return None;
        }
        // Each upload of this tenant sends at most one frame before our
        // OPEN. Each competing tenant can spend only its DRR credit plus
        // one quantum per further round that this tenant needs for them.
        let tenants = &self.large.tenants;
        let (own, credit) = tenants.get(&tenant_id).map_or((0, QUANTUM as isize), |a| {
            (a.jobs.iter().map(Job::turn).sum::<usize>(), a.deficit)
        });
        let needed = (own as isize + 1 - credit).max(0) as usize;
        let allowance = needed.next_multiple_of(QUANTUM);
        let mut ahead = self.small.pending + own;
        let mut earliest = deadline;
        let mut mine = (size, deadline);
        for (&other, tenant) in tenants {
            let mut pending = 0;
            for job in &tenant.jobs {
                earliest = earliest.min(job.deadline);
                pending += job.pending();
            }
            if other == tenant_id {
                let first = tenant.jobs.iter().map(|j| j.deadline).min();
                mine = (size + pending, first.map_or(deadline, |d| d.min(deadline)));
            } else {
                let share = (tenant.deficit + allowance as isize).max(0) as usize;
                // DRR can overdraw by the last indivisible frame.
                if share > 0 {
                    let overshoot = tenant.jobs.iter().map(Job::largest).max().unwrap_or(0);
                    ahead += pending.min(share + overshoot);
                }
            }
        }
        // Even if small traffic never subsides, leave enough service to
        // drain ALL admitted bytes by the earliest outstanding deadline.
        // A tenant within its equal share of the budget, by its own
        // deadline, is admitted even when the others have taken the rest:
        // DRR gives each of n waiting tenants a 1/n share of the service.
        let budget = |until: Instant| {
            until.saturating_duration_since(now).as_millis() * guaranteed as u128 / 1000
        };
        let waiting = tenants.len() + usize::from(!tenants.contains_key(&tenant_id));
        let fits = (self.large.pending + size) as u128 <= budget(earliest);
        let fair = mine.0 as u128 * waiting as u128 <= budget(mine.1);
        if ahead > limit {
            Some(Reason::OuterLargeBacklog)
        } else {
            (!fits && !fair).then_some(Reason::OuterDeadlineAdmit)
        }
    }
    pub fn submit(&mut self, tenant_id: i64, job: Job) {
        (if job.pending() <= SMALL_UPLOAD {
            &mut self.small
        } else {
            &mut self.large
        })
        .push(tenant_id, job);
    }
    pub fn activate(
        &mut self,
        tenant_id: i64,
        open: Frame,
        remaining: usize,
        stream: BoxStream<'static, io::Result<Frame>>,
    ) -> io::Result<()> {
        let job = self
            .large
            .tenants
            .get_mut(&tenant_id)
            .and_then(|a| a.jobs.iter_mut().find(|j| j.id == open.1))
            .ok_or_else(|| crate::invalid("OPEN without a queued reservation"))?;
        crate::ensure(
            job.open.as_ref().is_some_and(|f| f.0 == RESERVE)
                && remaining + open.len() <= job.remaining,
            "OPEN exceeds or repeats RESERVE",
        )?;
        self.large.pending -= job.remaining - (remaining + open.len());
        job.open = Some(open);
        job.remaining = remaining;
        job.stream = stream;
        job.wake.set();
        Ok(())
    }
    pub fn grant(&mut self, tenant_id: i64, id: u64, cost: usize) {
        for class in [&mut self.small, &mut self.large] {
            if let Some(job) = class
                .tenants
                .get_mut(&tenant_id)
                .and_then(|a| a.jobs.iter_mut().find(|j| j.id == id))
            {
                job.credit = job.credit.saturating_add(cost);
                job.wake.set();
                return;
            }
        }
    }
    // False tells the router to abort the stream, including its inner reader.
    pub fn cancel(&mut self, tenant_id: i64, id: u64, lane: usize, tail: usize) -> bool {
        for class in [&mut self.small, &mut self.large] {
            if let Some(a) = class.tenants.get_mut(&tenant_id)
                && let Some(job) = a.jobs.iter_mut().find(|j| j.id == id)
            {
                if job.pending() > tail {
                    return false;
                }
                if job.open.is_some() {
                    job.cancelled = true;
                    job.wake.set();
                    return true;
                }
                break;
            }
        }
        self.control
            .push_back((lane, Frame::control(CANCEL, id, &[])));
        true
    }
    pub fn remove(&mut self, tenant_id: i64, id: u64, lane: usize, disconnected: bool) {
        let job = self
            .small
            .remove(tenant_id, id)
            .or_else(|| self.large.remove(tenant_id, id));
        if disconnected && job.as_ref().is_none_or(|j| j.open.is_none()) {
            self.control
                .push_back((lane, Frame::control(CANCEL, id, &[])));
            if job.is_some() {
                self.control
                    .push_back((lane, Frame::control(END, id, &[1])));
            }
        }
    }
    pub fn offline(&mut self, lane: usize) {
        self.control.retain(|(l, _)| *l != lane);
    }
    pub fn is_empty(&self) -> bool {
        self.control.is_empty() && self.pending() == [0, 0]
    }
    pub fn written(&mut self) -> impl Iterator<Item = (usize, Mark)> {
        [&mut self.small, &mut self.large]
            .into_iter()
            .enumerate()
            .flat_map(|(class, q)| q.marks.drain(..).map(move |mark| (class, mark)))
    }
    pub fn batch(
        &mut self,
        cx: &mut Context<'_>,
        ready: [bool; 2],
        buf: &mut Vec<u8>,
        large_ready: [bool; 2],
        percent: usize,
    ) -> Option<usize> {
        self.small.marks.clear();
        self.large.marks.clear();
        if let Some(i) = self.control.iter().position(|(l, _)| ready[*l]) {
            let (lane, frame) = self.control.remove(i).unwrap();
            frame.write(buf);
            return Some(lane);
        }
        // A continuously busy priority lane may never regain the entire
        // send window. Give large uploads owed credit the same credit threshold as small.
        let share = percent as isize;
        let owed = self.debt >= share * QUANTUM as isize;
        if owed && let Some(lane) = self.large.emit(cx, ready, None, buf) {
            self.debt -= (100 - share) * buf.len() as isize;
            return Some(lane);
        }
        let mut lane = None;
        let mut allowed = ready;
        let deadline = Instant::now() + FLUSH;
        while buf.len() < QUANTUM {
            let Some(l) = self.small.emit(cx, allowed, None, buf) else {
                break;
            };
            lane = Some(l);
            allowed[1 - l] = false;
            if Instant::now() >= deadline {
                break;
            }
        }
        if lane.is_some() {
            if self.large.pending == 0 {
                self.debt = 0;
            } else if !owed {
                // Once offered a turn, a blocked sender keeps that turn
                // but cannot build up a burst while it waits for credit.
                self.debt += share * buf.len() as isize;
            }
            return lane;
        }
        let lane = self.large.emit(cx, large_ready, None, buf)?;
        // With no small backlog, spend more ready DRR turns on this lane.
        // Stop at an OPEN or END (one timing mark as before). Leave a
        // priority quantum even if the last turn is a cancelled OPEN.
        let max_turn = Frame::encoded_len(u64::MAX, MAX_FRAME) + Frame::encoded_len(u64::MAX, 0);
        // Also bound time under the scheduler lock for tiny frames.
        while self.small.pending == 0
            && self.large.marks.is_empty()
            && buf.len() + max_turn + QUANTUM <= crate::outer::SEND_WINDOW
            && Instant::now() < deadline
        {
            if self.large.emit(cx, large_ready, Some(lane), buf).is_none() {
                break;
            }
        }
        self.debt = 0;
        Some(lane)
    }
}

#[cfg(test)]
mod tests;
