//! One scheduler for both WAN sockets. Only poll a relay's h2 body on
//! its turn. A stalled upload or socket must not stall the other tenants.
use crate::{FLUSH, wire::*};
use futures_util::stream::BoxStream;
use std::sync::{
    Arc,
    atomic::{AtomicU64, Ordering::Relaxed},
};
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
const FLUSH_BYTES: usize = if TEST_SMALL_QUEUES { 4096 } else { 64 * 1024 };

#[derive(Default)]
pub struct Timings {
    pub count: AtomicU64,
    pub max_us: AtomicU64,
}

pub struct Job {
    pub lane: usize,
    pub id: u64,
    pub open: Option<Frame>,
    pub stream: BoxStream<'static, io::Result<Frame>>,
    pub remaining: usize,
    pub at: Instant,
    pub deadline: Instant,
    pub cancelled: bool,
    pub timing: Option<Arc<Timings>>,
}

impl Job {
    fn poll(&mut self, cx: &mut Context<'_>, out: &mut Vec<u8>, tail: usize) -> Poll<bool> {
        if self.open.as_ref().is_some_and(|f| f.0 == RESERVE) {
            return Poll::Pending; // Outer::upload wakes us after encoding.
        }
        if let Some(open) = self.open.take() {
            open.write(out);
            if self.cancelled {
                Frame::control(CANCEL, self.id, &[]).write(out);
            }
            return Poll::Ready(self.remaining == 0);
        }
        let item = std::task::ready!(self.stream.as_mut().poll_next(cx));
        if let Some(Ok(mut frame)) = item {
            if frame.0 == CANCEL {
                // Inline CANCEL can beat the independent control stream.
                Frame::control(CANCEL, self.id, &[]).write(out);
                if self.remaining > tail {
                    Frame::control(END, self.id, &[1]).write(out);
                    return Poll::Ready(true);
                }
                return Poll::Ready(false);
            }
            let end = frame.0 == END;
            frame.1 = self.id;
            let n = frame.len();
            if n <= self.remaining && end == (n == self.remaining) {
                self.remaining -= n;
                frame.write(out);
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
}
impl Class {
    fn push(&mut self, key: i64, job: Job) {
        self.pending += job.pending();
        self.tenants
            .entry(key)
            .or_insert_with(|| {
                self.active.push_back(key);
                Tenant {
                    deficit: QUANTUM as isize,
                    ..Default::default()
                }
            })
            .jobs
            .push_back(job);
    }
    fn remove(&mut self, key: i64, id: u64) -> Option<Job> {
        let tenant = self.tenants.get_mut(&key)?;
        let i = tenant.jobs.iter().position(|j| j.id == id)?;
        let job = tenant.jobs.remove(i)?;
        self.pending -= job.pending();
        if tenant.jobs.is_empty() {
            self.tenants.remove(&key);
            self.active.retain(|k| *k != key);
        }
        Some(job)
    }
    fn emit(
        &mut self,
        cx: &mut Context<'_>,
        ready: [bool; 2],
        buf: &mut Vec<u8>,
        tail: usize,
    ) -> Option<usize> {
        let mut blocked = 0;
        while blocked < self.active.len() {
            let key = self.active[0];
            let a = self.tenants.get_mut(&key).unwrap();
            if a.deficit <= 0 {
                a.deficit += QUANTUM as isize;
                self.active.rotate_left(1);
                blocked = 0;
                continue;
            }
            let job = a.jobs.front_mut().unwrap();
            let lane = job.lane;
            let before = job.pending();
            let offset = buf.len();
            if ready[lane]
                && let Poll::Ready(done) = job.poll(cx, buf, tail)
            {
                self.pending -= before - job.pending();
                a.deficit -= (buf.len() - offset) as isize;
                if done {
                    if let Some(timing) = &job.timing {
                        timing
                            .max_us
                            .fetch_max(job.at.elapsed().as_micros() as u64, Relaxed);
                        timing.count.fetch_add(1, Relaxed);
                    }
                    self.pending -= job.pending();
                    a.jobs.pop_front();
                    if a.jobs.is_empty() {
                        self.tenants.remove(&key);
                        self.active.pop_front();
                    }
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
pub struct Traffic {
    samples: VecDeque<(Instant, usize)>,
    bytes: usize,
}

impl Traffic {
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

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Refusal {
    Uplink,
    Downlink,
    Inner,
    Recovery,
    Deadline,
}

#[derive(Default)]
pub struct Queue {
    small: Class,
    large: Class,
    control: VecDeque<(usize, Frame)>,
    // Hundredths of a byte owed to bulk while both classes are busy.
    debt: isize,
}
impl Queue {
    pub fn pending(&self) -> [usize; 2] {
        [self.small.pending, self.large.pending]
    }

    pub fn full(
        &self,
        key: i64,
        size: usize,
        limit: usize,
        now: Instant,
        deadline: Instant,
        guaranteed: usize,
    ) -> Option<Refusal> {
        if self.control.len() >= MAX_IN_FLIGHT || self.small.pending > limit {
            return Some(Refusal::Uplink);
        }
        if size <= SMALL_UPLOAD {
            return None;
        }
        // FIFO within a tenant. Each competing tenant can spend only
        // its DRR credit plus one quantum per further round before our OPEN.
        let tenants = &self.large.tenants;
        let (own, credit) = tenants.get(&key).map_or((0, QUANTUM as isize), |a| {
            (a.jobs.iter().map(Job::pending).sum::<usize>(), a.deficit)
        });
        let needed = (own as isize + 1 - credit).max(0) as usize;
        let allowance = needed.next_multiple_of(QUANTUM);
        let mut ahead = self.small.pending + own;
        let mut earliest = deadline;
        for (&other, tenant) in tenants {
            let mut pending = 0;
            for job in &tenant.jobs {
                earliest = earliest.min(job.deadline);
                pending += job.pending();
            }
            if other != key {
                let share = (tenant.deficit + allowance as isize).max(0) as usize;
                // DRR can overdraw by the last indivisible frame.
                if share > 0 {
                    let head = &tenant.jobs[0];
                    let overshoot = head
                        .open
                        .as_ref()
                        .map_or(MAX_BODY_FRAME, |open| open.len().max(MAX_BODY_FRAME));
                    ahead += pending.min(share + overshoot);
                }
            }
        }
        // Even if small traffic never subsides, leave enough service to
        // drain ALL admitted bytes by the earliest outstanding deadline.
        let budget =
            earliest.saturating_duration_since(now).as_millis() * guaranteed as u128 / 1000;
        if ahead > limit {
            Some(Refusal::Uplink)
        } else {
            ((self.large.pending + size) as u128 > budget).then_some(Refusal::Deadline)
        }
    }
    pub fn submit(&mut self, key: i64, job: Job) {
        (if job.pending() <= SMALL_UPLOAD {
            &mut self.small
        } else {
            &mut self.large
        })
        .push(key, job);
    }
    pub fn activate(
        &mut self,
        key: i64,
        open: Frame,
        remaining: usize,
        stream: BoxStream<'static, io::Result<Frame>>,
    ) -> io::Result<()> {
        let job = self
            .large
            .tenants
            .get_mut(&key)
            .and_then(|a| a.jobs.iter_mut().find(|j| j.id == open.1))
            .ok_or_else(crate::invalid)?;
        crate::ensure(
            job.open.as_ref().is_some_and(|f| f.0 == RESERVE)
                && remaining + open.len() <= job.remaining,
        )?;
        self.large.pending -= job.remaining - (remaining + open.len());
        job.open = Some(open);
        job.remaining = remaining;
        job.stream = stream;
        Ok(())
    }
    // False tells the router to abort the stream, including its inner reader.
    pub fn cancel(&mut self, key: i64, id: u64, lane: usize, tail: usize) -> bool {
        for class in [&mut self.small, &mut self.large] {
            if let Some(a) = class.tenants.get_mut(&key)
                && let Some(job) = a.jobs.iter_mut().find(|j| j.id == id)
            {
                if job.pending() > tail {
                    return false;
                }
                if job.open.is_some() {
                    job.cancelled = true;
                    return true;
                }
                break;
            }
        }
        self.control
            .push_back((lane, Frame::control(CANCEL, id, &[])));
        true
    }
    pub fn remove(&mut self, key: i64, id: u64, lane: usize, disconnected: bool) {
        let job = self
            .small
            .remove(key, id)
            .or_else(|| self.large.remove(key, id));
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
    pub fn deadline(&self, now: Instant) -> Option<Instant> {
        if !self.control.is_empty() || self.small.pending + self.large.pending >= FLUSH_BYTES {
            return Some(now);
        }
        self.small
            .tenants
            .values()
            .chain(self.large.tenants.values())
            .filter_map(|a| a.jobs.front().map(|job| job.at + FLUSH))
            .min()
    }
    pub fn batch(
        &mut self,
        cx: &mut Context<'_>,
        ready: [bool; 2],
        buf: &mut Vec<u8>,
        bulk: [bool; 2],
        percent: usize,
        tail: usize,
    ) -> Option<usize> {
        if let Some(i) = self.control.iter().position(|(l, _)| ready[*l]) {
            let (lane, frame) = self.control.remove(i).unwrap();
            frame.write(buf);
            return Some(lane);
        }
        // A continuously busy priority lane may never regain the entire
        // send window. Give owed bulk the same credit threshold as small.
        let share = percent as isize;
        let owed = self.debt >= share * QUANTUM as isize;
        if owed && let Some(lane) = self.large.emit(cx, ready, buf, tail) {
            self.debt -= (100 - share) * buf.len() as isize;
            return Some(lane);
        }
        let mut lane = None;
        let mut allowed = ready;
        while buf.len() < QUANTUM {
            let Some(l) = self.small.emit(cx, allowed, buf, tail) else {
                break;
            };
            lane = Some(l);
            allowed[1 - l] = false;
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
        let lane = self.large.emit(cx, bulk, buf, tail)?;
        self.debt = 0;
        Some(lane)
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use bytes::Bytes;
    use futures_util::{StreamExt, stream};

    fn job(id: u64, lane: usize, n: usize) -> Job {
        let mut frames = vec![];
        for chunk in vec![1; n].chunks(QUANTUM) {
            frames.push(Frame(BODY, id, Bytes::copy_from_slice(chunk)));
        }
        frames.push(Frame::control(END, id, &[]));
        Job {
            lane,
            id,
            open: Some(Frame::control(OPEN, id, b"a")),
            remaining: frames.iter().map(Frame::len).sum(),
            at: Instant::now(),
            deadline: Instant::now() + Duration::from_secs(119),
            cancelled: false,
            timing: None,
            stream: stream::iter(frames.into_iter().map(Ok)).boxed(),
        }
    }
    fn full(q: &Queue, key: i64, size: usize, limit: usize) -> bool {
        let now = Instant::now();
        q.full(
            key,
            size,
            limit,
            now,
            now + Duration::from_secs(119),
            1_012_500,
        )
        .is_some()
    }
    fn batch(q: &mut Queue, ready: [bool; 2]) -> Vec<Frame> {
        let mut buf = vec![];
        q.batch(
            &mut Context::from_waker(std::task::Waker::noop()),
            ready,
            &mut buf,
            ready,
            30,
            1 << 20,
        );
        let mut frames = Frames::default();
        frames.push(&buf);
        std::iter::from_fn(|| frames.next().unwrap()).collect()
    }
    #[tokio::test(start_paused = true)]
    async fn admission_tracks_drr_turns_and_protects_earlier_deadlines() {
        let mut q = Queue::default();
        let mut huge = job(1, 0, QUANTUM * 3);
        huge.remaining = 100_000_000;
        q.submit(1, huge);
        assert_eq!(batch(&mut q, [true; 2])[0].0, OPEN);
        assert!(full(&q, 1, 1_000_000, 337500));
        assert!(!full(&q, 2, 1_000_000, 337500));
        assert!(full(&q, 2, 30_000_000, 337500));
        q.submit(2, job(2, 1, 1_000_000));
        let start = Instant::now();
        loop {
            let frames = batch(&mut q, [true; 2]);
            assert!(!frames.is_empty());
            if frames[0].1 == 2 {
                assert_eq!(frames[0].0, OPEN);
                break;
            }
            tokio::time::advance(Duration::from_secs_f64(frames[0].len() as f64 / 3_375_000.))
                .await;
        }
        assert!(start.elapsed() < Duration::from_millis(100));
        q.submit(3, job(3, 0, 140000));
        // The tenant's own FIFO fits in 100 ms. Sharing turns with two
        // other tenants while it drains no longer does.
        assert!(full(&q, 3, 1_000_000, 337500));
        tokio::time::advance(Duration::from_secs(30)).await;
        assert!(full(&q, 4, 1_000_000, 337500));
    }

    #[test]
    fn inline_cancel_before_control_still_aborts_and_drops_the_large_body() {
        let mut q = Queue::default();
        let mut large = job(1, 0, 2 << 20);
        large.stream = stream::iter([Ok(Frame::control(CANCEL, 1, &[]))])
            .chain(large.stream)
            .boxed();
        q.submit(1, large);
        assert_eq!(batch(&mut q, [true; 2])[0].0, OPEN);
        let aborted = batch(&mut q, [true; 2]);
        assert_eq!((aborted[0].0, aborted[1].0), (CANCEL, END));
        assert_eq!(aborted[1].2.as_ref(), [1]);
        assert_eq!(q.large.pending, 0);
        assert!(batch(&mut q, [true; 2]).is_empty());
    }

    #[test]
    fn stalled_bulk_cannot_bank_a_burst_ahead_of_small_requests() {
        let mut q = Queue::default();
        q.submit(1, job(1, 0, 500_000));
        for id in 2..40 {
            q.submit(2, job(id, 1, QUANTUM - 64));
            assert_eq!(batch(&mut q, [false, true])[0].1, id);
        }
        q.submit(2, job(40, 1, 1000));
        let mut bulk = 0;
        loop {
            let frames = batch(&mut q, [true; 2]);
            if frames[0].1 == 40 {
                break;
            }
            bulk += frames.iter().map(Frame::len).sum::<usize>();
            assert!(bulk <= 2 * QUANTUM);
        }
        assert!(bulk > 0);
    }

    #[test]
    fn sustained_small_backlog_leaves_bulk_its_byte_share_even_on_partial_credit() {
        let mut q = Queue::default();
        q.submit(1, job(1, 0, 2_000_000));
        let mut large = 0;
        let mut total = 0;
        for id in 2..202 {
            if q.small.pending < SMALL_UPLOAD {
                q.submit(2, job(id, 0, 21000));
            }
            let mut buf = vec![];
            let lane = q.batch(
                &mut Context::from_waker(std::task::Waker::noop()),
                [true; 2],
                &mut buf,
                [false; 2],
                30,
                1 << 20,
            );
            assert_eq!(lane, Some(0));
            total += buf.len();
            if buf[1] == 1 {
                large += buf.len();
            }
        }
        assert!(large.abs_diff(total * 3 / 10) < 2 * QUANTUM);
    }

    #[test]
    fn small_preempts_large_and_saturated_lane_cannot_block_other_lane() {
        let mut q = Queue::default();
        q.submit(1, job(1, 0, 500000));
        assert_eq!(batch(&mut q, [true, true])[0].1, 1);
        assert!(full(&q, 1, SMALL_UPLOAD + 1, 375000));
        assert!(!full(&q, 1, SMALL_UPLOAD, 0));
        q.submit(1, job(2, 0, 500));
        q.submit(2, job(3, 1, 500));
        assert_eq!(
            batch(&mut q, [false, true])
                .iter()
                .map(|f| f.1)
                .collect::<Vec<_>>(),
            [3, 3, 3]
        );
        assert_eq!(
            batch(&mut q, [true, true])
                .iter()
                .map(|f| f.1)
                .collect::<Vec<_>>(),
            [2, 2, 2]
        );
        q.remove(1, 1, 0, true);
        assert!(!full(&q, 1, SMALL_UPLOAD + 1, 0));
        for tag in [CANCEL, END] {
            assert_eq!(batch(&mut q, [true, true])[0].0, tag)
        }
    }

    #[test]
    fn no_bulk_reads_when_only_priority_has_credit() {
        let mut q = Queue::default();
        q.submit(1, job(1, 0, 500000));
        let mut buf = vec![];
        let mut cx = Context::from_waker(std::task::Waker::noop());
        assert!(
            q.batch(&mut cx, [true, true], &mut buf, [false, true], 30, 1 << 20)
                .is_none()
        );
        assert!(buf.is_empty());
        q.submit(2, job(2, 0, 1024));
        assert_eq!(
            q.batch(&mut cx, [true, true], &mut buf, [false, true], 30, 1 << 20),
            Some(0)
        );
        let mut frames = Frames::default();
        frames.push(&buf);
        for tag in [OPEN, BODY, END] {
            let frame = frames.next().unwrap().unwrap();
            assert_eq!((frame.0, frame.1), (tag, 2));
        }
        assert!(frames.next().unwrap().is_none());
        assert_eq!(batch(&mut q, [true, true])[0].1, 1);
    }
    #[test]
    fn drr_interleaves_by_bytes_not_request_count() {
        let mut q = Queue::default();
        for id in 1..1601 {
            q.submit(1, job(id, 0, 500));
        }
        for id in 1601..1614 {
            q.submit(2, job(id, 0, 61000));
        }
        let mut bytes = [0usize; 2];
        while q.small.pending > 0 {
            let frames = batch(&mut q, [true, true]);
            assert!(!frames.is_empty());
            for frame in frames {
                bytes[usize::from(frame.1 > 1600)] += frame.len();
                if bytes.iter().sum::<usize>() < 1_500_000 {
                    assert!(bytes[0].abs_diff(bytes[1]) <= 2 * QUANTUM);
                }
            }
        }
        assert!(bytes.iter().all(|n| *n > 790000));
    }

    #[tokio::test(start_paused = true)]
    async fn bandwidth_and_downlink_limits() {
        let mut q = Queue::default();
        let now = Instant::now();
        q.submit(1, job(1, 0, 240000));
        assert!(!full(&q, 1, SMALL_UPLOAD + 1, 375000));
        assert!(full(&q, 1, SMALL_UPLOAD + 1, 187500));
        let mut traffic = Traffic::default();
        traffic.add(now, 3750000);
        assert_eq!(traffic.recent(now), 3750000);
        tokio::time::advance(Duration::from_secs(1)).await;
        assert_eq!(traffic.recent(Instant::now()), 0);
    }
}
