//! Check scheduling and cancellation independently of h2 socket readiness.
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
        tokio::time::advance(Duration::from_secs_f64(frames[0].len() as f64 / 3_375_000.)).await;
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
fn stalled_large_upload_cannot_bank_a_burst_ahead_of_small_requests() {
    let mut q = Queue::default();
    q.submit(1, job(1, 0, 500_000));
    for id in 2..40 {
        q.submit(2, job(id, 1, QUANTUM - 64));
        assert_eq!(batch(&mut q, [false, true])[0].1, id);
    }
    q.submit(2, job(40, 1, 1000));
    let mut large_bytes = 0;
    loop {
        let frames = batch(&mut q, [true; 2]);
        if frames[0].1 == 40 {
            break;
        }
        large_bytes += frames.iter().map(Frame::len).sum::<usize>();
        assert!(large_bytes <= 2 * QUANTUM);
    }
    assert!(large_bytes > 0);
}

#[test]
fn sustained_small_backlog_leaves_large_uploads_their_byte_share_even_on_partial_credit() {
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
fn no_large_upload_reads_when_only_priority_has_credit() {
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
    let mut traffic = DownlinkWindow::default();
    traffic.add(now, 3750000);
    assert_eq!(traffic.recent(now), 3750000);
    tokio::time::advance(Duration::from_secs(1)).await;
    assert_eq!(traffic.recent(Instant::now()), 0);
}
