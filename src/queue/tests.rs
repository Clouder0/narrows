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
        wake: Default::default(),
        lane,
        id,
        open: Some(Frame::control(OPEN, id, b"a")),
        remaining: frames.iter().map(Frame::len).sum(),
        at: Instant::now(),
        deadline: Instant::now() + Duration::from_secs(119),
        cancelled: false,
        tail: 1 << 20,
        // As if the inner had granted it all; window tests set their own.
        credit: usize::MAX,
        held: None,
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
    // A tenant's own 100 MB upload does not refuse its next upload.
    assert!(!full(&q, 1, 1_000_000, 337500));
    assert!(!full(&q, 2, 1_000_000, 337500));
    // Another tenant gets its equal share of the 120 MB deadline budget,
    // not the rest of it.
    assert!(!full(&q, 2, 30_000_000, 337500));
    assert!(full(&q, 2, 70_000_000, 337500));
    q.submit(2, job(2, 1, 1_000_000));
    // Beyond its equal share, tenant 1 still takes budget nobody uses.
    assert!(!full(&q, 1, 10_000_000, 337500));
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
    // 30 s later the earliest deadline leaves 90 MB for 101 MB queued:
    // tenant 1, beyond its share, gets nothing more, while a newcomer still
    // gets its share of the budget by its own deadline, 120 MB away.
    tokio::time::advance(Duration::from_secs(30)).await;
    assert!(full(&q, 1, 1_000_000, 337500));
    assert!(!full(&q, 4, 35_000_000, 337500));
    assert!(full(&q, 4, 50_000_000, 337500));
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
    // Its own started upload holds a new one back by one BODY frame.
    let turn = q.large.tenants[&1].jobs[0].turn();
    assert_eq!(turn, Frame::encoded_len(1, MAX_BODY_FRAME));
    assert!(full(&q, 1, SMALL_UPLOAD + 1, turn - 1));
    assert!(!full(&q, 1, SMALL_UPLOAD + 1, turn));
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
        q.batch(&mut cx, [true, true], &mut buf, [false, true], 30)
            .is_none()
    );
    assert!(buf.is_empty());
    q.submit(2, job(2, 0, 1024));
    assert_eq!(
        q.batch(&mut cx, [true, true], &mut buf, [false, true], 30),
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

#[test]
fn downlink_window_keeps_one_sample_per_millisecond_for_one_second() {
    let mut window = DownlinkWindow::default();
    let t0 = Instant::now();
    let ms = Duration::from_millis;
    window.add(t0, 1);
    window.add(t0 + Duration::from_micros(500), 2);
    window.add(t0 + ms(1), 4);
    window.add(t0 + ms(500), 8);
    assert_eq!(window.samples.len(), 3);
    assert_eq!(window.recent(t0 + ms(999)), 15);
    assert_eq!(window.recent(t0 + ms(1000)), 12);
    assert_eq!(window.recent(t0 + ms(1001)), 8);
    assert_eq!(window.recent(t0 + ms(1500)), 0);
}

#[test]
fn a_relay_frame_beyond_its_reservation_truncates_the_upload() {
    // An END one byte too long, the exact size without END, or a BODY
    // longer than what is left all end the upload with CANCEL and END(1)
    // instead of passing the frame on.
    let body = || Frame(BODY, 1, vec![1; 100].into());
    for (last, short, passed) in [(END, 1, 1), (BODY, 0, 1), (END, body().len() + 2, 0)] {
        let mut q = Queue::default();
        let mut upload = job(1, 0, 100);
        let frames = [body(), Frame::control(last, 1, &[])];
        upload.remaining = frames.iter().map(Frame::len).sum::<usize>() - short;
        upload.stream = stream::iter(frames.map(Ok)).boxed();
        q.submit(1, upload);
        let out = batch(&mut q, [true; 2]);
        let tags: Vec<_> = out.iter().map(|f| f.0).collect();
        let expected = [&[OPEN, BODY][..1 + passed], &[CANCEL, END]].concat();
        assert_eq!(tags, expected, "{last} {short}");
        assert_eq!(out.last().unwrap().2.as_ref(), [1]);
    }
}

#[test]
fn inline_cancel_within_the_tail_lets_the_body_finish() {
    let mut q = Queue::default();
    let mut upload = job(1, 0, 100);
    upload.tail = upload.remaining;
    upload.stream = stream::iter([Ok(Frame::control(CANCEL, 1, &[]))])
        .chain(upload.stream)
        .boxed();
    q.submit(1, upload);
    let out = batch(&mut q, [true; 2]);
    let tags: Vec<_> = out.iter().map(|f| f.0).collect();
    assert_eq!(tags, [OPEN, CANCEL, BODY, END]);
    assert!(out[3].2.is_empty());
}

#[test]
fn a_tenants_uploads_share_its_turns_and_skip_one_without_a_body() {
    let mut q = Queue::default();
    // Upload 1 is admitted but its relay body has not arrived.
    let mut waiting = job(1, 0, 5 * QUANTUM);
    waiting.stream = stream::pending().boxed();
    q.submit(1, waiting);
    q.submit(1, job(2, 0, 5 * QUANTUM));
    q.submit(1, job(3, 0, 5 * QUANTUM));
    let sent: Vec<(u8, u64)> = (0..9)
        .flat_map(|_| batch(&mut q, [true; 2]))
        .map(|f| (f.0, f.1))
        .collect();
    assert_eq!(
        sent,
        [
            (OPEN, 1),
            (OPEN, 2),
            (OPEN, 3),
            (BODY, 2),
            (BODY, 3),
            (BODY, 2),
            (BODY, 3),
            (BODY, 2),
            (BODY, 3)
        ]
    );
}

#[test]
fn a_body_beyond_the_upload_window_waits_for_a_grant() {
    let mut q = Queue::default();
    let mut large = job(1, 0, 5 * QUANTUM);
    // Room for exactly two BODY pieces.
    let piece = crate::upload::piece_cost(&[1; QUANTUM]);
    large.credit = 2 * piece;
    q.submit(1, large);
    q.submit(2, job(2, 0, 5 * QUANTUM));
    let sent = |q: &mut Queue| -> Vec<(u8, u64)> {
        (0..8)
            .flat_map(|_| batch(q, [true; 2]))
            .map(|f| (f.0, f.1))
            .collect()
    };
    let first = sent(&mut q);
    assert_eq!(first.iter().filter(|&&f| f == (BODY, 1)).count(), 2);
    assert!(first.contains(&(BODY, 2)), "the other upload keeps moving");
    assert_eq!(q.large.tenants[&1].jobs[0].credit, 0);
    q.grant(1, 1, piece - 1);
    assert!(!sent(&mut q).contains(&(BODY, 1)), "one byte short");
    q.grant(1, 1, 1);
    assert_eq!(sent(&mut q).iter().filter(|&&f| f == (BODY, 1)).count(), 1);
    // A grant for a stream the queue no longer holds changes nothing.
    q.grant(1, 99, piece);
    q.grant(3, 1, piece);
}

#[test]
fn a_new_tenant_gets_its_quantum_on_its_first_turn() {
    let mut q = Queue::default();
    q.submit(1, job(1, 0, 3 * QUANTUM));
    let first = batch(&mut q, [true; 2]);
    assert!(first.iter().all(|f| f.1 == 1));
    q.submit(2, job(2, 0, 100));
    assert_eq!(batch(&mut q, [true; 2])[0].1, 2);
}

#[test]
fn a_tenant_alone_may_fill_the_deadline_budget_but_others_keep_an_equal_share() {
    // 119 s at 1.0125 MB/s: a 120.5 MB budget, in 5 MB uploads.
    const SIZE: usize = 5_000_000;
    let mut q = Queue::default();
    let mut id = 0;
    let mut fill = |q: &mut Queue, tenant| {
        let mut admitted = 0;
        while !full(q, tenant, SIZE, usize::MAX) {
            id += 1;
            let mut upload = job(id, 1, QUANTUM);
            upload.remaining = SIZE;
            q.submit(tenant, upload);
            admitted += 1;
        }
        admitted
    };
    assert_eq!(fill(&mut q, 1), 24);
    // Each newcomer is admitted up to budget / waiting tenants, and the
    // tenant that filled the budget alone gets nothing more meanwhile.
    assert_eq!(fill(&mut q, 2), 12);
    assert_eq!(fill(&mut q, 3), 8);
    assert!(full(&q, 1, SIZE, usize::MAX));
    assert_eq!(
        q.full(
            1,
            SIZE,
            usize::MAX,
            Instant::now(),
            Instant::now() + Duration::from_secs(119),
            1_012_500
        ),
        Some(Reason::OuterDeadlineAdmit)
    );
}

#[test]
fn admission_counts_competing_drr_credit_and_the_deadline_budget_exactly() {
    let now = Instant::now();
    let deadline = now + Duration::from_secs(1);
    let full = |q: &Queue, limit, guaranteed| q.full(2, 100_000, limit, now, deadline, guaranteed);
    let mut q = Queue::default();
    q.submit(1, job(1, 0, 400_000));
    q.submit(2, job(2, 1, 100_000));
    // Three more uploads of tenant 2, each one quantum short of a frame.
    for id in 3..6 {
        q.submit(2, job(id, 1, 100_000));
    }
    let other = q.large.tenants[&1].jobs[0].pending();
    // Each own upload sends one frame (here its OPEN) before ours.
    let own: usize = q.large.tenants[&2].jobs.iter().map(Job::turn).sum();
    assert_eq!(own, 4 * Frame::control(OPEN, 2, b"a").len());
    // Tenant 1 may spend its credit plus one quantum per round tenant 2
    // still needs, plus one indivisible BODY frame, before tenant 2's OPEN.
    let allowance = (own + 1).saturating_sub(QUANTUM).next_multiple_of(QUANTUM);
    let ahead = own + (QUANTUM + allowance + Frame::encoded_len(1, MAX_BODY_FRAME)).min(other);
    assert!(ahead < other);
    let budget = q.large.pending + 100_000;
    assert_eq!(full(&q, ahead, budget), None);
    assert_eq!(full(&q, ahead - 1, budget), Some(Reason::OuterLargeBacklog));
    // All admitted large bytes must drain by the earliest deadline.
    assert_eq!(
        full(&q, ahead, budget - 1),
        Some(Reason::OuterDeadlineAdmit)
    );
    // Small backlog over the limit refuses even a small upload.
    let small = q.small.pending;
    q.submit(3, job(3, 0, 100));
    assert_eq!(
        q.full(3, 100, small, now, deadline, budget),
        Some(Reason::OuterSmallBacklog)
    );
}

#[test]
fn open_after_reserve_releases_the_unused_reservation() {
    let mut q = Queue::default();
    let mut reserved = job(1, 0, 100_000);
    reserved.open = Some(Frame::control(RESERVE, 1, &[]));
    reserved.remaining = 200_000;
    q.submit(1, reserved);
    assert_eq!(q.large.pending, 200_000);
    let open = Frame::control(OPEN, 1, b"abc");
    let total = open.len() + 100_000;
    q.activate(1, open, 100_000, stream::empty().boxed())
        .unwrap();
    assert_eq!(q.large.pending, total);
    // An OPEN may not exceed its reservation, counting its own frame.
    let mut reserved = job(1, 0, 100_000);
    reserved.id = 2;
    reserved.open = Some(Frame::control(RESERVE, 2, &[]));
    reserved.remaining = 200_000;
    q.submit(1, reserved);
    let open = Frame::control(OPEN, 2, b"abc");
    let over = 200_000 - open.len() + 1;
    assert!(q.activate(1, open, over, stream::empty().boxed()).is_err());
}

#[test]
fn controls_for_an_offline_lane_are_dropped() {
    let mut q = Queue::default();
    // A disconnected relay's unknown stream still gets a CANCEL queued.
    q.remove(1, 1, 0, true);
    assert!(!q.is_empty());
    q.offline(0);
    assert!(q.is_empty());
    assert!(batch(&mut q, [true; 2]).is_empty());
}

#[test]
fn a_batch_stops_at_exactly_one_quantum() {
    let mut q = Queue::default();
    // OPEN (4 bytes), one BODY with a two-byte length (n + 4) and END (3).
    let exact = job(1, 0, QUANTUM - 11);
    assert_eq!(exact.pending(), QUANTUM);
    q.submit(1, exact);
    q.submit(2, job(2, 0, 100));
    assert!(batch(&mut q, [true; 2]).iter().all(|f| f.1 == 1));
    assert!(batch(&mut q, [true; 2]).iter().all(|f| f.1 == 2));
}

#[test]
fn large_uploads_are_owed_a_turn_only_after_their_share_of_a_quantum() {
    let mut q = Queue::default();
    q.submit(1, job(1, 0, 200_000));
    q.submit(2, job(2, 0, 1000));
    q.submit(3, job(3, 1, 1000));
    // A batch stays on one lane. Each small batch adds 30 (percent) per
    // byte to the debt; one thousand-byte batch is far below 30 quanta,
    // so the small upload on the other lane still goes first.
    assert!(batch(&mut q, [true; 2]).iter().all(|f| f.1 == 2));
    assert!(batch(&mut q, [true; 2]).iter().all(|f| f.1 == 3));
    assert_eq!(batch(&mut q, [true; 2])[0].1, 1);
}

// Uploads waiting for their relay body cost no poll on
// another upload's turn until their body wakes them.
#[test]
fn a_turn_polls_only_uploads_that_were_woken() {
    let polls = Arc::new(std::sync::atomic::AtomicUsize::new(0));
    let (tx, mut rx) = tokio::sync::mpsc::unbounded_channel::<io::Result<Frame>>();
    let mut q = Queue::default();
    // 100 uploads whose bodies never arrive, ahead of one that streams.
    for id in 1..=100 {
        let mut waiting = job(id, 0, 1);
        let polls = polls.clone();
        waiting.stream = stream::poll_fn(move |_| {
            polls.fetch_add(1, Relaxed);
            Poll::Pending
        })
        .boxed();
        waiting.open = None;
        q.submit(1, waiting);
    }
    let mut frames: Vec<_> = (0..40)
        .map(|_| Frame(BODY, 101, Bytes::from(vec![1; QUANTUM])))
        .collect();
    frames.push(Frame::control(END, 101, &[]));
    let mut busy = job(101, 0, 0);
    busy.open = None;
    busy.remaining = frames.iter().map(Frame::len).sum();
    busy.stream = stream::poll_fn(move |cx| rx.poll_recv(cx)).boxed();
    q.submit(1, busy);
    for frame in frames {
        tx.send(Ok(frame)).unwrap();
        let sent = batch(&mut q, [true; 2]);
        assert!(sent.iter().any(|f| f.1 == 101), "{sent:?}");
    }
    // Each waiting upload was polled once, when it first had a turn.
    assert_eq!(polls.load(Relaxed), 100);
}

#[tokio::test(start_paused = true)]
async fn large_batch_drains_ready_turns_on_one_lane_without_waiting_for_more() {
    let mut q = Queue::default();
    let (tx, mut rx) = tokio::sync::mpsc::channel(3);
    let mut large = job(1, 1, 500_000);
    large.stream = stream::poll_fn(move |cx| rx.poll_recv(cx)).boxed();
    q.submit(1, large);
    assert_eq!(batch(&mut q, [true; 2])[0].0, OPEN);
    q.submit(2, job(2, 0, 500_000));
    let start = Instant::now();
    for byte in 1..=3 {
        tx.try_send(Ok(Frame(BODY, 1, vec![byte].into()))).unwrap();
    }
    let sent = batch(&mut q, [true; 2]);
    assert_eq!(sent.len(), 3);
    for (i, frame) in sent.iter().enumerate() {
        assert_eq!(
            (frame.0, frame.1, &frame.2[..]),
            (BODY, 1, &[i as u8 + 1][..])
        );
    }
    assert_eq!(start.elapsed(), Duration::ZERO);
    assert_eq!(batch(&mut q, [true; 2])[0].1, 2);
}

#[tokio::test(start_paused = true)]
async fn large_batch_leaves_priority_credit_after_a_maximum_open_and_cancel() {
    // Widest OPEN and CANCEL have 14 and 12 bytes of framing.
    for (before, combined) in [(QUANTUM - 26, true), (QUANTUM - 25, false)] {
        let mut q = Queue::default();
        let mut first = job(1, 1, 500_000);
        first.open = None;
        let body = Frame(BODY, 1, vec![1; before - 4].into());
        assert_eq!(body.len(), before);
        first.stream = stream::iter([Ok(body)]).boxed();
        q.submit(1, first);
        let mut next = job(u64::MAX, 1, 500_000);
        next.open = Some(Frame(OPEN, u64::MAX, vec![0; MAX_FRAME].into()));
        next.cancelled = true;
        q.submit(1, next);
        let sent = batch(&mut q, [true; 2]);
        assert_eq!(sent.len(), if combined { 3 } else { 1 });
        assert!(sent.iter().map(Frame::len).sum::<usize>() + QUANTUM <= crate::outer::SEND_WINDOW);
        let end = if combined {
            &sent[1..]
        } else {
            &batch(&mut q, [true; 2])[..]
        };
        assert_eq!((end[0].0, end[1].0), (OPEN, CANCEL));
    }
}

fn ready_body(id: u64, lane: usize, payload: usize) -> Job {
    let mut upload = job(id, lane, 1);
    upload.open = None;
    upload.remaining = 8 << 20;
    let data = Bytes::from(vec![1; payload]);
    upload.stream = stream::repeat_with(move || Ok(Frame(BODY, id, data.clone()))).boxed();
    upload
}

#[tokio::test(start_paused = true)]
async fn large_batches_preserve_byte_shares_after_lane_recovery() {
    // An earlier upload is still on the fallback lane.
    let mut q = Queue::default();
    q.submit(1, ready_body(1, 1, 1000));
    q.submit(2, ready_body(2, 0, MAX_BODY_FRAME - 4));
    let mut served = [0usize; 2];
    for _ in 0..64 {
        for frame in batch(&mut q, [true; 2]) {
            served[frame.1 as usize - 1] += frame.len();
        }
    }
    assert!(served[0].abs_diff(served[1]) <= 2 * QUANTUM, "{served:?}");
}

#[tokio::test(start_paused = true)]
async fn a_pending_small_body_limits_a_large_batch_to_one_turn() {
    let mut q = Queue::default();
    q.submit(1, ready_body(1, 1, 4000));
    let mut small = job(2, 0, 500);
    small.open = None;
    small.stream = stream::pending().boxed();
    q.submit(2, small);
    let sent = batch(&mut q, [true; 2]);
    assert_eq!(sent.len(), 1);
    assert_eq!(sent[0].1, 1);
}
