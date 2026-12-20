//! Check the inner's worker gauges and reply counters without a worker process.
use super::*;

#[test]
fn replies_count_by_outcome_and_gauges_count_held_permits() {
    let counters = Counters::default();
    for (tag, data) in [
        (BASE, &[][..]),
        (MISS, &[]),
        (CLOSE, &[OK]),
        (CLOSE, &[crate::reason::Reason::InnerReaders.code()]),
        (CLOSE, &[crate::reason::Reason::InnerIpc.code()]),
        (CLOSE, &[FAILED]),
        (CLOSE, &[OK]),
        (READY, &[]),
    ] {
        counters.record(tag, data);
    }
    // Any capacity reason counts as full; FAILED does not.
    let replies = counters.replies.each_ref().map(|n| n.load(Relaxed));
    assert_eq!(replies, [1, 1, 2, 2, 1]);

    let inner = Inner::new(vec![]);
    let _readers = inner.readers.clone().try_acquire_many_owned(3).unwrap();
    let _streams = inner.streams.clone().try_acquire_many_owned(2).unwrap();
    let sample = Sample::capture(&inner, &crate::budget::WaitingPool::new(1));
    assert_eq!((sample.readers, sample.streams), (3, 2));

    // Only online lanes contribute their queue budget.
    let memory = crate::budget::InnerMemory::default();
    let live = Live {
        lanes: [true, false],
        ..Default::default()
    };
    let report = live.report(&counters, 1, false, memory);
    assert_eq!(
        report.status["budgets"]["lane_queues"]["limit_bytes"],
        memory.lane
    );
}
