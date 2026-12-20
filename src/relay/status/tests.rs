//! Count caller-visible outcomes from the response head, data and drop.
use super::*;

// [complete, relay_slots, relay_link_lost, cancelled]
fn counts(totals: &Outcomes) -> [u64; 4] {
    [
        totals.complete.load(Relaxed),
        totals.failures.get(Reason::RelaySlots),
        totals.failures.get(Reason::RelayLinkLost),
        totals.cancelled.load(Relaxed),
    ]
}

fn attempt(totals: &Arc<Outcomes>) -> Completion {
    Completion::new(totals.clone(), AttemptId(7), 3)
}

#[test]
fn outcomes_follow_the_error_kind_and_the_bytes_the_caller_got() {
    let totals = Arc::new(Outcomes::default());
    let error = attempt(&totals)
        .fail(Cause::new(Reason::RelaySlots), 5)
        .unwrap_err();
    assert_eq!(
        (
            error.attempt(),
            error.reason(),
            error.outcome(),
            error.stream
        ),
        (AttemptId(7), Some(Reason::RelaySlots), Outcome::Full, 5)
    );
    for _ in 0..2 {
        let _ = attempt(&totals).fail(Cause::new(Reason::RelayLinkLost), 0);
    }
    assert_eq!(counts(&totals), [0, 1, 2, 0]);
    // A HEAD reply or a 204/304 has no body: done at the head, whatever
    // Content-Length says.
    let with_length = |status: u16| {
        http::Response::builder()
            .status(status)
            .header("content-length", "5")
            .body(())
            .unwrap()
    };
    for (head, status) in [(true, 200), (false, 204), (false, 304)] {
        attempt(&totals).head(head, &with_length(status));
    }
    assert_eq!(counts(&totals), [3, 1, 2, 0]);
    // A body is complete only after its last byte; the first byte is timed once.
    let mut body = attempt(&totals);
    body.head(false, &with_length(200));
    let now = Instant::now();
    body.data(now, 0);
    assert_eq!(totals.first.count(), 0);
    body.data(now, 2);
    body.data(now, 3);
    assert_eq!(totals.first.count(), 1);
    drop(body);
    let mut short = attempt(&totals);
    short.head(false, &with_length(200));
    short.data(now, 4);
    drop(short);
    assert_eq!(counts(&totals), [4, 1, 2, 1]);
    // An attempt counts once: a later failure after completion is ignored.
    let mut done = attempt(&totals);
    done.finish(now);
    let _ = done.error(Cause::new(Reason::RelaySlots), 0);
    let _ = attempt(&totals).cancel();
    assert_eq!(counts(&totals), [5, 1, 2, 2]);
}
