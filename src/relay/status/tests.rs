//! Count caller-visible outcomes from the response head, data and drop.
use super::*;

fn counts(totals: &Outcomes) -> [u64; 4] {
    totals.counts.each_ref().map(|n| n.load(Relaxed))
}

#[test]
fn outcomes_follow_the_error_kind_and_the_bytes_the_caller_got() {
    let totals = Arc::new(Outcomes::default());
    // [complete, full, error, cancelled]
    let _ = Completion::new(totals.clone()).fail(Error::Full);
    for _ in 0..2 {
        let _ = Completion::new(totals.clone()).fail(Error::Disconnected);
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
        Completion::new(totals.clone()).head(head, &with_length(status));
    }
    assert_eq!(counts(&totals), [3, 1, 2, 0]);
    // A body is complete only after its last byte; the first byte is timed once.
    let mut body = Completion::new(totals.clone());
    body.head(false, &with_length(200));
    let now = Instant::now();
    body.data(now, 0);
    assert_eq!(totals.first.count(), 0);
    body.data(now, 2);
    body.data(now, 3);
    assert_eq!(totals.first.count(), 1);
    drop(body);
    let mut short = Completion::new(totals.clone());
    short.head(false, &with_length(200));
    short.data(now, 4);
    drop(short);
    assert_eq!(counts(&totals), [4, 1, 2, 1]);
}
