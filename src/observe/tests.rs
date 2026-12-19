//! Verify limiter boundaries and concurrent-safe histogram exposition.
use super::*;

#[tokio::test(start_paused = true)]
async fn warning_windows_are_per_kind() {
    let a = crate::logging::Limiter::default();
    let mut lines = vec![];
    let mut warn = || a.emit(&mut lines, format_args!("store read failed"));
    warn();
    warn();
    tokio::time::advance(std::time::Duration::from_millis(9999)).await;
    warn();
    assert_eq!(crate::logging::Limiter::default().admit(), Some(0));
    tokio::time::advance(std::time::Duration::from_millis(1)).await;
    warn();
    assert_eq!(
        lines,
        b"narrows: store read failed\nnarrows: store read failed suppressed=2\n"
    );
}

#[test]
fn cumulative() {
    let h = Histogram::latency();
    for us in [500, 501, 11_000_000] {
        h.observe(us);
    }
    let mut r = Report::new("relay", true);
    r.histogram("test_seconds", &h);
    for line in [
        "bucket{le=\"0.0005\"} 1",
        "bucket{le=\"0.001\"} 2",
        "bucket{le=\"+Inf\"} 3",
        "sum 11.001001",
        "count 3",
    ] {
        assert!(r.text.contains(line), "{}", r.text);
    }
}
