//! One store, one writer: a second inner on the same store directory fails
//! at once. Unit tests wait out fork-held locks; this binary does not.
pub mod support;
use std::time::Instant;

#[test]
fn a_second_inner_on_a_locked_store_fails_at_once() {
    let dir = support::Temp::create();
    let root = &dir.0;
    let wan = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
    let start = || {
        support::start_inner(
            env!("CARGO_BIN_EXE_narrows"),
            wan.local_addr().unwrap(),
            root,
            "127.0.0.1:9".parse().unwrap(),
        )
    };
    let mut first = start();
    let log = support::Lines::new(first.stderr.take().unwrap(), |_| {});
    log.find("ready");
    let started = Instant::now();
    let mut second = start();
    let log = support::Lines::new(second.stderr.take().unwrap(), |_| {});
    log.find("store open failed");
    let status = second.wait().unwrap();
    // The unit-test build retries a held lock for 5 s; the binary must not.
    assert!(
        started.elapsed().as_secs_f64() < 1.0,
        "{:?}",
        started.elapsed()
    );
    assert!(!status.success());
    assert!(
        first.try_wait().unwrap().is_none(),
        "the first inner keeps the store"
    );
}
