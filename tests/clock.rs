//! A clock that went back more than the tolerance while the inner was stopped
//! empties the volume at start; the operator's only signal is one error line.
pub mod support;
use std::{
    io::{BufRead, BufReader},
    sync::mpsc,
    time::{Duration, SystemTime, UNIX_EPOCH},
};

#[test]
fn backward_step_while_stopped_is_logged_at_start() {
    let dir = support::Temp::create();
    let root = &dir.0;
    // The volume file as the store writes it: magic, id, last seen UTC second, next file id.
    let old = [0x5a; 16];
    let now = SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .unwrap()
        .as_secs();
    let last = now + 3600;
    let mut volume = [&b"NR1U"[..], &old].concat();
    volume.extend_from_slice(&last.to_le_bytes());
    volume.extend_from_slice(&0u32.to_le_bytes());
    std::fs::write(root.join("volume"), volume).unwrap();

    let wan = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
    let mut child = support::start_inner(
        env!("CARGO_BIN_EXE_narrows"),
        wan.local_addr().unwrap(),
        root,
        "127.0.0.1:9".parse().unwrap(),
    );
    let stderr = child.stderr.take().unwrap();
    let (lines, log) = mpsc::channel();
    std::thread::spawn(move || {
        for line in BufReader::new(stderr).lines().map_while(Result::ok) {
            if lines.send(line).is_err() {
                break;
            }
        }
    });
    let line = loop {
        let line = log.recv_timeout(Duration::from_secs(30)).unwrap();
        if line.contains("clock went back") {
            break line;
        }
    };
    assert!(line.starts_with("narrows: error: "), "{line}");
    assert!(line.contains(&format!("last_seen={last} ")), "{line}");
    assert!(
        line.contains("old_volume=5a5a5a5a-5a5a-5a5a-5a5a-5a5a5a5a5a5a "),
        "{line}"
    );
    let new = line.split("new_volume=").nth(1).unwrap();
    assert_eq!(new.len(), 36, "{line}");
    assert_ne!(new, "5a5a5a5a-5a5a-5a5a-5a5a-5a5a5a5a5a5a");
    let reported: u64 = line
        .split("now=")
        .nth(1)
        .unwrap()
        .split(' ')
        .next()
        .unwrap()
        .parse()
        .unwrap();
    assert!(reported.abs_diff(now) < 60, "{line}");
    // The store then comes up on the new volume.
    while !log
        .recv_timeout(Duration::from_secs(30))
        .unwrap()
        .contains("ready")
    {}
    assert_ne!(
        &std::fs::read(root.join("volume")).unwrap()[4..20],
        old.as_slice()
    );
}
