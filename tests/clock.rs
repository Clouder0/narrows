//! A clock that went back more than the tolerance while the inner was stopped
//! empties the volume at start; the operator's only signal is one error line.
use std::{
    io::{BufRead, BufReader},
    process::{Command, Stdio},
    sync::mpsc,
    time::{Duration, SystemTime, UNIX_EPOCH},
};

#[test]
fn backward_step_while_stopped_is_logged_at_start() {
    let root = std::path::PathBuf::from(
        std::env::var_os("BADJACK_TEST_DIR").unwrap_or_else(|| "/var/tmp".into()),
    )
    .join(format!("clock-{:032x}", rand::random::<u128>()));
    std::fs::create_dir(&root).unwrap();
    let _cleanup = scopeguard::guard(&root, |path| {
        let _ = std::fs::remove_dir_all(path);
    });
    // The volume file as the store writes it: id, last seen UTC second, next file id.
    let old = [0x5a; 16];
    let now = SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .unwrap()
        .as_secs();
    let last = now + 3600;
    let mut volume = old.to_vec();
    volume.extend_from_slice(&last.to_le_bytes());
    volume.extend_from_slice(&0u32.to_le_bytes());
    std::fs::write(root.join("volume"), volume).unwrap();

    let wan = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
    let child = Command::new(env!("CARGO_BIN_EXE_origin-inner"))
        .arg(wan.local_addr().unwrap().to_string())
        .arg("--tunnel")
        .arg(&root)
        .arg("127.0.0.1:9")
        .stdout(Stdio::null())
        .stderr(Stdio::piped())
        .spawn()
        .unwrap();
    let mut child = scopeguard::guard(child, |mut p| {
        let _ = p.kill();
        let _ = p.wait();
    });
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
    assert!(line.starts_with("origin-link: error: "), "{line}");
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
        &std::fs::read(root.join("volume")).unwrap()[..16],
        old.as_slice()
    );
}
