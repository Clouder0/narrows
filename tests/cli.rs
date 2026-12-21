//! The command line: help, version, dump and status, each by its output and
//! exit status. Roles and check have their own tests.
pub mod support;
use std::process::Command;
use support::server::{full, serve};

const BIN: &str = env!("CARGO_BIN_EXE_narrows");

fn run(args: &[&str]) -> (bool, String, String) {
    let mut command = Command::new(BIN);
    command.args(args).stdin(std::process::Stdio::null());
    let output = support::output(&mut command, &format!("narrows {args:?}"));
    (
        output.status.success(),
        String::from_utf8(output.stdout).unwrap(),
        String::from_utf8(output.stderr).unwrap(),
    )
}

#[test]
fn help_version_and_usage_errors() {
    let version = format!("{}\n", env!("CARGO_PKG_VERSION"));
    let help = "usage: narrows <relay|outer|inner|dump|check|status>";
    for args in [
        &["--version"][..],
        &["relay", "--version"],
        &["dump", "--version"],
    ] {
        assert_eq!(
            run(args),
            (true, version.clone(), String::new()),
            "{args:?}"
        );
    }
    for args in [&["--help"][..], &["-h"]] {
        let (ok, out, _) = run(args);
        assert!(ok && out.starts_with(help), "{args:?}: {out}");
    }
    for (command, usage) in [
        ("dump", "usage: narrows dump < FRAMES"),
        ("status", "usage: narrows status HOST:PORT"),
        ("check", "usage: narrows check upstream"),
        ("relay", "usage: narrows relay [capacity] FILE"),
        ("outer", "usage: narrows outer [capacity] FILE"),
        ("inner", "usage: narrows inner [capacity] FILE"),
    ] {
        let (ok, out, _) = run(&[command, "-h"]);
        assert!(ok && out.starts_with(usage), "{command}: {out}");
        // Missing or extra arguments print the same usage as an error.
        let (ok, out, err) = run(&[command, "a", "b", "c", "d", "e", "f", "g", "h"]);
        assert!(
            !ok && out.is_empty() && err.contains(usage),
            "{command}: {err}"
        );
    }
    for args in [
        &[][..],
        &["unknown"],
        &["check", "relay", "127.0.0.1:0"],
        &["--help", "x"],
        &["--version", "x"],
        &["relay", "-c"],
    ] {
        let (ok, _, err) = run(args);
        assert!(!ok && err.contains("usage: narrows"), "{args:?}: {err}");
    }
}

// `narrows <role> capacity FILE` prints what the role derives and exits
// without binding or dialing (T-480).
#[test]
fn capacity_prints_the_derived_budget() {
    let dir = support::Temp::create();
    let cert = rcgen::generate_simple_self_signed(vec!["127.0.0.1".into()]).unwrap();
    std::fs::write(dir.0.join("node.pem"), cert.cert.pem()).unwrap();
    std::fs::write(dir.0.join("node.key"), cert.signing_key.serialize_pem()).unwrap();
    let tls = "[tls]\ncert='node.pem'\nkey='node.key'\nca='node.pem'\n";
    for (role, text, pool) in [
        (
            "outer",
            format!("listen='127.0.0.1:1'\nwan_listen='127.0.0.1:2'\nmemory_bytes=268435456\ntunnel=true\n{tls}"),
            "connections",
        ),
        (
            "inner",
            "outer='127.0.0.1:2'\nmemory_bytes=268435456\ntunnel=true\n[worker]\nstore='store'\nallowlist=['*']\n".into(),
            "uploads",
        ),
        (
            "relay",
            format!("listen='127.0.0.1:1'\nouter='127.0.0.1:2'\nmemory_bytes=268435456\nmax_body_bytes=1024\n{tls}[[routes]]\nprefix='/'\ntarget='http://127.0.0.1:3'\n"),
            "bodies",
        ),
    ] {
        let path = dir.0.join(format!("{role}.toml"));
        std::fs::write(&path, text).unwrap();
        let mut command = Command::new(BIN);
        command.args([role, "capacity", path.to_str().unwrap()]).current_dir(&dir.0);
        let output = support::output(&mut command, role);
        assert!(output.status.success(), "{role}: {output:?}");
        let json: serde_json::Value = serde_json::from_slice(&output.stdout).unwrap();
        assert_eq!(json["memory_bytes"], 268435456, "{role}");
        assert_eq!(json["from"], "toml", "{role}");
        assert!(json["budgets"][pool].as_u64().unwrap() > 0, "{role}: {json}");
        assert_eq!(json["handshake_places"].is_u64(), role == "outer", "{role}");
    }
}

#[test]
fn dump_names_frames_and_rejects_a_truncated_one() {
    let mut frames = vec![];
    for (tag, id, payload) in [
        (1u8, 0u8, &b"\x01\x02"[..]),
        (11, 7, &[0][..]),
        (3, 7, &[0, b'x'][..]),
    ] {
        frames.extend([tag, id, payload.len() as u8]);
        frames.extend_from_slice(payload);
    }
    let dir = support::Temp::create();
    let path = dir.0.join("frames");
    std::fs::write(&path, &frames).unwrap();
    let dump = |path: &std::path::Path| {
        let input = std::fs::File::open(path).unwrap();
        support::output(Command::new(BIN).arg("dump").stdin(input), "narrows dump")
    };
    let output = dump(&path);
    assert!(output.status.success());
    assert_eq!(
        String::from_utf8(output.stdout).unwrap(),
        "HELLO stream=0 bytes=2\nCLOSE stream=7 bytes=1\nBODY stream=7 bytes=2\n"
    );
    std::fs::write(&path, &frames[..frames.len() - 1]).unwrap();
    let output = dump(&path);
    assert!(!output.status.success());
    assert!(
        String::from_utf8(output.stderr)
            .unwrap()
            .contains("truncated frame at EOF")
    );
}

#[tokio::test(flavor = "multi_thread")]
async fn status_prints_the_admin_json_and_fails_on_an_error_status() {
    let listener = support::listener().await;
    let addr = listener.local_addr().unwrap();
    serve(listener, |request| async move {
        let mut response = http::Response::new(full(r#"{"role":"outer","ready":true}"#));
        if request.uri().path() != "/status" {
            *response.status_mut() = http::StatusCode::NOT_FOUND;
        }
        response
    });
    let status = |addr: String| tokio::task::spawn_blocking(move || run(&["status", &addr]));
    let (ok, out, _) = status(addr.to_string()).await.unwrap();
    assert!(ok, "{out}");
    assert_eq!(out, "{\n  \"ready\": true,\n  \"role\": \"outer\"\n}\n");
    let listener = support::listener().await;
    let refused = listener.local_addr().unwrap();
    serve(listener, |_| async move {
        let mut response = http::Response::new(full("{}"));
        *response.status_mut() = http::StatusCode::SERVICE_UNAVAILABLE;
        response
    });
    let (ok, out, err) = status(refused.to_string()).await.unwrap();
    assert!(
        !ok && out.is_empty() && err.contains("status request failed"),
        "{err}"
    );
}

// T-434 review n1: the outer's handshake pool is half the soft open file
// limit, so the outer raises the soft limit to the hard one at start.
// T-480 review N2: every role does, so LimitNOFILE is the one number; the
// relay stands for the relay and inner, which share the start path.
#[test]
fn each_role_raises_its_open_file_limit_to_the_hard_limit() {
    let dir = support::Temp::create();
    let root = &dir.0;
    let cert = rcgen::generate_simple_self_signed(vec!["127.0.0.1".into()]).unwrap();
    std::fs::write(root.join("node.pem"), cert.cert.pem()).unwrap();
    std::fs::write(root.join("node.key"), cert.signing_key.serialize_pem()).unwrap();
    let tls = "[tls]\ncert='node.pem'\nkey='node.key'\nca='node.pem'\n";
    std::fs::write(
        root.join("outer.toml"),
        format!("listen='127.0.0.1:0'\nwan_listen='127.0.0.1:0'\nmemory_bytes=1073741824\ntunnel=true\n{tls}"),
    )
    .unwrap();
    std::fs::write(
        root.join("relay.toml"),
        format!("listen='127.0.0.1:0'\nouter='127.0.0.1:1'\nmemory_bytes=268435456\nmax_body_bytes=1024\n{tls}[[routes]]\nprefix='/'\ntarget='http://127.0.0.1:2'\n"),
    )
    .unwrap();
    for (role, addresses) in [("outer", 2), ("relay", 1)] {
        let mut child = support::spawn(
            Command::new("sh")
                .args([
                    "-c",
                    "ulimit -Sn 256 && exec \"$0\" \"$1\" \"$1.toml\"",
                    BIN,
                    role,
                ])
                .current_dir(root)
                .stdout(std::process::Stdio::piped()),
        );
        let lines = support::Lines::new(child.stdout.take().unwrap(), |_| {});
        for _ in 0..addresses {
            lines.next(&format!("the {role}'s address"));
        }
        let limits = std::fs::read_to_string(format!("/proc/{}/limits", child.id())).unwrap();
        let files: Vec<&str> = limits
            .lines()
            .find(|l| l.starts_with("Max open files"))
            .unwrap()
            .split_whitespace()
            .skip(3)
            .take(2)
            .collect();
        assert_eq!(
            files[0], files[1],
            "{role}: soft and hard open file limits: {files:?}"
        );
    }
}
