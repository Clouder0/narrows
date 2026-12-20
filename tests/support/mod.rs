//! Integration fixtures shared by the independent test binaries.
pub mod delay;
pub mod server;
mod temp;
mod tls;
mod wait;
pub use temp::Temp;
pub use tls::localhost_tls;
pub use wait::{Lines, WAIT, Within, wait_while};

use narrows::{Body, Tls};
use std::{
    net::SocketAddr,
    path::Path,
    process::{Child, Command, Stdio},
};
use tokio::net::TcpListener;

/// HELLO payload prefix for `role`: the format fingerprint the vectors pin.
pub fn hello(role: u8) -> Vec<u8> {
    let hex = include_str!("../vectors/format.hex").trim();
    let mut prefix: Vec<u8> = (0..hex.len())
        .step_by(2)
        .map(|i| u8::from_str_radix(&hex[i..i + 2], 16).unwrap())
        .collect();
    prefix.push(role);
    prefix
}

pub async fn listener() -> TcpListener {
    TcpListener::bind("127.0.0.1:0").await.unwrap()
}

pub type Process = scopeguard::ScopeGuard<Child, fn(Child)>;

pub fn spawn(command: &mut Command) -> Process {
    scopeguard::guard(
        command.stderr(Stdio::piped()).spawn().unwrap(),
        |mut child| {
            let _ = child.kill();
            child.wait().unwrap();
        },
    )
}

/// Run a command to its exit, killing it and failing with `stage` after
/// [`wait::WAIT`].
pub fn output(command: &mut Command, stage: &str) -> std::process::Output {
    let child = command
        .stdout(Stdio::piped())
        .stderr(Stdio::piped())
        .spawn()
        .unwrap();
    let pid = rustix::process::Pid::from_child(&child);
    let (tx, rx) = std::sync::mpsc::channel();
    std::thread::spawn(move || tx.send(child.wait_with_output().unwrap()));
    match rx.recv_timeout(wait::WAIT) {
        Ok(output) => output,
        Err(_) => {
            let _ = rustix::process::kill_process(pid, rustix::process::Signal::KILL);
            panic!("timed out after {:?} waiting for {stage}", wait::WAIT)
        }
    }
}

pub fn start_inner(binary: &str, wan: SocketAddr, root: &Path, target: SocketAddr) -> Process {
    let path = root.join("inner.toml");
    std::fs::write(
        &path,
        format!(
            r#"outer = "{wan}"
memory_bytes = 557842432
tunnel = true
[worker]
store = "{}"
allowlist = ["{target}"]
"#,
            root.display()
        ),
    )
    .unwrap();
    spawn(
        Command::new(binary)
            .arg("inner")
            .arg(path)
            .stdout(Stdio::null()),
    )
}
