//! Integration fixtures shared by the independent test binaries.
pub mod server;
mod temp;
mod tls;
pub use temp::Temp;
pub use tls::localhost_tls;

use narrows::{Body, Tls};
use std::{
    net::SocketAddr,
    path::Path,
    process::{Child, Command, Stdio},
};
use tokio::net::TcpListener;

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

pub fn start_inner(binary: &str, wan: SocketAddr, root: &Path, target: SocketAddr) -> Process {
    let path = root.join("inner.toml");
    std::fs::write(
        &path,
        format!(
            r#"outer = "{wan}"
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
