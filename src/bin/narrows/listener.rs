//! Retry transient accept errors for HTTP listeners. Services own socket limits.
use std::{io::ErrorKind, time::Duration};
use tokio::net::{TcpListener, TcpStream};

pub async fn accept(listener: &TcpListener) -> TcpStream {
    loop {
        match listener.accept().await {
            Ok((socket, _)) => return socket,
            Err(e) => match e.kind() {
                ErrorKind::ConnectionRefused
                | ErrorKind::ConnectionAborted
                | ErrorKind::ConnectionReset => continue,
                // Back off on resource exhaustion (e.g. the open file limit).
                _ => tokio::time::sleep(Duration::from_secs(1)).await,
            },
        }
    }
}
