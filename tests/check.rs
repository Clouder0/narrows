//! `narrows check`: the upstream answers with the digest of what it got and
//! the relay probe reports each turn and its exit status, over a real outer
//! and inner.
pub mod support;
use narrows::{Tls, serve_inner, serve_outer};
use std::{fs, net::SocketAddr, process::Command};
use support::Within;
use support::server::{full, serve};

const BIN: &str = env!("CARGO_BIN_EXE_narrows");

#[tokio::test(flavor = "multi_thread")]
async fn check_reports_turns_hits_mismatch_and_silence() {
    let dir = support::Temp::create();
    let root = dir.0.clone();
    // The digest upstream.
    let mut upstream = support::spawn(
        Command::new(BIN)
            .args(["check", "upstream", "127.0.0.1:0"])
            .stdout(std::process::Stdio::piped()),
    );
    let lines = support::Lines::new(upstream.stdout.take().unwrap(), |_| {});
    let digest: SocketAddr = lines
        .next("check upstream to print its address")
        .parse()
        .unwrap();
    let body = b"synthetic body";
    let answer = reqwest_free_post(digest, body).await;
    assert_eq!(
        answer,
        format!("{} {}", blake3::hash(body).to_hex(), body.len())
    );
    // An upstream that answers 200 with the wrong digest, and a closed port.
    let liar = support::listener().await;
    let wrong = liar.local_addr().unwrap();
    serve(liar, |_| async { http::Response::new(full("wrong")) });
    let closed = support::listener().await.local_addr().unwrap();
    let failing = support::listener().await;
    let broken = failing.local_addr().unwrap();
    serve(failing, |_| async {
        let mut response = http::Response::new(full("x"));
        *response.status_mut() = http::StatusCode::INTERNAL_SERVER_ERROR;
        response
    });
    // A real outer and inner, as in tests/relay.rs.
    let identity = rcgen::generate_simple_self_signed(vec!["127.0.0.1".into()]).unwrap();
    let (pem, key) = (root.join("cert.pem"), root.join("key.pem"));
    fs::write(&pem, identity.cert.pem()).unwrap();
    fs::write(&key, identity.signing_key.serialize_pem()).unwrap();
    let (pem, key) = (
        pem.to_str().unwrap().to_owned(),
        key.to_str().unwrap().to_owned(),
    );
    let public = support::listener().await;
    let outer = public.local_addr().unwrap();
    let wan = support::listener().await;
    let store = root.join("store");
    fs::create_dir(&store).unwrap();
    let worker = narrows::WorkerConfig::new(store, vec![digest, wrong, closed, broken]);
    let config =
        narrows::InnerConfig::new(wan.local_addr().unwrap(), None, worker, Default::default())
            .unwrap();
    tokio::spawn(serve_inner(config, narrows::WorkerMode::Embedded));
    let tls = Tls::load(&pem, &pem, &key).unwrap();
    let config = narrows::OuterConfig::new(
        tls,
        None,
        Default::default(),
        narrows::Compression::for_relay(),
    )
    .unwrap();
    tokio::spawn(serve_outer(public, wan, config));
    // Like an operator, wait until the inner lanes have dialed the outer.
    let probe = narrows::relay::Relay::start(
        outer.to_string(),
        "127.0.0.1".into(),
        Tls::load(&pem, &pem, &key).unwrap(),
        None,
        None,
    )
    .unwrap();
    async {
        loop {
            let attempt = narrows::relay::Attempt {
                target: digest.into(),
                path: "/".parse().unwrap(),
                headers: Default::default(),
                tenant: 1,
                session: None,
                body: std::sync::Arc::new(bytes::Bytes::from("probe")),
            };
            if probe.send(attempt, std::sync::Arc::new(())).await.is_ok() {
                break;
            }
            tokio::task::yield_now().await;
        }
    }
    .within("the inner lanes to reach the outer")
    .await;
    let check = |target: SocketAddr, interval: &str| {
        let mut args = vec!["check".to_owned(), "relay".to_owned(), outer.to_string()];
        args.extend([pem.clone(), pem.clone(), key.clone(), target.to_string()]);
        args.extend(["3".to_owned(), interval.to_owned()]);
        tokio::task::spawn_blocking(move || {
            let start = std::time::Instant::now();
            let output = support::output(Command::new(BIN).args(&args), "narrows check relay");
            let out = String::from_utf8(output.stdout).unwrap();
            (output.status.code(), out, start.elapsed())
        })
    };
    // The first turn stores the conversation; both later turns copy it.
    // Turns start INTERVAL_MS apart: three take at least two intervals,
    // well above process start and three unpaced turns even under load.
    let (code, out, elapsed) = check(digest, "1000").await.unwrap();
    assert!(
        elapsed >= std::time::Duration::from_millis(2000),
        "{elapsed:?}"
    );
    let lines: Vec<_> = out.lines().collect();
    assert_eq!(code, Some(0), "{out}");
    assert_eq!(lines.len(), 4, "{out}");
    let mut size = 0;
    for (turn, line) in lines[..3].iter().enumerate() {
        let bytes: usize = field(line, "bytes=").parse().unwrap();
        assert!(bytes > size, "{out}");
        size = bytes;
        assert!(
            line.starts_with(&format!("turn={turn} bytes={bytes} result=ok ")),
            "{out}"
        );
        assert_eq!(
            field(line, "hit="),
            if turn == 0 { "0" } else { "1" },
            "{out}"
        );
    }
    assert!(
        lines[3].starts_with("summary turns=3 ok=3 hits=2 recovered=true "),
        "{out}"
    );
    let (code, out, _) = check(wrong, "10").await.unwrap();
    assert_eq!(code, Some(1), "{out}");
    assert_eq!(out.matches("result=MISMATCH").count(), 3, "{out}");
    let (code, out, _) = check(closed, "10").await.unwrap();
    assert_eq!(code, Some(2), "{out}");
    assert!(
        out.contains("summary turns=3 ok=0 hits=0 recovered=false"),
        "{out}"
    );
    // An error status is an error, not a mismatch.
    let (code, out, _) = check(broken, "10").await.unwrap();
    assert_eq!(code, Some(2), "{out}");
    assert_eq!(out.matches("result=error").count(), 3, "{out}");
    drop(upstream);
}

fn field<'a>(line: &'a str, name: &str) -> &'a str {
    line.split(' ').find_map(|f| f.strip_prefix(name)).unwrap()
}

async fn reqwest_free_post(addr: SocketAddr, body: &'static [u8]) -> String {
    use http_body_util::BodyExt;

    let io = hyper_util::rt::TokioIo::new(tokio::net::TcpStream::connect(addr).await.unwrap());
    let (mut tx, driver) = hyper::client::conn::http1::handshake(io).await.unwrap();
    tokio::spawn(driver);
    let request = http::Request::post("/")
        .header("host", "x")
        .body(full(body))
        .unwrap();
    let response = tx
        .send_request(request)
        .within("the digest answer")
        .await
        .unwrap();
    let bytes = response
        .collect()
        .within("the digest body")
        .await
        .unwrap()
        .to_bytes();
    String::from_utf8(bytes.to_vec()).unwrap()
}
