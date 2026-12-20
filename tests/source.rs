//! Exercise positional reads through all three roles and observe the
//! upstream's actual commit boundary, including aborted uploads.
pub mod support;

use http_body_util::{BodyExt, Full};
use hyper::{Response, body::Incoming, service::service_fn};
use hyper_util::rt::TokioIo;
use narrows::{
    relay::{self, Source},
    serve_inner, serve_outer,
};
use std::{
    fs::File,
    io,
    os::unix::fs::FileExt,
    sync::{
        Arc,
        atomic::{AtomicU64, Ordering::Relaxed},
    },
    time::Duration,
};
use support::{Within, listener, server::bytes};

struct Spool {
    file: File,
    size: u64,
    read: AtomicU64,
    fail: bool,
}

impl Source for Spool {
    fn len(&self) -> u64 {
        self.size
    }
    fn read_at(&self, offset: u64, buf: &mut [u8]) -> io::Result<usize> {
        let read = self.read.load(Relaxed);
        assert_eq!(offset, read % self.size);
        assert!(buf.len() <= 64 << 10);
        if self.fail && read == self.size + self.size * 3 / 5 {
            return Err(io::Error::other("private file name"));
        }
        self.file.read_exact_at(buf, offset)?;
        self.read.fetch_add(buf.len() as u64, Relaxed);
        Ok(buf.len())
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn positional_upload_exceeds_relay_budget_and_read_failure_never_commits() {
    let dir = support::Temp::create();
    let upstream = listener().await;
    let target = upstream.local_addr().unwrap();
    let (report, mut observed) = tokio::sync::mpsc::channel(2);
    tokio::spawn(async move {
        while let Ok((socket, _)) = upstream.accept().await {
            let report = report.clone();
            tokio::spawn(async move {
                let service = service_fn(move |req: hyper::Request<Incoming>| {
                    let report = report.clone();
                    async move {
                        let mut body = req.into_body();
                        let mut hash = blake3::Hasher::new();
                        while let Some(frame) = body.frame().await {
                            let Ok(frame) = frame else {
                                report.try_send((hash.count(), false)).unwrap();
                                return Err(io::Error::other("aborted upload"));
                            };
                            hash.update(frame.data_ref().unwrap());
                        }
                        report.try_send((hash.count(), true)).unwrap();
                        Ok(Response::new(Full::new(bytes::Bytes::copy_from_slice(
                            hash.finalize().as_bytes(),
                        ))))
                    }
                });
                let _ = hyper::server::conn::http1::Builder::new()
                    .serve_connection(TokioIo::new(socket), service)
                    .await;
            });
        }
    });

    let tls = support::localhost_tls();
    let wan = listener().await;
    let outer = listener().await;
    let addr = outer.local_addr().unwrap();
    let worker = narrows::WorkerConfig::new(dir.0.clone(), vec![target]);
    let config =
        narrows::InnerConfig::new(wan.local_addr().unwrap(), None, worker, Default::default())
            .unwrap();
    tokio::spawn(serve_inner(config, narrows::WorkerMode::Embedded));
    let limits = narrows::OuterLimits {
        rate_bytes_per_second: 125_000_000,
        ..Default::default()
    };
    let config =
        narrows::OuterConfig::new(tls(), None, limits, narrows::Compression::for_relay()).unwrap();
    tokio::spawn(serve_outer(outer, wan, config));
    let client = relay::Relay::with_connector(
        addr.to_string(),
        "localhost".into(),
        tls().client().unwrap(),
        None,
        None,
        &relay::Budget::for_node(64 << 20, 1).unwrap(),
    )
    .unwrap();
    support::wait_while("volume advertisement", || !client.snapshot().forwarding).await;

    let data = support::Temp::create();
    let path = data.0.join("body");
    for fail in [true, false] {
        let size = if fail { 10 << 20 } else { 256 << 20 };
        let file = File::create_new(&path).unwrap();
        file.set_len(size).unwrap();
        // Force actual flow control before the fault at 60% of pass two.
        if fail {
            let mut generator = blake3::Hasher::new().finalize_xof();
            let mut block = vec![0; 64 << 10];
            for offset in (0..size).step_by(block.len()) {
                generator.fill(&mut block);
                file.write_all_at(&block, offset).unwrap();
            }
        }
        let spool = Arc::new(Spool {
            file: File::open(&path).unwrap(),
            size,
            read: AtomicU64::default(),
            fail,
        });
        std::fs::remove_file(&path).unwrap();
        let attempt = relay::Attempt {
            tenant: 7,
            session: None,
            headers: Default::default(),
            target: target.into(),
            path: "/upload".parse().unwrap(),
            body: spool.clone(),
        };
        let reply = client
            .send(attempt, Arc::new(()))
            .within_for(Duration::from_secs(60), "upload from spool")
            .await;
        if fail {
            let error = reply.unwrap_err();
            assert_eq!(error.reason(), Some(relay::Reason::RelaySource), "{error}");
            assert_eq!(error.detail(), "relay_source");
            assert_eq!(spool.read.load(Relaxed), size + size * 3 / 5);
            let (received, complete) = observed
                .recv()
                .within("truncated upstream request")
                .await
                .unwrap();
            assert!(!complete && received > 0 && received <= size * 3 / 5);
            assert_eq!(client.snapshot().misses, 0);
        } else {
            let response = reply.unwrap();
            assert_eq!(spool.read.load(Relaxed), 2 * size);
            let mut expected = blake3::Hasher::new();
            for _ in 0..size / (64 << 10) {
                expected.update(&[0; 64 << 10]);
            }
            assert_eq!(&bytes(response).await[..], expected.finalize().as_bytes());
            assert_eq!(
                observed.recv().within("verified upstream request").await,
                Some((size, true))
            );
        }
    }
}

// A separate process so neither the fixture nor inner storage enters RSS.
#[tokio::test]
#[ignore = "run under bench/source.py with a shaped WAN"]
async fn sampled_source_rss() {
    fn rss_kib() -> usize {
        std::fs::read_to_string("/proc/self/smaps_rollup")
            .unwrap()
            .lines()
            .find_map(|s| s.strip_prefix("Rss:"))
            .unwrap()
            .split_whitespace()
            .next()
            .unwrap()
            .parse()
            .unwrap()
    }
    let client = relay::Relay::with_connector(
        std::env::var("OUTER").unwrap(),
        "127.0.0.1".into(),
        narrows::Tls::load("ca.pem", "node.pem", "node.key")
            .unwrap()
            .client()
            .unwrap(),
        None,
        None,
        &relay::Budget::for_node(64 << 20, 1).unwrap(),
    )
    .unwrap();
    support::wait_while("volume advertisement", || !client.snapshot().forwarding).await;
    for key in ["warm", "measured"] {
        let file = File::open(key).unwrap();
        let size = file.metadata().unwrap().len();
        let spool = Arc::new(Spool {
            file,
            size,
            read: AtomicU64::default(),
            fail: false,
        });
        let mut headers = http::HeaderMap::new();
        headers.insert("x-bench", key.parse().unwrap());
        let attempt = relay::Attempt {
            tenant: 7,
            session: None,
            headers,
            target: std::env::var("TARGET").unwrap().parse().unwrap(),
            path: "/upload".parse().unwrap(),
            body: spool.clone(),
        };
        let start = rss_kib();
        let mut peak = start;
        let mut samples = 0;
        let mut tick = tokio::time::interval(Duration::from_millis(10));
        let upload = client
            .send(attempt, Arc::new(()))
            .within_for(Duration::from_secs(120), "netlab upload");
        tokio::pin!(upload);
        let reply = loop {
            tokio::select! {
                reply=&mut upload => break reply.unwrap(),
                _=tick.tick() => {
                    peak=peak.max(rss_kib());
                    samples+=1;
                }
            }
        };
        assert_eq!(bytes(reply).await, "verified");
        assert_eq!(spool.read.load(Relaxed), 2 * size);
        println!(
            "{key} {size} bytes, {samples} samples, RSS KiB {start} -> {peak} (+{})",
            peak - start
        );
        if key == "measured" {
            assert_eq!(size, 100_000_000);
            assert!(samples > 1000);
            // Source + codec + h2 blocks + metadata (uplink.md §8).
            assert!(peak - start <= 1280);
        }
    }
}
