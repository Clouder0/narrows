//! Deployment acceptance through the real link (deploy/origin-link/README.md
//! "验收"). `gpu` stands in for SGLang behind the inner and answers each
//! request with the BLAKE3 and length of the body it received. `relay` stands
//! in for a gateway: it sends one synthetic conversation that grows every
//! turn, so turns after the first go out as COPY, and compares each answer
//! with what it sent. Synthetic bytes only, on a tenant id no customer has.
#[path = "common/listener.rs"]
mod listener;
use bytes::Bytes;
use http::{Request, Response};
use http_body_util::{BodyExt, Full, Limited};
use hyper::{body::Incoming, service::service_fn};
use hyper_util::{
    rt::{TokioExecutor, TokioIo},
    server::conn::auto::Builder,
};
use narrows::{Tls, cli, relay};
use std::{
    sync::{Arc, atomic::Ordering::Relaxed},
    time::{Duration, Instant, SystemTime, UNIX_EPOCH},
};

const USAGE: &str = "usage: origin-check gpu LISTEN_IP:PORT
       origin-check relay OUTER_DNS_OR_IP:PORT RELAY_CA.pem CLIENT.pem CLIENT.key GPU_IP:PORT [TURNS [INTERVAL_MS]]
gpu: answers every request with the BLAKE3 and length of the body it received.
relay: connects to the relay port (7443). Wait for both inner lanes to dial the WAN port (7444).
Sends TURNS (default 20) turns of one synthetic conversation, one every INTERVAL_MS
(default 1000), through the outer and inner to GPU_IP:PORT, and compares every answer with
the body it sent. One line per turn, then a summary.
Exit 0: every answered turn matched, at least one went out as COPY and the last turn was
answered. 1: a MISMATCH line, or a setup error on stderr (arguments, certificates).
2: no turn answered, none hit, or the last turn failed (the link did not recover).";

/// Synthetic text the size of one turn; 6 bits per byte, so zstd cannot hide a bad copy.
fn text(seed: u64, len: usize) -> String {
    let mut bytes = vec![0; len];
    blake3::Hasher::new()
        .update(&seed.to_le_bytes())
        .finalize_xof()
        .fill(&mut bytes);
    let alphabet = b"abcdefghijklmnopqrstuvwxyzABCDEFGHIJKLMNOPQRSTUVWXYZ0123456789+-";
    bytes
        .into_iter()
        .map(|b| alphabet[(b & 63) as usize] as char)
        .collect()
}

fn digest(body: &[u8]) -> String {
    format!("{} {}", blake3::hash(body).to_hex(), body.len())
}

async fn gpu(listen: &str) -> Result<(), Box<dyn std::error::Error>> {
    let listener = tokio::net::TcpListener::bind(listen).await?;
    println!("{}", listener.local_addr()?);
    loop {
        let socket = listener::accept(&listener).await;
        tokio::spawn(async move {
            let answer = service_fn(|req: Request<Incoming>| async move {
                let text = match Limited::new(req.into_body(), 256 << 20).collect().await {
                    Ok(body) => digest(&body.to_bytes()),
                    Err(_) => "incomplete".into(),
                };
                Response::builder()
                    .header("content-type", "text/plain; charset=utf-8")
                    .body(Full::new(Bytes::from(text)))
            });
            let _ = Builder::new(TokioExecutor::new())
                .serve_connection(TokioIo::new(socket), answer)
                .await;
        });
    }
}

async fn relay(args: &[String]) -> Result<i32, Box<dyn std::error::Error>> {
    let [outer, ca, cert, key, target, rest @ ..] = args else {
        return Err(USAGE.into());
    };
    let turns: usize = rest.first().map_or(Ok(20), |s| s.parse())?;
    let interval = Duration::from_millis(rest.get(1).map_or(Ok(1000), |s| s.parse())?);
    let authority = outer.parse::<http::uri::Authority>()?;
    let name = authority.host().trim_matches(['[', ']']).to_string();
    let relay = relay::Relay::start(outer.clone(), name, Tls::load(ca, cert, key)?, None, None)?;
    tokio::time::timeout(Duration::from_secs(10), relay.ready())
        .await
        .map_err(|_| "no link to the outer within 10 s")??;
    let target = target.parse::<std::net::SocketAddr>()?;
    let start = SystemTime::now().duration_since(UNIX_EPOCH)?.as_nanos() as u64;
    // Far above any real tenant id; a fresh one per run, so the store holds nothing for it.
    let tenant = (1i64 << 62) | (start & 0xffff_ffff) as i64;
    let mut messages = vec![format!(
        r#"{{"role":"system","content":"{}"}}"#,
        text(start, 64 << 10)
    )];
    let (mut answered, mut hits, mut last_ok, mut gap) = (0, 0, None::<Instant>, Duration::ZERO);
    let mut exit = 0;
    let mut last_sent = Instant::now();
    let begin = Instant::now();
    for turn in 0..turns {
        tokio::time::sleep_until((begin + interval * turn as u32).into()).await;
        messages.push(format!(
            r#"{{"role":"user","content":"{}"}}"#,
            text(start ^ (turn as u64 + 1), 8 << 10)
        ));
        let body = Bytes::from(format!(
            r#"{{"model":"origin-check","stream":false,"messages":[{}]}}"#,
            messages.join(",")
        ));
        let mut headers = http::HeaderMap::new();
        headers.insert("content-type", "application/json".parse()?);
        let stats = relay.stats();
        let before = [&stats.hits, &stats.bases, &stats.misses].map(|c| c.load(Relaxed));
        let sent = Instant::now();
        last_sent = sent;
        let attempt = relay::Attempt {
            target: target.into(),
            path: "/v1/chat/completions".parse()?,
            headers,
            tenant,
            session: Some(1),
            chunks: vec![body.clone()],
        };
        let outcome = match relay.send(attempt, Arc::new(())).await {
            Ok(response) => {
                let status = response.status();
                match response.collect().await.map(|body| body.to_bytes()) {
                    Ok(answer) if status == 200 && answer == digest(&body).as_bytes() => {
                        answered += 1;
                        let now = Instant::now();
                        if let Some(prev) = last_ok {
                            gap = gap.max(now - prev);
                        }
                        last_ok = Some(now);
                        "ok"
                    }
                    Ok(_) if status == 200 => {
                        exit = 1;
                        "MISMATCH"
                    }
                    _ => "error",
                }
            }
            Err(relay::Error::Full) => "full",
            Err(relay::Error::Disconnected) => "disconnected",
        };
        let after = [&stats.hits, &stats.bases, &stats.misses].map(|c| c.load(Relaxed));
        let [hit, base, miss] = [0, 1, 2].map(|i| after[i] - before[i]);
        hits += hit;
        println!(
            "turn={turn} bytes={} result={outcome} hit={hit} base={base} miss={miss} ms={:.1}",
            body.len(),
            sent.elapsed().as_secs_f64() * 1000.
        );
    }
    let recovered = last_ok.is_some_and(|t| t >= last_sent);
    if let Some(prev) = last_ok {
        gap = gap.max(Instant::now() - prev);
    }
    println!(
        "summary turns={turns} ok={answered} hits={hits} recovered={recovered} longest_gap_ms={}",
        gap.as_millis()
    );
    if exit == 0 && (answered == 0 || hits == 0 || !recovered) {
        exit = 2;
    }
    Ok(exit)
}

#[tokio::main(worker_threads = 2)]
async fn main() -> Result<(), Box<dyn std::error::Error>> {
    cli::answer(USAGE);
    let args: Vec<String> = std::env::args().skip(1).collect();
    match args.split_first() {
        Some((mode, [listen])) if mode == "gpu" => gpu(listen).await,
        Some((mode, rest)) if mode == "relay" => std::process::exit(relay(rest).await?),
        _ => Err(USAGE.into()),
    }
}
