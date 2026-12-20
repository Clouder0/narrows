//! A scripted outer. Spell out the entire return protocol without Frame,
//! Pack, or the production zstd encoder. Only the ephemeral mTLS socket is
//! real. Its address and certificate never enter a vector.
use super::*;
use crate::outer::server::relay_server;
use crate::relay::{Attempt, Relay};
use crate::test_support::Within;
use hyper::service::service_fn;
use std::io::Write;
use tokio::sync::oneshot;
use tokio::time::Instant;

fn attempt(tenant: i64, data: Bytes) -> Attempt {
    let mut headers = http::HeaderMap::new();
    headers.insert("content-type", "application/json".parse().unwrap());
    Attempt {
        target: if tenant == 2 {
            "127.0.0.1:8124"
        } else {
            "127.0.0.1:8123"
        }
        .parse()
        .unwrap(),
        path: "/v1/chat/completions?stream=true".parse().unwrap(),
        tenant,
        session: Some(0x102030405060708),
        headers,
        body: Arc::new(vec![data.slice(..7), data.slice(7..)]),
    }
}

async fn read(body: &mut Incoming, out: &mut Vec<u8>, minimum: usize) {
    while out.len() < minimum {
        let data = body
            .frame()
            .within("body.frame()")
            .await
            .unwrap()
            .unwrap()
            .into_data()
            .unwrap();
        out.extend_from_slice(&data);
    }
    assert_eq!(out.len(), minimum);
}

// The first document is a single long JSON string with two glue parts.
// Encode its three fingerprints and lengths independently of dedup.
pub(super) fn base(first: &[u8]) -> Vec<u8> {
    let mut bytes = blake3::hash(first).as_bytes().to_vec();
    let end = first.len() - 2;
    for part in [&first[..2], &first[2..end], &first[end..]] {
        bytes.extend_from_slice(&xxhash_rust::xxh3::xxh3_64(part).to_le_bytes());
        bytes.extend_from_slice(&(part.len() as u32).to_le_bytes());
    }
    bytes
}

pub(super) struct Capture {
    pub uploads: Vec<Vec<u8>>,
    pub first: Bytes,
    pub next: Bytes,
}

pub(super) async fn capture() -> Capture {
    let tls = crate::test_support::localhost_tls();
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();
    let relay =
        Arc::new(Relay::start(addr.to_string(), "localhost".into(), tls(), None, None).unwrap());
    let socket = tls()
        .server()
        .unwrap()
        .accept(
            listener
                .accept()
                .within("listener.accept()")
                .await
                .unwrap()
                .0,
        )
        .await
        .unwrap();
    let (tx, mut requests) = mpsc::channel(4);
    let server = tokio::spawn(async move {
        let service = service_fn(move |req: Request<Incoming>| {
            let tx = tx.clone();
            async move {
                let (ack, reply) = oneshot::channel();
                tx.send((req, ack)).await.unwrap();
                Ok::<_, io::Error>(Response::new(reply.await.unwrap()))
            }
        });
        let _ = relay_server()
            .serve_connection(TokioIo::new(socket), service)
            .await;
    });
    let (req, ack) = requests.recv().within("requests.recv()").await.unwrap();
    assert_eq!(req.uri().path(), "/narrows/v1");
    let mut control = req.into_body();
    let mut commands = vec![];
    let hello = Frame::control(HELLO, 0, RELAY).bytes();
    read(&mut control, &mut commands, hello.len())
        .within("the relay HELLO")
        .await;
    assert_eq!(commands, hello);
    let (tx, mut rx) = mpsc::channel::<Bytes>(8);
    ack.send(crate::test_support::server::stream(
        async_stream::try_stream! {
            while let Some(bytes) = rx.recv().await {yield bytes;}
        },
    ))
    .unwrap();
    let mut z = zstd::stream::write::Encoder::new(vec![], 3).unwrap();
    let mut send = |bytes: &[u8]| {
        z.write_all(bytes).unwrap();
        z.flush().unwrap();
        tx.try_send(std::mem::take(z.get_mut()).into()).unwrap();
    };
    send(&Frame(HELLO, 0, [OUTER, &VOLUME].concat().into()).bytes());
    relay.ready().within("relay.ready()").await.unwrap();

    let mut seed = [0; 1024];
    blake3::Hasher::new()
        .update(&12345u64.to_le_bytes())
        .finalize_xof()
        .fill(&mut seed);
    let text: String = seed.iter().map(|b| (b'a' + b % 26) as char).collect();
    let first = Bytes::from(format!(r#"["{}"]"#, text.repeat(66)));
    let next = Bytes::from(format!(r#"["{}","{}"]"#, text.repeat(66), text));
    let mut uploads = vec![];
    for (tenant, data, id) in [
        (1, first.clone(), 2),
        (1, next.clone(), 4),
        (1, next.clone(), 5),
        (2, Bytes::from_static(b"[12345678]"), 6),
    ] {
        let client = relay.clone();
        let request = attempt(tenant, data.clone());
        let task = tokio::spawn(async move {
            // Always saturate the 120 s RESERVE budget.
            client
                .send_until(
                    request,
                    Arc::new(()),
                    Instant::now() + Duration::from_secs(600),
                    None,
                )
                .await
                .unwrap()
        });
        if id == 2 || id == 4 {
            let (req, ack) = requests.recv().within("requests.recv()").await.unwrap();
            let ask = req
                .into_body()
                .collect()
                .within("collect()")
                .await
                .unwrap()
                .to_bytes();
            assert_eq!(ask[..2], [2, id - 1]);
            uploads.push(ask.to_vec());
            ack.send(Body::default()).unwrap();
            if id == 2 {
                send(&[7, 1, 0]); // Empty store.
            } else {
                send(&[&[7, 3, 68][..], &base(&first)].concat());
            }
        }
        let (req, ack) = requests.recv().within("requests.recv()").await.unwrap();
        assert_eq!(req.uri().path(), "/narrows/v1/upload");
        let mut body = req.into_body();
        let mut buf = vec![];
        if id == 2 {
            read(&mut body, &mut buf, 28)
                .within("read(&mut body, &mut buf, 28)")
                .await;
            assert_eq!(buf[..3], [16, 2, 25]);
            assert_eq!(buf[23..], [192, 212, 1, 0, 0]);
            send(&[17, 2, 0]); // ADMIT
        }
        buf.extend_from_slice(
            &body
                .collect()
                .within("body.collect()")
                .await
                .unwrap()
                .to_bytes(),
        );
        assert_eq!(buf[buf.len() - 3..], [4, id, 0]);
        if id == 4 {
            // Named base with selected and replace flags, then its digest.
            let named = [&[7][..], blake3::hash(&first).as_bytes()].concat();
            assert!(buf.windows(named.len()).any(|b| b == named));
        }
        uploads.push(buf);
        let mut reply = vec![5, id, 0]; // READY
        // Model a cold relay for the next turn by withholding the first STORED.
        if id != 2 {
            reply.extend_from_slice(&[8, id, 32]);
            reply.extend_from_slice(blake3::hash(&data).as_bytes());
        }
        reply.extend_from_slice(&[13, id, 2, 200, 0]); // HEADERS
        if id == 6 {
            send(&reply);
            // Hold the upload ACK so there can only be one CANCEL.
            drop(task.within("task to finish").await.unwrap());
            read(&mut control, &mut commands, hello.len() + 3)
                .within("CANCEL after the HELLO")
                .await;
            assert_eq!(commands[hello.len()..], [12, 6, 0]);
        } else {
            reply.extend_from_slice(&[11, id, 1, 0]);
            send(&reply);
            let body = task
                .within("task to finish")
                .await
                .unwrap()
                .collect()
                .within("collect()")
                .await
                .unwrap();
            assert!(body.to_bytes().is_empty());
        }
        ack.send(Body::default()).unwrap();
    }
    server.abort();
    golden("relay-control", &commands);
    golden("relay-uploads", &uploads.concat());
    Capture {
        uploads,
        first,
        next,
    }
}
