//! One fixture per relay-local reason: each triggers only its own site.
use super::*;
use crate::reason::Hop;

static MIB: [u8; 1 << 20] = [0; 1 << 20];

fn body_error(e: io::Error) -> Error {
    *e.get_ref().unwrap().downcast_ref::<Error>().unwrap()
}

async fn failed(task: tokio::task::JoinHandle<Reply>) -> Error {
    task.within("the failing attempt")
        .await
        .unwrap()
        .unwrap_err()
}

async fn failed_body(task: tokio::task::JoinHandle<Reply>) -> Error {
    let reply = task.within("the response head").await.unwrap().unwrap();
    body_error(
        reply
            .into_body()
            .collect()
            .within("the failing body")
            .await
            .unwrap_err(),
    )
}

fn send(relay: Relay, method: http::Method, chunks: Vec<Bytes>) -> tokio::task::JoinHandle<Reply> {
    let attempt = Attempt {
        target: "127.0.0.1:1".parse().unwrap(),
        path: "/".parse().unwrap(),
        headers: HeaderMap::new(),
        tenant: 1,
        session: None,
        body: Arc::new(chunks),
    };
    tokio::spawn(async move {
        relay
            .send_http_until(
                method,
                attempt,
                Arc::new(()),
                Instant::now() + crate::MAX_UPLOAD_TIME,
                None,
            )
            .await
    })
}

fn sibling(relay: &Relay, memory: usize) -> Relay {
    Relay {
        shared: relay.shared.clone(),
        limits: Memory::new(memory, 1).unwrap(),
        _stop: relay._stop.clone(),
    }
}

async fn trigger(peer: &mut Peer, reason: Reason) -> Error {
    let shared = peer.relay.shared.clone();
    let limits = peer.relay.limits;
    let budget = &shared.budget;
    match reason {
        Reason::RelaySlots => {
            let _all = shared
                .slots
                .clone()
                .acquire_many_owned(MAX_IN_FLIGHT as u32)
                .await;
            failed(peer.attempt(1, Arc::new(()))).await
        }
        Reason::RelayWork => {
            let _held = budget.work.take(limits.work, limits.work).unwrap();
            failed(peer.attempt(1, Arc::new(()))).await
        }
        Reason::RelayMetadata => {
            let _held = budget
                .metadata
                .take(limits.metadata, limits.metadata)
                .unwrap();
            failed(peer.attempt(1, Arc::new(()))).await
        }
        Reason::RelayEncoded => {
            let _held = budget.encoded.take(limits.encoded, limits.encoded).unwrap();
            failed(peer.attempt(1, Arc::new(()))).await
        }
        Reason::RelayResponses => {
            peer.data = Bytes::from(format!("[\"{}\"]", "x".repeat(100000)));
            let task = peer.attempt(1, Arc::new(()));
            let (id, open, _) = peer.next().await;
            assert_eq!(open.base, Base::Ask);
            let _held = budget
                .responses
                .take(limits.responses, limits.responses)
                .unwrap();
            peer.suggest(id);
            failed(task).await
        }
        Reason::RelayOversize => {
            // Two parts per string exceed a 64 MiB relay's metadata.
            let small = sibling(&peer.relay, 64 << 20);
            let data = format!(r#""{}","#, "x".repeat(64)).repeat(20_000);
            let error = failed(send(small, http::Method::POST, vec![data.into()])).await;
            assert_eq!(error.detail(), "relay_metadata");
            error
        }
        Reason::RelayMethod => {
            failed(send(
                sibling(&peer.relay, usize::MAX),
                http::Method::CONNECT,
                vec![],
            ))
            .await
        }
        Reason::RelayBodyLimit => {
            let chunks = vec![Bytes::from_static(&MIB); (crate::dedup::MAX_BODY >> 20) + 1];
            failed(send(
                sibling(&peer.relay, usize::MAX),
                http::Method::POST,
                chunks,
            ))
            .await
        }
        Reason::RelayNoOuter => {
            shared.live.send_replace(None);
            failed(peer.attempt(1, Arc::new(()))).await
        }
        Reason::RelayUnbound => {
            shared.available.store(false, Relaxed);
            failed(peer.attempt(1, Arc::new(()))).await
        }
        // A BASE query carries no END: before release.
        Reason::RelayLinkLost => {
            peer.data = Bytes::from(format!("[\"{}\"]", "x".repeat(100000)));
            let task = peer.attempt(1, Arc::new(()));
            let (_, open, _) = peer.next().await;
            assert_eq!(open.base, Base::Ask);
            peer.conn.routes.lock().unwrap().clear();
            failed(task).await
        }
        Reason::RelayStreamReset => {
            peer.data = Bytes::from(format!("[\"{}\"]", "x".repeat(100000)));
            failed(peer.attempt(RESET, Arc::new(()))).await
        }
        // The same link loss once END has left.
        Reason::RelayAfterRelease => {
            let task = peer.attempt(1, Arc::new(()));
            let (_, _, frames) = peer.next().await;
            assert_eq!(frames.last().unwrap().0, END);
            peer.conn.routes.lock().unwrap().clear();
            let error = failed(task).await;
            assert_eq!(error.detail(), "relay_link_lost");
            error
        }
        Reason::RelayProtocol => {
            let task = peer.attempt(1, Arc::new(()));
            let (id, ..) = peer.next().await;
            peer.reply(LOAD, id, Bytes::new());
            failed(task).await
        }
        Reason::RelayDecode => {
            let task = peer.attempt(1, Arc::new(()));
            let (id, ..) = peer.next().await;
            peer.headers(id);
            // A delta record before any event has no template to apply to.
            peer.reply(EVENT, id, vec![0xff; 8]);
            failed_body(task).await
        }
        Reason::RelayRestore => {
            let task = peer.attempt(1, Arc::new(()));
            let (id, ..) = peer.next().await;
            peer.reply(READY, id, Bytes::new());
            let _held = budget.work.take(limits.work, limits.work).unwrap();
            peer.headers(id);
            failed(task).await
        }
        Reason::RelayResponsesLate => {
            let task = peer.attempt(1, Arc::new(()));
            let (id, ..) = peer.next().await;
            let _held = budget
                .responses
                .take(limits.responses, limits.responses)
                .unwrap();
            peer.reply(READY, id, Bytes::new());
            failed(task).await
        }
        Reason::RelaySource => {
            struct Broken;
            impl Source for Broken {
                fn len(&self) -> u64 {
                    32
                }
                fn read_at(&self, _: u64, _: &mut [u8]) -> io::Result<usize> {
                    Err(io::Error::other("private data"))
                }
            }
            let error = failed(peer.send_source(1, Arc::new(()), None, Arc::new(Broken))).await;
            assert_eq!(error.detail(), "relay_source");
            assert!(peer.open.try_recv().is_err());
            error
        }
        Reason::RelayVerify => {
            let task = peer.attempt(1, Arc::new(()));
            let (id, ..) = peer.next().await;
            peer.reply(MISS, id, Bytes::new());
            let (resend, ..) = peer.next().await;
            peer.reply(MISS, resend, Bytes::new());
            failed(task).await
        }
        _ => unreachable!("{}", reason.as_str()),
    }
}

#[tokio::test]
async fn each_relay_reason_comes_from_its_own_site_and_counts_once() {
    // relay_internal is a panic or encoder failure inside the relay.
    for &reason in Reason::ALL
        .iter()
        .filter(|r| r.hop() == Hop::Relay && **r != Reason::RelayInternal)
    {
        let mut peer = Peer::new().await;
        peer.data = "released".repeat(32).into();
        let error = trigger(&mut peer, reason).await;
        assert_eq!(error.reason(), Some(reason), "{error}");
        assert_eq!(error.outcome(), reason.outcome());
        let outcomes = &peer.relay.shared.stats.outcomes;
        wait_while("the attempt to be counted", || {
            outcomes.failures.get(reason) == 0
        })
        .await;
        for &other in Reason::ALL {
            assert_eq!(
                outcomes.failures.get(other),
                u64::from(other == reason),
                "{} after {}",
                other.as_str(),
                reason.as_str()
            );
        }
        assert_eq!(outcomes.complete.load(Relaxed), 0);
    }
}

// The relay reports every outer and inner reason as it arrives: REFUSED
// for full, CLOSE otherwise. Before END the reason stands; once END has
// left, a disconnect becomes relay_after_release.
#[tokio::test]
async fn every_reason_from_another_hop_reaches_the_caller() {
    for &reason in Reason::ALL.iter().filter(|r| r.hop() != Hop::Relay) {
        for released in [false, true] {
            let mut peer = Peer::new().await;
            peer.data = if released {
                "released".repeat(32).into()
            } else {
                // A BASE query: no END.
                Bytes::from(format!("[\"{}\"]", "x".repeat(100000)))
            };
            let task = peer.attempt(1, Arc::new(()));
            let (id, open, _) = peer.next().await;
            assert_eq!(open.base == Base::Ask, !released);
            let tag = if reason.outcome() == Outcome::Full {
                REFUSED
            } else {
                CLOSE
            };
            peer.reply(tag, id, vec![reason.code()]);
            let error = failed(task).await;
            let expected = if released && reason.outcome() == Outcome::Disconnect {
                Reason::RelayAfterRelease
            } else {
                reason
            };
            assert_eq!(error.reason(), Some(expected), "{error}");
            assert_eq!(peer.relay.shared.stats.outcomes.failures.get(expected), 1);
        }
    }
}
