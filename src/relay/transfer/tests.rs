//! Freeze an upload while h2 still owns an unpolled body or continuation.
use super::*;
use crate::relay::{Pool, Reporting, Stats, Uplink};
use crate::test_support::Within;
use futures_util::StreamExt;
use http_body_util::BodyExt;

#[tokio::test]
async fn frozen_queued_yields_are_suppressed() {
    let pool = Pool::default();
    for stage in ["RESERVE", "combined", "OPEN", "inline CANCEL"] {
        let stats = Stats::default();
        let (uplink, count) = Uplink::new(Arc::new(()));
        let meter = StreamMeter {
            meter: Meter::new(
                &stats,
                3,
                Some(Reporting::Live(uplink)),
                Memory::new(usize::MAX, 1).unwrap(),
                crate::reason::AttemptId(0),
                tokio::time::Instant::now(),
            ),
            resend: false,
            timing: Default::default(),
        };
        let cancel = CancellationToken::new();
        let mut body = if stage == "RESERVE" {
            reserve_body(
                meter,
                Frame::control(RESERVE, 1, &[0; 25]),
                oneshot::channel().1,
                cancel,
                CancellationToken::new(),
            )
        } else {
            let data = Bytes::from_static(b"abc");
            let open = crate::test_support::open(1, &data);
            let upload = Upload::encode(1, &open, &[data], Plan::literal(3)).unwrap();
            assert_eq!(upload.body.len(), 1);
            let credit = Encoding {
                _wire: None,
                work: pool.take(1 << 20, 1 << 16).unwrap(),
            };
            // Ordinary cancellation separates OPEN from the inline CANCEL.
            if stage != "combined" {
                cancel.cancel();
            }
            upload_body(meter, 1, upload, credit, cancel, None)
        }
        .into_data_stream();
        let sent = if stage == "inline CANCEL" {
            let bytes = body.next().within("body.next()").await.unwrap().unwrap();
            assert_eq!(bytes[0], OPEN);
            bytes.len() as u64
        } else {
            0
        };
        assert_eq!(count.stop(), sent, "{stage}");
        assert!(
            body.next().within("body.next()").await.is_none(),
            "{stage} yielded after stop"
        );
        drop(body);
        assert_eq!(count.bytes(), sent, "{stage}");
        assert_eq!(stats.traffic().uplink_bytes(), sent, "{stage}");
        assert_eq!(pool.used(), 0, "{stage}");
    }
}

// The outer accepts RESERVE only above DIRECT_UPLOAD, so an upload whose
// bound is exactly the limit must go direct.
#[tokio::test]
async fn an_upload_bounded_at_the_direct_limit_is_sent_without_reserve() {
    let tls = crate::test_support::localhost_tls();
    let relay =
        crate::relay::Relay::start("127.0.0.1:9".into(), "localhost".into(), tls(), None, None)
            .unwrap();
    let (shared, limits) = (&*relay.shared, relay.limits);
    let mut raw = vec![0; DIRECT_UPLOAD];
    blake3::Hasher::new().finalize_xof().fill(&mut raw);
    let pending = |n: usize| {
        let attempt = super::super::Attempt {
            target: "127.0.0.1:1".parse().unwrap(),
            path: "/".parse().unwrap(),
            headers: Default::default(),
            tenant: 1,
            session: None,
            body: Arc::new(Bytes::copy_from_slice(&raw[..n])),
        };
        prepare(
            http::Method::POST,
            attempt,
            0,
            n,
            Arc::new(()),
            shared,
            limits,
        )
        .unwrap()
    };
    let bound = |n| upload::bound(&pending(n).open, 1, &Plan::literal(n)).unwrap() as usize;
    let n = (DIRECT_UPLOAD - 200..DIRECT_UPLOAD)
        .find(|&n| bound(n) == DIRECT_UPLOAD)
        .unwrap();
    assert_eq!(bound(n + 1), DIRECT_UPLOAD + 1);
    for (n, large) in [(n, false), (n + 1, true)] {
        let (_, prepared) = prepare_upload(pending(n), Choice::Whole, 1, shared, limits).unwrap();
        assert_eq!(matches!(prepared, Prepared::Large(..)), large, "{n}");
    }
}

// The largest guaranteed body accounts for full checkpoints as well
// as the parts, head and header fields. Actual metadata may be smaller.
#[test]
fn largest_body_fits_without_reserving_a_scatter_table() {
    struct Zeros(usize);
    impl crate::relay::Source for Zeros {
        fn len(&self) -> u64 {
            self.0 as u64
        }
        fn read_at(&self, _: u64, buf: &mut [u8]) -> io::Result<usize> {
            buf.fill(0);
            Ok(buf.len())
        }
    }
    assert_eq!(
        crate::relay::largest_body(1 << 30).unwrap(),
        crate::dedup::MAX_BODY
    );
    for memory in [64usize << 20, 96 << 20, 160 << 20] {
        let limits = Memory::new(memory, 1).unwrap();
        let size = largest_body(limits);
        assert!(size >= 800_000, "{memory}: {size}");
        let shared = Shared::new(
            None,
            crate::hints::LIMIT,
            &crate::relay::Budget::for_node(memory, 1).unwrap(),
        );

        let attempt = Attempt {
            target: "127.0.0.1:1".parse().unwrap(),
            path: "/v1/messages".parse().unwrap(),
            headers: Default::default(),
            tenant: 1,
            session: None,
            body: Arc::new(Zeros(size)),
        };
        let pending = prepare(
            http::Method::POST,
            attempt,
            1,
            size,
            std::sync::Arc::new(()),
            &shared,
            limits,
        );
        assert!(pending.is_ok(), "{memory}: a {size}-byte body refused");
        let worst = metadata_bytes(
            HEAD,
            FIELDS,
            size,
            upload::check_bytes(size),
            max_parts(size),
        );
        assert!(shared.budget.metadata.used() <= worst && worst <= limits.metadata);
        assert!(shared.budget.metadata.used() > upload::check_bytes(size));
        drop(pending);
        // One more byte exceeds a pool or the wire limit.
        let more = size + 1;
        assert!(
            more > crate::dedup::MAX_BODY
                || metadata_bytes(
                    HEAD,
                    FIELDS,
                    more,
                    upload::check_bytes(more),
                    max_parts(more)
                ) > limits.metadata
                || scan_bytes(more, true) > limits.work
        );
    }
}

#[tokio::test(start_paused = true)]
async fn stage_prepare_finishes_only_on_the_first_h2_poll() {
    let stats = Stats::default();
    let stream = StreamMeter {
        meter: Meter::new(
            &stats,
            3,
            None,
            Memory::new(usize::MAX, 1).unwrap(),
            crate::reason::AttemptId(0),
            Instant::now(),
        ),
        resend: false,
        timing: Default::default(),
    };
    let data = Bytes::from_static(b"abc");
    let open = crate::test_support::open(1, &data);
    let upload = Upload::encode(1, &open, &[data], Plan::literal(3)).unwrap();
    let permit = Encoding {
        _wire: None,
        work: Pool::default().take(1 << 20, 1 << 16).unwrap(),
    };
    let mut body =
        upload_body(stream, 1, upload, permit, CancellationToken::new(), None).into_data_stream();
    tokio::time::advance(std::time::Duration::from_millis(23)).await;
    assert_eq!(stats.outcomes.prepare.count(), 0);
    body.next()
        .within("combined OPEN and END")
        .await
        .unwrap()
        .unwrap();
    assert_eq!(stats.outcomes.prepare.snapshot()[13], 23000);
    assert_eq!(
        stats.outcomes.admit.count() + stats.outcomes.remote.count(),
        0
    );
}

// The metadata pool follows the share rule (uplink.md §8): while another
// tenant holds attempts, one tenant's attempts stop at half the pool, so the
// other's next attempt still finds metadata credit instead of
// `relay_metadata` (T-434 step 2, item 4: a 64 MiB relay).
#[test]
fn one_tenants_attempts_leave_metadata_for_another_tenant() {
    let memory = 64 << 20;
    let limits = Memory::new(memory, 1).unwrap();
    let shared = Shared::new(
        None,
        crate::hints::LIMIT,
        &crate::relay::Budget::for_node(memory, 1).unwrap(),
    );
    // About a fifth of the pool per attempt in parts (two per string).
    let data = Bytes::from(format!(r#""{}","#, "x".repeat(64)).repeat(limits.metadata / 5 / 32));
    let attempt = |tenant| {
        let size = data.len();
        prepare(
            http::Method::POST,
            Attempt {
                target: "127.0.0.1:1".parse().unwrap(),
                path: "/v1/messages".parse().unwrap(),
                headers: Default::default(),
                tenant,
                session: None,
                body: Arc::new(data.clone()),
            },
            1,
            size,
            Arc::new(()),
            &shared,
            limits,
        )
    };
    let mut held = vec![attempt(2).ok().unwrap()];
    while let Ok(pending) = attempt(1) {
        held.push(pending);
    }
    assert!(matches!(
        attempt(1),
        Err(Cause {
            reason: Reason::RelayMetadata,
            ..
        })
    ));
    let Ok(second) = attempt(2) else {
        panic!("tenant 2 refused metadata")
    };
    held.push(second);
    assert!(held.len() <= 4);
}
