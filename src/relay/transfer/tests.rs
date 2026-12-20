//! Freeze an upload while h2 still owns an unpolled body or continuation.
use super::*;
use crate::relay::{Pool, Reporting, Stats, Uplink};
use crate::test_support::Within;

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
            ),
            resend: false,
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
                wire: pool.take(1 << 20, 1 << 16).unwrap(),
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
            chunks: vec![Bytes::copy_from_slice(&raw[..n])],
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
