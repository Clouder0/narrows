//! Freeze an upload while h2 still owns an unpolled body or continuation.
use super::*;
use crate::relay::{Pool, Reporting, Stats, Uplink};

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
            ),
            resend: false,
        };
        let cancel = CancellationToken::new();
        let mut body = if stage == "RESERVE" {
            reserve_body(
                meter,
                Frame::control(RESERVE, 1, &[0; 17]),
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
            let bytes = body.next().await.unwrap().unwrap();
            assert_eq!(bytes[0], OPEN);
            bytes.len() as u64
        } else {
            0
        };
        assert_eq!(count.stop(), sent, "{stage}");
        assert!(body.next().await.is_none(), "{stage} yielded after stop");
        drop(body);
        assert_eq!(count.bytes(), sent, "{stage}");
        assert_eq!(stats.traffic().uplink_bytes(), sent, "{stage}");
        assert_eq!(pool.used(), 0, "{stage}");
    }
}
