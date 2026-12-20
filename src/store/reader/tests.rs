//! The window cache: per tenant and frame, eight entries, newest kept.
use super::*;

fn window(tenant: i64, offset: u32) -> Window {
    Window {
        tenant,
        addr: Address {
            file: 0,
            offset,
            bytes: 64,
        },
        packed: Bytes::from(vec![offset as u8]),
        decoded: Bytes::new(),
    }
}

#[test]
fn windows_are_found_by_tenant_and_frame_and_keep_the_eight_newest() {
    let mut windows = Windows::default();
    windows.remember(window(1, 0));
    let addr = window(1, 0).addr;
    assert!(windows.find(2, addr).is_none());
    assert!(windows.find(1, window(1, 1).addr).is_none());
    assert!(windows.find(1, addr).is_some());
    // The same frame for another tenant is a separate entry; the same
    // tenant and frame replaces the older copy.
    windows.remember(window(2, 0));
    windows.remember(window(1, 0));
    assert_eq!(windows.0.len(), 2);
    for offset in 1..=7 {
        windows.remember(window(1, offset));
    }
    assert_eq!(windows.0.len(), 8);
    assert!(windows.find(2, addr).is_none());
    assert!(windows.find(1, addr).is_some());
}

#[test]
fn the_read_cache_keeps_four_spans_within_one_window() {
    let span = |offset, raw| Span {
        addr: Address {
            file: 0,
            offset,
            bytes: 64,
        },
        raw,
        start: 0,
        len: 1,
    };
    let mut cache = Cache::default();
    for offset in 0..5 {
        assert!(!cache.visit(span(offset * 100, 1)));
    }
    assert_eq!(cache.recent.len(), 4);
    let half = (WINDOW / 2) as u32;
    let mut cache = Cache::default();
    cache.visit(span(0, half));
    cache.visit(span(1000, half));
    assert_eq!(cache.recent.len(), 2);
    cache.visit(span(2000, 1));
    assert_eq!(cache.recent.len(), 2);
    assert!(cache.visit(span(1000, half)));
}
