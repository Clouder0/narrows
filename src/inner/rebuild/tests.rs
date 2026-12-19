//! Test final-byte release directly, independent of connection timing.
use super::*;
fn gate() -> Gate {
    Gate {
        expected: *blake3::hash(b"abc").as_bytes(),
        remaining: 3,
        hash: blake3::Hasher::new(),
        last: None,
    }
}
#[test]
fn only_a_verified_end_releases_the_last_byte() {
    let mut good = gate();
    assert_eq!(good.literal(Bytes::from_static(b"abc")).unwrap(), "ab");
    assert_eq!(good.end().unwrap(), b'c');
    let mut wrong = gate();
    assert_eq!(wrong.literal(Bytes::from_static(b"abd")).unwrap(), "ab");
    assert!(wrong.end().is_err());
    let mut short = gate();
    short.literal(Bytes::from_static(b"ab")).unwrap();
    assert!(short.end().is_err());
    assert!(gate().literal(Bytes::from_static(b"abcd")).is_err());
    for expected in [[0; 32], *blake3::hash(b"").as_bytes()] {
        let mut g = Gate { expected, ..gate() };
        assert_eq!(g.literal(Bytes::from_static(b"abc")).unwrap(), "ab");
        assert!(g.end().is_err());
    }
}
