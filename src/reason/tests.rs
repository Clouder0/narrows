//! Check the registry's codes, the attempt id and the failure-line limit.
use super::*;

#[test]
fn codes_round_trip_and_unknown_or_local_codes_are_errors() {
    let mut seen = std::collections::HashSet::new();
    for &reason in Reason::ALL {
        assert!(seen.insert(reason.as_str()), "{}", reason.as_str());
        let prefix = match reason.hop() {
            Hop::Relay => "relay_",
            Hop::Outer => "outer_",
            Hop::Inner => "inner_",
        };
        assert!(reason.as_str().starts_with(prefix), "{}", reason.as_str());
        assert!(!matches!(
            reason.outcome(),
            Outcome::Complete | Outcome::Cancelled
        ));
        if reason.hop() != Hop::Relay {
            assert_eq!(Reason::from_code(reason.code()).unwrap(), reason);
        }
    }
    let wire: Vec<u8> = Reason::ALL
        .iter()
        .filter(|r| r.hop() != Hop::Relay)
        .map(|&r| r as u8)
        .collect();
    for code in 0..=255u8 {
        assert_eq!(
            Reason::from_code(code).is_ok(),
            wire.contains(&code),
            "{code:#x}"
        );
    }
    assert_eq!(Reason::COUNT, 47);
}

#[test]
fn a_thousand_failures_in_one_second_write_twenty_lines_then_count_the_rest() {
    let log = FailureLog::new();
    let mut out = Vec::new();
    let failure = Failure {
        attempt: AttemptId(0x0123_4567_89ab_cdef),
        stream: 7,
        lane: Some(1),
        tenant: -3,
        reason: Reason::OuterSmallBacklog,
        detail: "a \"quoted\" literal",
    };
    for _ in 0..1000 {
        log.write_at(&mut out, 5, &failure);
    }
    let text = String::from_utf8(out).unwrap();
    assert_eq!(text.lines().count(), 20);
    assert_eq!(
        text.lines().next().unwrap(),
        "narrows: failed attempt=0123456789abcdef stream=7 lane=1 tenant=-3 outcome=full \
         reason=outer_small_backlog detail=\"a \\\"quoted\\\" literal\""
    );
    let mut next = Vec::new();
    log.write_at(
        &mut next,
        6,
        &Failure {
            lane: None,
            ..failure
        },
    );
    let next = String::from_utf8(next).unwrap();
    assert!(next.contains(" lane=- "), "{next}");
    assert!(next.ends_with(" suppressed=980\n"), "{next}");
    let mut last = Vec::new();
    log.write_at(&mut last, 6, &failure);
    assert!(!String::from_utf8(last).unwrap().contains("suppressed"));
}

#[test]
fn attempt_ids_share_the_process_half_and_count_up() {
    let (a, b) = (AttemptId::next(), AttemptId::next());
    assert_eq!(a.0 >> 32, b.0 >> 32);
    assert_ne!(a, b);
    assert_eq!(format!("{}", AttemptId(1)), "0000000000000001");
}
