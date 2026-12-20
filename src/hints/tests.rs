//! Exercise tenant lookup, eviction and snapshots without an inner store.
use super::*;
use crate::{
    dedup::{Base, Plan},
    store::Store,
    wire::Open,
};

#[test]
fn hints_vectors() {
    use crate::vectors::{VOLUME, golden};
    let dir = crate::test_support::Temp::create();
    let path = dir.0.join("hints");
    let mut hints = Hints::default();
    hints.bind(VOLUME);
    let time = || 1_800_000_000;
    for (id, tenant) in [(1, 42), (2, 17)] {
        let bytes = document(id, 0);
        let (hash, points) = crate::upload::digest_body(&bytes);
        let parts = crate::fingerprint(&bytes).unwrap();
        hints.insert((tenant, hash), points, parts, time() - id as u64);
    }
    let cache = Mutex::new(hints);
    Hints::save_at(&cache, &path, time).unwrap();
    let bytes = fs::read(&path).unwrap();
    golden("hints", &bytes);
    let restored = Hints::read_at(&path, LIMIT, time).unwrap();
    assert_eq!(restored.entries.len(), 2);
    Hints::save_at(&Mutex::new(restored), &path, time).unwrap();
    assert_eq!(fs::read(&path).unwrap(), bytes);
}

fn document(id: usize, round: usize) -> Vec<u8> {
    serde_json::to_vec(&(
        "s".repeat(8192),
        format!("{id:04}{}", "h".repeat(96 * 1024)),
        format!("{round}{}", "x".repeat(5120)),
        "tools".repeat(3277),
    ))
    .unwrap()
}

fn call(cache: &mut Hints, store: &Store, id: usize, round: usize) -> (usize, usize) {
    let (ask, lit, base) = turn(cache, store, document(id, round));
    if round > 0 {
        let Base::Named { name, .. } = base else {
            panic!()
        };
        assert_eq!(name, *blake3::hash(&document(id, round - 1)).as_bytes());
    }
    (ask, lit)
}

fn turn(cache: &mut Hints, store: &Store, body: Vec<u8>) -> (usize, usize, Base) {
    let (hash, points) = crate::upload::digest_body(&body);
    let parts = crate::fingerprint(&body).unwrap();
    let candidate = cache.best(42, &points, now());
    let mut plan = Plan::choose(hash, &parts, candidate, false);
    let mut open = Open {
        method: http::Method::POST,
        tenant: 42,
        attempt: 0,
        session: Some(1),
        target: "127.0.0.1:1".parse().unwrap(),
        path: "/".parse().unwrap(),
        size: body.len(),
        hash,
        headers: Default::default(),
        points,
        base: plan.base,
    };
    let ask = plan.base == Base::Ask;
    if ask {
        let reply = store.best(&open).unwrap();
        let candidate = if reply.is_empty() {
            None
        } else {
            Some((
                *reply.first_chunk().unwrap(),
                read_parts(&reply[32..]).unwrap(),
            ))
        };
        plan = Plan::choose(hash, &parts, candidate, true);
        open.base = plan.base;
    }
    let mut write = store.begin(&open).unwrap().unwrap();
    write.append(&body);
    assert_eq!(write.commit().as_ref(), hash);
    cache.stored(
        open.tenant,
        hash,
        open.points,
        parts,
        plan.base.replaced(),
        now,
    );
    (usize::from(ask), plan.lit, plan.base)
}

#[test]
fn two_live_branches_sharing_prefix() {
    let store = Store::default();
    let mut hints = Hints::default();
    hints.bind(store.volume);
    for round in 0..6 {
        for b in 0..2 {
            let body = serde_json::to_vec(&(
                "s".repeat(700 * 1024),
                format!("{b}{}", "q".repeat(70 * 1024)),
                (0..round)
                    .map(|r| format!("{b}-{r}{}", "t".repeat(5000)))
                    .collect::<Vec<_>>(),
            ))
            .unwrap();
            let (ask, lit, _) = turn(&mut hints, &store, body);
            if round > 0 {
                assert_eq!(ask, 0, "branch {b} round {round} sent {lit} B");
                assert!(
                    (5003..=5012).contains(&lit),
                    "branch {b} round {round} sent {lit} B"
                );
            }
        }
    }
}

#[test]
fn lost_hints_shared_prefix_partial_restart_no_extra_literal_bytes() {
    let dir = crate::test_support::Temp::create();
    let path = dir.0.join("hints");
    let run = |clear: bool| {
        let store = Store::default();
        let mut hints = Hints::default();
        hints.bind(store.volume);
        const N: usize = 32;
        for id in 0..N {
            call(&mut hints, &store, id, 0);
        }
        assert_eq!(hints.entries.len(), N);
        if clear {
            hints = Hints::default();
            hints.bind(store.volume);
        }
        let mut lit = 0;
        let mut asks = [0; N];
        for round in 1..=3 {
            for (id, count) in asks.iter_mut().enumerate() {
                if clear && round == 1 && id == N / 2 {
                    Hints::save(&Mutex::new(hints), &path).unwrap();
                    let bytes = fs::read(&path).unwrap();
                    assert!(bytes.len() < N * 512);
                    hints = Hints::load(&path).unwrap();
                    hints.bind(store.volume);
                    assert_eq!(hints.entries.len(), N / 2);
                    fs::write(&path, &bytes[..bytes.len() - 1]).unwrap();
                    assert!(Hints::load(&path).is_err());
                }
                let (ask, sent) = call(&mut hints, &store, id, round);
                *count += ask;
                lit += sent;
            }
        }
        assert_eq!(asks, [usize::from(clear); N]);
        assert_eq!(hints.entries.len(), N);
        hints.bind([17; 16]);
        assert!(hints.entries.is_empty());
        lit
    };
    let warm = run(false);
    assert!(warm > 0 && warm < 32 * 3 * 6000);
    assert_eq!(warm, run(true));
}

#[test]
fn scoped_name_retirement_age_and_bounded_churn() {
    let parts = |hash| Parts::from([Part { hash, len: 1 }]);
    let mut index = Hints::new(3 * 900);
    let a = [1; 32];
    let b = [2; 32];
    index.insert((1, a), vec![1, 2].into(), parts(0), 0);
    index.insert((2, a), vec![1, 2].into(), parts(1), 0);
    index.insert((1, b), vec![1, 3].into(), parts(2), 0);
    assert_eq!(index.best(1, &[1, 2], 1), Some((a, parts(0))));
    assert_eq!(index.best(1, &[1], 1), Some((b, parts(2))));
    assert_eq!(index.best(2, &[1, 3], 1), Some((a, parts(1))));
    assert_eq!(index.best(2, &[3], 1), None);
    index.stored(1, [3; 32], Points::default(), parts(3), Some(b), || 2);
    assert!(!index.entries.contains_key(&(1, b)));
    assert_eq!(index.best(1, &[1, 3], 2), Some((a, parts(0))));
    assert_eq!(index.best(1, &[2], 3601), Some((a, parts(0))));
    assert_eq!(index.best(1, &[2], 7200), Some((a, parts(0))));
    assert_eq!(index.best(1, &[2], 10800), None);
    for i in 0..1000 {
        let evicted = index.insert((i, b), vec![1, i as u64].into(), parts(1), 11000);
        assert_eq!(evicted, u64::from(i >= 3));
        assert_eq!(index.best(i, &[1], 11001), Some((b, parts(1))));
        assert!(index.charged <= index.limit && index.entries.len() <= 3);
        assert_eq!(index.by_age.len(), index.entries.len());
        assert!(index.prefixes.len() <= 6);
    }
    index.expire(14601);
    assert_eq!(index.charged, 0);
    assert!(index.prefixes.is_empty());
}

#[test]
fn snapshot_rejects_future_entries_and_expires_at_one_hour() {
    let dir = crate::test_support::Temp::create();
    let path = dir.0.join("hints");
    let body = document(0, 0);
    let (hash, points) = crate::upload::digest_body(&body);
    let parts = crate::fingerprint(&body).unwrap();
    let mut hints = Hints::default();
    hints.stored(1, hash, points.clone(), parts.clone(), None, || 100);
    let cache = Mutex::new(hints);
    let pool = crate::budget::Pool::default();
    let needed = cache.lock().unwrap().charged + (4 << 20);
    assert!(Hints::snapshot(&cache, &path, || 3699, &pool, needed - 1).is_err());
    assert!(!path.exists());
    Hints::snapshot(&cache, &path, || 3699, &pool, needed).unwrap();
    assert_eq!(pool.used(), 0);
    let read = |time| Hints::read_at(&path, LIMIT, || time).unwrap();
    assert!(read(99).is_empty());
    assert_eq!(read(3699).best(1, &points, 3699), Some((hash, parts)));
    assert!(read(3700).is_empty());
    let mut bad = fs::read(&path).unwrap();
    *bad.last_mut().unwrap() ^= 1;
    fs::write(&path, bad).unwrap();
    assert!(Hints::read_at(&path, LIMIT, || 3699).is_err());
    Hints::save_at(&cache, &path, || 3700).unwrap();
    assert!(cache.lock().unwrap().is_empty());
    assert!(read(100).is_empty());
}

#[test]
fn live_lookup_refreshes_age_even_on_a_clock_step_back() {
    let mut hints = Hints::default();
    let parts = Parts::from([Part { hash: 1, len: 4096 }]);
    hints.stored(1, [1; 32], [42].into(), parts, None, || 100);
    assert!(hints.best(1, &[42], 99).is_some());
    assert!(hints.best(1, &[42], 3699).is_none());
}

#[test]
fn snapshot_validates_row_limits_before_reading_variable_fields() {
    use crate::dedup::{MAX_BODY, MAX_PARTS};
    let dir = crate::test_support::Temp::create();
    let path = dir.0.join("hints");
    let mut hints = Hints::default();
    let parts: Parts = vec![
        Part {
            hash: 12,
            len: 4096
        };
        MAX_PARTS
    ]
    .into();
    let points: Points = vec![9; point_count(MAX_BODY)].into();
    hints.stored(1, [2; 32], points.clone(), parts.clone(), None, || 1);
    Hints::save_at(&Mutex::new(hints), &path, || 1).unwrap();
    let mut recovered = Hints::read_at(&path, LIMIT, || 1).unwrap();
    assert_eq!(recovered.best(1, &points, 1).unwrap().1, parts);

    // Keep a valid checksum and one complete fixed header. A part table
    // length must not drive an unbounded resize, and the parts must reach
    // the first checkpoint because they alone determine the point count.
    let mut bytes = fs::read(&path).unwrap();
    bytes.truncate(20 + 48);
    let small = [&12u64.to_le_bytes()[..], &4095u32.to_le_bytes()].concat();
    for (len, table, expected) in [
        (12, vec![], "invalid hint parts length"),
        (12 * MAX_PARTS + 1, vec![], "invalid hint parts length"),
        (12, small, "hint body below the first checkpoint"),
    ] {
        let mut row = bytes.clone();
        crate::wire::varint(len as u64, &mut row);
        row.extend_from_slice(&table);
        row.extend_from_slice(&crate::CRC.checksum(&row).to_le_bytes());
        fs::write(&path, row).unwrap();
        let error = Hints::read_at(&path, LIMIT, || 1).err().unwrap();
        assert_eq!(error.to_string(), expected);
    }
}

#[test]
fn charges_exact_costs_and_resizes_down_to_the_limit() {
    let parts = || Parts::from(vec![Part { hash: 0, len: 1 }; 3]);
    let cost = 512 + 2 * 160 + 3 * size_of::<Part>();
    let mut index = Hints::new(2 * cost);
    // The second entry fits exactly: nothing is evicted.
    for (i, name) in [[1; 32], [2; 32]].into_iter().enumerate() {
        assert_eq!(index.insert((1, name), vec![1, 2].into(), parts(), 0), 0);
        assert_eq!(index.usage(), ((i + 1) * cost, 2 * cost, i + 1));
    }
    index.resize(2 * cost);
    assert_eq!(index.usage(), (2 * cost, 2 * cost, 2));
    index.resize(2 * cost - 1);
    assert_eq!(index.usage(), (cost, 2 * cost - 1, 1));
    assert!(index.entries.contains_key(&(1, [2; 32])));
    // An entry may cost exactly the limit, not one byte more.
    let mut index = Hints::new(cost);
    assert_eq!(index.insert((1, [1; 32]), vec![1, 2].into(), parts(), 0), 0);
    assert_eq!(index.usage(), (cost, cost, 1));
    let mut index = Hints::new(cost - 1);
    assert_eq!(index.insert((1, [1; 32]), vec![1, 2].into(), parts(), 0), 0);
    assert_eq!(index.usage(), (0, cost - 1, 0));
}

// T-430 review N9: a symbolic link at the temporary name fails the save
// instead of truncating the file it points to.
#[test]
fn a_snapshot_never_writes_through_a_link_at_its_temporary_name() {
    let dir = crate::test_support::Temp::create();
    let path = dir.0.join("hints");
    let victim = dir.0.join("victim");
    std::fs::write(&victim, b"keep").unwrap();
    let mut tmp = path.as_os_str().to_owned();
    tmp.push(format!(".{}.tmp", std::process::id()));
    std::os::unix::fs::symlink(&victim, &tmp).unwrap();
    assert!(Hints::save(&Mutex::new(Hints::default()), &path).is_err());
    assert_eq!(std::fs::read(&victim).unwrap(), b"keep");
}
