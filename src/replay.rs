//! Round 5 meas12 input on stdin. No request content or identifying metadata
//! leaves the pipe. Run only via replay.py under the load lock.
use crate::{
    dedup::{Base, MAX_BODY, Op, Plan},
    hints::Hints,
    index::now,
    upload::{self, Upload},
    wire::{BODY, END, Frames, OPEN, Open},
};
use bytes::Bytes;
use std::{
    io::{self, Read},
    sync::Mutex,
};
use tokio::time::Instant;

#[derive(Default)]
struct Total {
    raw: usize,
    zstd: usize,
    frames: usize,
    asks: usize,
    count: usize,
}

impl Total {
    fn record(&mut self, lit: &[u8], bytes: usize, query: bool) {
        self.count += 1;
        self.raw += lit.len();
        if !lit.is_empty() {
            self.zstd += zstd::bulk::compress(lit, 3).unwrap().len();
        }
        self.frames += bytes;
        self.asks += usize::from(query);
    }
    fn report(&self, label: &str) {
        let kib = self.count as f64 * 1024.;
        println!(
            "{label} n={} raw={:.3} z3={:.3} upstream={:.3} asks={} lit_bytes={}",
            self.count,
            self.raw as f64 / kib,
            self.zstd as f64 / kib,
            self.frames as f64 / kib,
            self.asks,
            self.raw
        );
    }
}

#[test]
#[ignore = "machine-local traces, tools/loadlock only"]
fn sessions() {
    let mut input = io::stdin().lock();
    let mut hints = Hints::default();
    let mut originals = std::collections::HashMap::<_, Bytes>::new();
    let mut previous = None;
    let mut reference = Total::default();
    let mut actual = Total::default();
    let mut all = Total::default();

    let mut id = 0;
    let mut sessions = 0;
    let mut size = 0;
    let mut lit_data = 0;
    let mut scan_time = std::time::Duration::ZERO;
    let mut diff_time = std::time::Duration::ZERO;
    loop {
        let mut header = [0; 4];
        input.read_exact(&mut header).unwrap();
        let n = u32::from_le_bytes(header) as usize;
        if n == 0 {
            previous = None;
            continue;
        }
        if n == u32::MAX as usize {
            break;
        }
        assert!(n <= MAX_BODY);
        let mut data = vec![0; n];
        input.read_exact(&mut data).unwrap();
        let data = Bytes::from(data);
        size += n;
        let start = Instant::now();
        let chunks = [data.slice(..n / 3), data.slice(n / 3..)];
        let (name, points, parts) = upload::scan(&chunks).unwrap();
        scan_time += start.elapsed();
        assert!(name == *blake3::hash(&data).as_bytes());
        let mut open = Open {
            method: http::Method::POST,
            tenant: 1,
            session: None,
            target: "127.0.0.1:1".parse().unwrap(),
            path: "/v1/messages".parse().unwrap(),
            size: n,
            hash: name,
            headers: Default::default(),
            base: Base::None,
            points: points.clone(),
        };
        let literals = |plan: &Plan| {
            let mut lit = Vec::new();
            for op in &plan.ops {
                if let Op::Lit(at, len) = *op {
                    lit.extend_from_slice(&data[at as usize..(at + len) as usize]);
                }
            }
            assert_eq!(lit.len(), plan.lit);
            lit
        };
        let start = Instant::now();
        let hit = hints.index.best(1, &points, now());
        let mut plan = Plan::choose(name, &parts, hit.clone(), false);
        diff_time += start.elapsed();
        let mut wire = 0;
        let mut emit = |plan: Plan| {
            id += 1;
            open.base = plan.base;
            let mut frames = Frames::default();
            let mut base = None;
            let mut offset: usize = 0;
            let mut ended = false;
            let upload = Upload::encode(id, &open, &chunks, plan).unwrap();
            for buf in std::iter::once(upload.open).chain(upload.body.into_iter().map(|b| b.bytes))
            {
                wire += buf.len();
                frames.push(&buf);
                while let Some(frame) = frames.next().unwrap() {
                    assert_eq!(frame.1, id);
                    assert!(!ended);
                    match frame.0 {
                        OPEN => {
                            if let Base::Named { name, .. } =
                                Open::decode(&frame.2[8..]).unwrap().base
                            {
                                base = Some(&originals[&name]);
                            }
                        }
                        BODY => {
                            if frame.2[0] != 1 {
                                lit_data += frame.2.len() - 1;
                            }
                            let payload = upload::expand(
                                frame.2,
                                &data[offset.saturating_sub(crate::wire::LIT_PREFIX)..offset],
                            )
                            .unwrap();
                            let bytes = match Op::decode(&payload).unwrap() {
                                Op::Copy(at, len) => {
                                    &base.unwrap()[at as usize..(at + len) as usize]
                                }
                                Op::Lit(at, len) => &payload[at as usize..(at + len) as usize],
                            };
                            // Never print trace contents, even on a mismatch.
                            assert!(data[offset..].starts_with(bytes));
                            offset += bytes.len();
                        }
                        END => ended = true,
                        _ => panic!("unexpected replay frame"),
                    }
                }
            }
            assert_eq!(ended, open.base != Base::Ask);
            assert_eq!(offset, if ended { n } else { 0 });
        };
        let ask = plan.base == Base::Ask;
        if ask {
            emit(plan);
            // The two indexes agree in this replay (no restarts or expiry).
            plan = Plan::choose(name, &parts, hit, true);
        }
        let replaced = plan.base.replaced();
        let lit = literals(&plan);
        emit(plan);
        if previous.is_some() {
            let measured = Plan::choose(name, &parts, previous, true);
            reference.record(&literals(&measured), 0, false);
            actual.record(&lit, wire, ask);
        } else {
            sessions += 1;
        }
        all.record(&lit, wire, ask);
        previous = Some((name, parts.clone()));
        hints.stored(1, name, points, parts, replaced);
        originals.insert(name, data);
        originals.retain(|name, _| hints.index.entries.contains_key(&(1, *name)));
    }
    reference.report("previous");
    actual.report("content");
    all.report("including_first");
    println!("lit_data_B={lit_data} upstream_B={}", all.frames);
    // Last two columns are exact literal byte counts with the original
    // BLAKE3 hints, respectively excluding and including first turns.
    let (expected_sessions, count, raw, z3, follow, total) =
        match std::env::var("SAMPLE").unwrap().as_str() {
            "cc" => (120, 2744, 9.6, 5.4, 27_569_058, 33_530_968),
            "codex" => (19, 3073, 16.2, 11.0, 50_843_217, 53_093_781),
            "codeximg" => (4, 6570, 51.3, 36.3, 344_910_897, 345_579_524),
            _ => panic!(),
        };
    assert_eq!((sessions, actual.count), (expected_sessions, count));
    assert!(actual.raw.abs_diff(follow) <= follow / 100);
    assert!(all.raw.abs_diff(total) <= total / 100);
    for (value, baseline) in [(actual.raw, raw), (actual.zstd, z3)] {
        let ratio = value as f64 / (count as f64 * 1024. * baseline);
        assert!((0.95..=1.05).contains(&ratio));
    }
    let path = std::path::PathBuf::from(std::env::var_os("SNAPSHOT").unwrap());
    let entries = hints.index.entries.len();
    let cache = Mutex::new(hints);
    let start = Instant::now();
    Hints::save(&cache, &path).unwrap();
    let elapsed = start.elapsed();
    assert_eq!(Hints::load(&path).unwrap().index.entries.len(), entries);
    println!(
        "sessions={sessions} bytes={size} scan_s={:.3} select_s={:.3} entries={entries} snapshot_B={} write_ms={:.3}",
        scan_time.as_secs_f64(),
        diff_time.as_secs_f64(),
        path.metadata().unwrap().len(),
        elapsed.as_secs_f64() * 1000.
    );
}
