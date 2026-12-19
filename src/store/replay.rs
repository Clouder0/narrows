//! Synthetic sliding histories. Run only with store-replay.py under loadlock.
use super::*;
use crate::upload::digest_body;
use rand::{RngExt, SeedableRng, rngs::SmallRng};
use std::{
    fs,
    os::unix::fs::MetadataExt,
    time::{Duration, Instant},
};

#[derive(Default)]
struct Stats {
    calls: u64,
    bytes: [u64; 4],
    seeks: usize,
    max: usize,
}

impl Stats {
    fn print(&self, name: &str) {
        let avg = self.bytes.map(|n| n as f64 / self.calls as f64 / 1024.);
        println!(
            "{name} n={} KiB lit/record/use/compact={:.3?} sum={:.3} seeks avg={:.2} max={}",
            self.calls,
            avg,
            avg.iter().sum::<f64>(),
            self.seeks as f64 / self.calls as f64,
            self.max
        );
    }
}

struct Conversation {
    open: Open,
    body: Vec<u8>,
    delta: usize,
    alphabet: u8,
}
fn random(dst: &mut [u8], alphabet: u8, rng: &mut SmallRng) {
    rng.fill(dst);
    for v in dst {
        *v = b'A' + ((*v as u16 * alphabet as u16) >> 8) as u8;
        if *v == b'\\' {
            *v = b'0';
        }
    }
}
impl Conversation {
    fn start(store: &Store, tenant: i64, kind: usize, rng: &mut SmallRng) -> Self {
        let (kib, delta, prefix, alphabet) = [
            (505, 9830, 7, 21),
            (1578, 16589, 14, 41),
            (3641, 52531, 21, 49),
        ][kind];
        let size = kib * 1024;
        let mut body = vec![0; size];
        let at = size - 32 * delta - 2;
        random(&mut body[2..at], prefix, rng);
        random(&mut body[at..size - 2], alphabet, rng);
        body[..2].copy_from_slice(b"[\"");
        body[size - 2..].copy_from_slice(b"\"]");
        let (hash, points) = digest_body(&body);
        let open = Open {
            method: http::Method::POST,
            tenant,
            session: None,
            target: "127.0.0.1:1".parse().unwrap(),
            path: "/".parse().unwrap(),
            size,
            hash,
            headers: Default::default(),
            base: Base::None,
            points,
        };
        let before = usage(store);
        let mut w = store.begin(&open).unwrap().unwrap();
        w.append(&body);
        assert_eq!(w.commit().as_ref(), open.hash);
        if tenant < 3 {
            println!("kind={kind} initial_B={}", usage(store) - before);
        }
        Self {
            body,
            open,
            delta,
            alphabet,
        }
    }

    fn turn(&mut self, store: &Store, rng: &mut SmallRng, stats: &mut Stats) {
        let size = self.body.len();
        let at = size - 32 * self.delta - 2;
        let end = size - self.delta - 2;
        self.body.copy_within(at + self.delta..size - 2, at);
        random(&mut self.body[end..size - 2], self.alphabet, rng);
        self.open.base = Base::Named {
            name: self.open.hash,
            selected: false,
            replace: true,
        };
        (self.open.hash, self.open.points) = digest_body(&self.body);
        let before = store.log.lock().unwrap().written;
        let mut w = store.begin(&self.open).unwrap().unwrap();
        let mut offset = 0;
        let mut check = |b: &[u8]| {
            assert!(self.body[offset..].starts_with(b));
            offset += b.len();
            Ok(())
        };
        w.copy(0, at as u32, &mut check).unwrap();
        w.copy((at + self.delta) as u32, (end - at) as u32, &mut check)
            .unwrap();
        assert_eq!(offset, end);
        w.append(&self.body[end..]);
        let seeks = 1 + w.base.as_ref().unwrap().cache.seeks;
        assert!(seeks <= 33);
        stats.max = stats.max.max(seeks);
        stats.seeks += seeks;
        stats.calls += 1;
        assert_eq!(w.commit().as_ref(), self.open.hash);
        let after = store.log.lock().unwrap().written;
        for i in 0..4 {
            stats.bytes[i] += after[i] - before[i];
        }
    }
}

fn disk(path: &Path) -> (u64, u64) {
    let mut total = 0;
    let mut index = 0;
    for file in fs::read_dir(path).unwrap() {
        let file = file.unwrap();
        let meta = file.metadata().unwrap();
        total += meta.blocks() * 512;
        if file.file_name().to_str().unwrap().starts_with("index.") {
            index += meta.len();
        }
    }
    (total, index)
}

fn cold(path: &Path) {
    for f in fs::read_dir(path).unwrap() {
        let f = File::open(f.unwrap().path()).unwrap();
        f.sync_all().unwrap();
        rustix::fs::fadvise(&f, 0, None, rustix::fs::Advice::DontNeed).unwrap();
    }
}

fn usage(store: &Store) -> u64 {
    store.log.lock().unwrap().written.iter().sum()
}

#[test]
#[ignore = "tools/loadlock only"]
fn disk_replay() {
    let minutes = std::env::var("REPLAY_MINUTES")
        .unwrap()
        .parse::<u64>()
        .unwrap();
    let dir = Temp::under(&std::env::temp_dir());
    let store = Store::open(&dir.0).unwrap();
    let mut rng = SmallRng::seed_from_u64(256);
    let mut stats: [Stats; 3] = Default::default();
    let mut conversations = (0..48)
        .map(|i| Conversation::start(&store, i, (i % 3) as usize, &mut rng))
        .collect::<Vec<_>>();
    let start = Instant::now();
    let mut turns = 0;
    let mut snapshot_writes = 0;
    let mut tail = vec![];
    let count = minutes.max(3);
    for minute in 1..=count {
        let previous = usage(&store);
        let target = if minutes == 0 {
            previous + 96_000_000
        } else if minute > count - 2 {
            previous + 350_000_000
        } else {
            (12 << 30) * minute / (count - 2)
        };
        while usage(&store) < target {
            let i = turns % conversations.len();
            conversations[i].turn(&store, &mut rng, &mut stats[i % 3]);
            turns += 1;
            if minutes > 0 {
                let fraction = (usage(&store) - previous) as f64 / (target - previous) as f64;
                let due = Duration::from_secs_f64(60. * (minute as f64 - 1. + fraction));
                if let Some(wait) = due.checked_sub(start.elapsed()) {
                    std::thread::park_timeout(wait);
                }
            }
        }
        tail.push(usage(&store) - if minute == 1 { 0 } else { previous });
        let save = Instant::now();
        if minute < count {
            store.checkpoint().unwrap();
            let n = *store.sequence.lock().unwrap();
            snapshot_writes += fs::metadata(dir.0.join(format!("index.{}", n % 2)))
                .unwrap()
                .len();
        }
        let ms = save.elapsed().as_millis();
        let (allocated, index) = disk(&dir.0);
        let log = store.log.lock().unwrap();
        println!(
            "minute={minute} sec={:.1} turns={turns} files={} log_B={} disk_B={allocated} index_B={index} checkpoint_ms={ms} snapshot_writes_B={snapshot_writes} names={} candidates={}",
            start.elapsed().as_secs_f64(),
            log.ends.len(),
            log.written.iter().sum::<u64>(),
            log.index.entries.len(),
            log.index.points.len()
        );
        assert!(allocated < 15 << 30);
    }
    for (s, name) in stats.iter().zip(["cc", "codex", "image"]) {
        s.print(name);
    }
    let volume = store.volume;
    drop(store);
    for n in [count - 1, count - 2, 0] {
        cold(&dir.0);
        let t = Instant::now();
        let store = Store::open(&dir.0).unwrap();
        let sec = t.elapsed().as_secs_f64();
        assert_eq!(store.volume, volume);
        assert_eq!(*store.sequence.lock().unwrap(), n);
        cold(&dir.0);
        let reads = Instant::now();
        let mut seeks = vec![];
        for c in &conversations {
            let mut r = Reader::new(store.access((c.open.tenant, c.open.hash)).unwrap().unwrap());
            let mut at = 0;
            r.all(&store, |b| {
                assert!(c.body[at..].starts_with(b));
                at += b.len();
                Ok(())
            })
            .unwrap();
            assert_eq!(at, c.body.len());
            seeks.push(1 + r.cache.seeks);
        }
        assert!(*seeks.iter().max().unwrap() <= 33);
        println!(
            "checkpoint={n} scan_B={} open_s={sec:.3} cold_48_ms={} seeks_avg={:.2} max={}",
            tail[n as usize..].iter().sum::<u64>(),
            reads.elapsed().as_millis(),
            seeks.iter().sum::<usize>() as f64 / seeks.len() as f64,
            seeks.iter().max().unwrap()
        );
        if n != 0 {
            fs::remove_file(dir.0.join(format!("index.{}", n % 2))).unwrap();
        }
    }
}

fn cpu_ns() -> i64 {
    use rustix::time::{ClockId, clock_gettime};
    let t = clock_gettime(ClockId::ThreadCPUTime);
    t.tv_sec * 1_000_000_000 + t.tv_nsec
}

// Use real admission counts. Scale both the device and the appended
// bytes, but keep the real catalog, checkpoints, and fallocate overhead.
#[test]
#[ignore = "tools/loadlock only"]
fn lifecycle() {
    use super::tests::{at, simulated};
    let mut rng = SmallRng::seed_from_u64(258);
    for (rpm, kib) in [(20000, 15), (7500, 41), (3000, 110)] {
        let scale = 8;
        let volume = (20u64 << 30) / scale;
        let dir = Temp::under(&std::env::temp_dir());
        let store = simulated(&dir.0, 0);
        let capacity = {
            let mut l = store.log.lock().unwrap();
            l.file_bytes = (256 << 20) / scale;
            l.capacity = log::capacity(volume, l.file_bytes);
            l.capacity
        };
        let mut high = 0;
        let mut max_files = 0;
        let mut count = 0;
        let mut max_ms = 0;
        let mut prev = None;
        let len = (kib * 1024 / scale) as usize;
        let mut bytes = vec![0; len - 142];
        bytes.truncate(bytes.len() - point_count(bytes.len()) * 8);
        let mut open = Open {
            method: http::Method::POST,
            tenant: 1,
            session: None,
            target: "127.0.0.1:1".parse().unwrap(),
            path: "/".parse().unwrap(),
            hash: [0; 32],
            size: bytes.len(),
            headers: Default::default(),
            points: vec![1; point_count(bytes.len())].into(),
            base: Base::None,
        };
        for minute in 0..70 {
            for turn in 0..rpm {
                let t = minute * 60 + 60 * turn / rpm;
                at(&store, t);
                rng.fill(&mut bytes[..]);
                open.hash = *blake3::hash(&bytes).as_bytes();
                if let Some(name) = prev {
                    open.base = Base::Named {
                        name,
                        replace: true,
                        selected: false,
                    };
                }
                prev = Some(open.hash);
                let mut w = store.begin(&open).unwrap().unwrap();
                w.append(&bytes);
                assert_eq!(w.commit().as_ref(), open.hash);
                let full = store.full();
                if full || turn + 1 == rpm {
                    let before = store.log.lock().unwrap().ends.len();
                    max_files = max_files.max(before);
                    let start = Instant::now();
                    store.checkpoint().unwrap();
                    max_ms = max_ms.max(start.elapsed().as_millis());
                    if full {
                        count += 1;
                        assert!(store.log.lock().unwrap().ends.len() < before);
                    }
                    let (allocated, _) = disk(&dir.0);
                    high = high.max(allocated);
                    assert!(allocated <= volume * 7 / 10);
                }
            }
        }
        let current = store.read(1, open.hash).unwrap();
        assert_eq!(current, bytes);
        let log = store.log.lock().unwrap();
        assert!(count > 0 && max_files == capacity && !log.ends.contains_key(&0));
        println!(
            "rpm={rpm} minutes=70 scale={scale} cap={capacity} early={count} disk_peak_B={high} actual_B_call={} max_checkpoint_ms={max_ms} names={}",
            log.written.iter().sum::<u64>() / (70 * rpm),
            log.index.entries.len()
        );
    }
}

#[test]
#[ignore = "tools/loadlock only"]
fn movement() {
    use super::tests::{at, simulated};
    let mut rng = SmallRng::seed_from_u64(258);
    for kind in 0..3 {
        let dir = Temp::under(&std::env::temp_dir());
        let store = simulated(&dir.0, 0);
        store.log.lock().unwrap().file_bytes = 16 << 20;
        let mut stats = Stats::default();
        let mut conv = (0..12)
            .map(|id| Conversation::start(&store, 10 + id, kind, &mut rng))
            .collect::<Vec<_>>();
        let mut reclaim = 0;
        let mut moved = 0;
        let mut checkpoints = 0;
        for minute in 1..=140 {
            at(&store, minute * 60);
            for c in &mut conv {
                c.turn(&store, &mut rng, &mut stats);
            }
            let before = usage(&store);
            let start = cpu_ns();
            store.reclaim(false).unwrap();
            reclaim += cpu_ns() - start;
            moved += usage(&store) - before;
            let start = cpu_ns();
            store.snapshot(minute).unwrap();
            store.log.lock().unwrap().unlink().unwrap();
            checkpoints += cpu_ns() - start;
        }
        assert!(moved > 0);
        for c in &conv {
            assert_eq!(store.read(c.open.tenant, c.open.hash).unwrap(), c.body);
        }
        println!(
            "kind={kind} calls={} total_B={} move_B={moved} move_amp={:.4} reclaim_cpu_ms={} snapshot_cpu_ms={}",
            stats.calls,
            usage(&store),
            usage(&store) as f64 / (usage(&store) - moved) as f64,
            reclaim / 1000000,
            checkpoints / 1000000
        );
    }
}

// Worst-case critical sections inherited from slice 3. Force one ordinary
// reader to contend with each operation, independent of scheduler luck.
#[test]
#[ignore = "tools/loadlock only"]
fn contention() {
    use super::tests::simulated;
    let dir = Temp::under(&std::env::temp_dir());
    let store = simulated(&dir.0, 0);
    let data = vec![17; WINDOW];
    let mut log = store.log.lock().unwrap();
    log.file_bytes = 256 << 20;
    let now = log.now();
    let src = log.append(&frame(DATA, &data).unwrap(), now).unwrap();
    let name = *blake3::hash(&data).as_bytes();
    let version = Version {
        key: (1, name),
        size: WINDOW,
        base: Base::None,
        time: now,
        points: vec![123; point_count(WINDOW)].into(),
        spans: vec![span(src, WINDOW)],
        moved: None,
    };
    let addr = log.append(&version.encode().unwrap(), now).unwrap();
    log.index.publish(addr, version);
    // Synthetic metadata only. No reader uses any of the filler entries.
    for i in 2..=1_300_000 {
        log.index.publish(
            Address {
                offset: i as u32,
                ..addr
            },
            Version {
                key: (i, name),
                size: 4096,
                base: Base::None,
                time: now,
                points: if i <= 249980 {
                    vec![123].into()
                } else {
                    Default::default()
                },
                spans: vec![span(src, 4096)],
                moved: None,
            },
        );
    }
    drop(log);
    for op in ["save", "compact"] {
        std::thread::scope(|scope| {
            let mut log = store.log.lock().unwrap();
            let (tx, rx) = std::sync::mpsc::sync_channel(0);
            let s = &store;
            let reader = scope.spawn(move || {
                let t = Instant::now();
                tx.send(()).unwrap();
                let got = s.read(1, name).unwrap();
                assert_eq!(got.len(), WINDOW);
                t.elapsed().as_micros()
            });
            rx.recv().unwrap();
            let start = Instant::now();
            if op == "save" {
                let mut bytes = Vec::with_capacity(log.index.encoded_size());
                log.index.save(&mut bytes);
                assert_eq!(bytes.len(), log.index.encoded_size());
            } else {
                let spans = compact(&mut log, vec![span(src, WINDOW); 100], None).unwrap();
                assert_eq!(spans.len(), 100);
            }
            let held = start.elapsed().as_micros();
            drop(log);
            println!(
                "op={op} held_us={held} reader_us={}",
                reader.join().unwrap()
            );
        });
    }
}
