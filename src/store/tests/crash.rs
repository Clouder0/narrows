//! Kill the store with SIGKILL inside a chosen step, deterministically: a
//! child process counts the calls of one step and dies in the N-th, after
//! leaving the bytes a kill at that instant can leave: none, half or all but
//! the last. A kill only leaves prefixes, which record decoding rejects on
//! its own, so appends also get a lost sector inside the record, as a power
//! cut can leave; only the CRC catches that. Unlike power.rs the page cache
//! survives, so every returned commit must read back.
use super::*;
use crate::test_support::Lines;
use std::{
    io::Write as _,
    path::PathBuf,
    process::{Command, Stdio},
    sync::atomic::{AtomicU64, Ordering::Relaxed},
};

const AT: &str = "NARROWS_CRASH_AT";
const DIR: &str = "NARROWS_CRASH_DIR";
const RESTORE: &str = "NARROWS_CRASH_RESTORE";
const NAME: &str = "store::tests::crash::kill_inside_every_write_and_restore_step";

/// What a step leaves of the `len` bytes it would write.
pub(in crate::store) enum Tear {
    Prefix(u64),
    // Eight zero bytes inside the payload, past a record header.
    Hole(std::ops::Range<usize>),
}

/// In a crash child, die inside the N-th call of `step` after `torn`
/// leaves the bytes of the configured tear.
pub(in crate::store) fn at(step: &str, len: u64, torn: impl FnOnce(Tear) -> io::Result<()>) {
    let Ok(spec) = std::env::var(AT) else { return };
    if spec == "count" {
        println!("step={step}");
        return;
    }
    let [name, n, keep]: [&str; 3] = spec.split(':').collect::<Vec<_>>().try_into().unwrap();
    static CALLS: AtomicU64 = AtomicU64::new(0);
    if name != step || CALLS.fetch_add(1, Relaxed) + 1 != n.parse::<u64>().unwrap() {
        return;
    }
    torn(match keep {
        "none" => Tear::Prefix(0),
        "half" => Tear::Prefix(len / 2),
        "tail" => Tear::Prefix(len.saturating_sub(1)),
        "hole" if len >= 40 => Tear::Hole(32..40),
        "hole" => Tear::Prefix(len / 2),
        _ => panic!("unknown keep {keep}"),
    })
    .unwrap();
    println!("crash={spec}");
    io::stdout().flush().unwrap();
    use rustix::process::{Signal, getpid, kill_process};
    kill_process(getpid(), Signal::KILL).unwrap();
    unreachable!("SIGKILL returned")
}

struct Body {
    name: &'static str,
    tenant: i64,
    bytes: Vec<u8>,
}

fn bodies() -> Vec<Body> {
    let common = vec![42; 8192];
    let with = |suffix: &[u8]| [common.as_slice(), suffix].concat();
    let body = |name, tenant, bytes| Body {
        name,
        tenant,
        bytes,
    };
    vec![
        body("old", 1, common.clone()),
        body("peer", 2, common.clone()),
        body("a", 1, with(b"a")),
        body("b", 1, with(b"b")),
        body("c", 2, with(&[7; 70000])),
    ]
}

// The workload of power.rs plus a large literal after the last checkpoint:
// two heads, a replacing and a branching child, three checkpoints that
// relocate and unlink. The log names every commit and clock step.
fn workload(root: &Path) {
    println!("time=0");
    let store = simulated(root, 0);
    let all = bodies();
    let clock = |second| {
        super::at(&store, second);
        println!("time={second}");
    };
    let commit = |body: &Body, o: Open| {
        assert_eq!(o.hash, *blake3::hash(&body.bytes).as_bytes());
        println!("committed={}", body.name);
    };
    let old = save(&store, 1, &all[0].bytes);
    commit(&all[0], old.clone());
    commit(&all[1], save(&store, 2, &all[1].bytes));
    clock(3000);
    commit(&all[2], child(&store, &old, b"a", true));
    commit(&all[3], child(&store, &old, b"b", false));
    for second in [3350, 3350, 3900] {
        clock(second);
        // Reading peer keeps it fresh at 3900, as in power.rs.
        expect(&store, &open(2, &all[1].bytes), &all[1].bytes);
        store.checkpoint().unwrap();

        println!("checkpointed");
    }
    commit(&all[4], save(&store, 2, &all[4].bytes));
    println!("finished");
}

enum Run {
    Crashed(Vec<String>),
    Finished(Vec<String>),
}

// Run the workload, or with `restore` only the recovery at that second.
fn run(root: &Path, spec: &str, restore: Option<u64>) -> Run {
    let mut command = Command::new(std::env::current_exe().unwrap());
    command
        .args(["--exact", NAME, "--nocapture"])
        .env(DIR, root)
        .env(AT, spec)
        .stdout(Stdio::piped());
    if let Some(second) = restore {
        command.env(RESTORE, second.to_string());
    }
    let mut child = command.spawn().unwrap();
    let lines = Lines::new(child.stdout.take().unwrap(), |_| {});
    let mut log = vec![];
    loop {
        let line = lines.next(&format!("{spec} to crash or finish"));
        let done = line == "finished" || line.starts_with("crash=");
        log.push(line);
        if done {
            break;
        }
    }
    use std::os::unix::process::ExitStatusExt;
    let status = child.wait().unwrap();
    if log.last().unwrap() == "finished" {
        assert!(status.success(), "{spec}: {status}");
        Run::Finished(log)
    } else {
        assert_eq!(status.signal(), Some(9), "{spec}");
        Run::Crashed(log)
    }
}

// Every step call of one run, numbered per step, with each keep it allows.
fn specs(root: &Path, restore: Option<u64>) -> Vec<String> {
    let Run::Finished(log) = run(root, "count", restore) else {
        panic!("counting run crashed")
    };
    let mut calls = std::collections::HashMap::<&str, u64>::new();
    let mut specs = vec![];
    for step in log.iter().filter_map(|l| l.strip_prefix("step=")) {
        let n = calls.entry(step).or_default();
        *n += 1;
        let keeps: &[&str] = match step {
            "append" => &["half", "tail", "hole"],
            "volume" | "index" => &["half"],
            _ => &["none"],
        };
        specs.extend(keeps.iter().map(|keep| format!("{step}:{n}:{keep}")));
    }
    specs
}

// Run children 16 at a time in parallel, then check each batch with no
// fork in flight: a forked child holds copies of the parent's descriptors
// until exec, including a store's directory lock.
fn batches(
    jobs: Vec<String>,
    run: impl Fn(&str) -> (Temp, Vec<String>) + Sync,
    verify: impl Fn(&str, &Path, &[String]) + Sync,
) {
    for batch in jobs.chunks(16) {
        let done = parallel(batch, |spec| (spec.clone(), run(spec)));
        parallel(&done, |(spec, (dir, log))| verify(spec, &dir.0, log));
    }
}

fn parallel<T: Sync, U: Send>(items: &[T], job: impl Fn(&T) -> U + Sync) -> Vec<U> {
    let next = AtomicU64::new(0);
    std::thread::scope(|scope| {
        let workers: Vec<_> = (0..8)
            .map(|_| {
                scope.spawn(|| {
                    let mut out = vec![];
                    while let Some(item) = items.get(next.fetch_add(1, Relaxed) as usize) {
                        out.push(job(item));
                    }
                    out
                })
            })
            .collect();
        workers
            .into_iter()
            .flat_map(|w| w.join().unwrap())
            .collect()
    })
}

fn copy(from: &Path, to: &Path) {
    for file in fs::read_dir(from).unwrap() {
        let file = file.unwrap();
        fs::copy(file.path(), to.join(file.file_name())).unwrap();
    }
}

fn crash_time(log: &[String]) -> u64 {
    let mut times = log.iter().filter_map(|l| l.strip_prefix("time="));
    times.next_back().unwrap().parse().unwrap()
}

// Restart at the second of the crash, twice: the newest complete
// checkpoint, every returned commit, no torn body served, a catalog whose
// every entry reads back to its own hash, and a store that checkpoints.
fn verify(
    root: &Path,
    spec: &str,
    log: &[String],
    checkpoints: std::ops::RangeFrom<u64>,
    exact: bool,
) {
    let committed: Vec<_> = log
        .iter()
        .filter_map(|l| l.strip_prefix("committed="))
        .collect();
    let second = crash_time(log);
    for round in 0..2 {
        // Store::recover, observing the restored sequence in between.
        let (volume, mut log) = Log::discover_at(root, Some(EPOCH + second))
            .unwrap_or_else(|e| panic!("{spec}: reopen: {e}"));
        log.file_bytes = 2 << 20;
        let store = Store::from_log(volume, log, InnerMemory::default());
        let found = store.log.lock().unwrap().recover(store.volume).unwrap();
        if round == 0 {
            assert!(checkpoints.contains(&found), "{spec}: restored {found}");
            assert!(
                !exact || found == checkpoints.start,
                "{spec}: restored {found}"
            );
        }
        *store.sequence.lock().unwrap() = found;
        while store.needs_cleanup().unwrap() {
            store.checkpoint_startup().unwrap();
        }
        for body in bodies() {
            let read = store.read(body.tenant, *blake3::hash(&body.bytes).as_bytes());
            if committed.contains(&body.name) {
                assert!(read == Some(body.bytes), "{spec}: lost {}", body.name);
            } else if let Some(read) = read {
                assert!(read == body.bytes, "{spec}: torn {} served", body.name);
            }
        }
        let keys: Vec<_> = store
            .log
            .lock()
            .unwrap()
            .index
            .entries
            .keys()
            .copied()
            .collect();
        for (tenant, hash) in keys {
            let bytes = store.read(tenant, hash).unwrap();
            assert!(
                *blake3::hash(&bytes).as_bytes() == hash,
                "{spec}: corrupt entry"
            );
        }
        store.checkpoint().unwrap();
    }
}

#[test]
fn kill_inside_every_write_and_restore_step() {
    if let Some(root) = std::env::var_os(DIR).map(PathBuf::from) {
        if let Ok(second) = std::env::var(RESTORE) {
            simulated(&root, second.parse().unwrap()).recover().unwrap();
            println!("finished");
        } else {
            workload(&root);
        }
        return;
    }
    let counting = Temp::create();
    let writes = specs(&counting.0, None);
    assert!(writes.len() > 40, "{writes:?}");
    for step in ["created", "unlink", "volume-renamed", "index-renamed"] {
        assert!(
            writes.iter().any(|w| w.starts_with(step)),
            "{step} not reached: {writes:?}"
        );
    }
    let crash = |spec: &str| {
        let scratch = Temp::create();
        let Run::Crashed(log) = run(&scratch.0, spec, None) else {
            panic!("{spec}: counted step not reached")
        };
        (scratch, log)
    };
    batches(writes, crash, |spec, dir, log| {
        // A rename or an unlink follows the checkpoint's commit point.
        let done = log.iter().filter(|l| *l == "checkpointed").count() as u64;
        let late = spec.starts_with("index-renamed") || spec.starts_with("unlink");
        verify(dir, spec, log, done + late as u64.., true);
    });
    // Kill recovery itself, from an image whose third checkpoint was torn
    // after its data files were synced, and restart once more.
    let image = Temp::create();
    let Run::Crashed(log) = run(&image.0, "index:3:half", None) else {
        panic!("the third checkpoint was not reached")
    };
    let second = crash_time(&log);
    let counting = Temp::create();
    copy(&image.0, &counting.0);
    let restores = specs(&counting.0, Some(second));
    assert!(restores.len() > 5, "{restores:?}");
    let crash = |spec: &str| {
        let scratch = Temp::create();
        copy(&image.0, &scratch.0);
        let Run::Crashed(_) = run(&scratch.0, spec, Some(second)) else {
            panic!("{spec}: counted step not reached")
        };
        (scratch, vec![])
    };
    // Recovery may complete further checkpoints before the kill.
    batches(restores, crash, |spec, dir, _| {
        verify(dir, spec, &log, 2.., false)
    });
}
