//! Read the cgroup limit from a synthetic hierarchy, and derive or refuse.
use super::*;
use crate::config::tests::temp;
use std::fs;

const GROUP: &str = "0::/user.slice/narrows.service\n";

fn hierarchy(files: &[(&str, &str)]) -> temp::Temp {
    let dir = temp::Temp::create();
    fs::create_dir_all(dir.0.join("user.slice/narrows.service")).unwrap();
    for (path, value) in files {
        fs::write(dir.0.join(path), value).unwrap();
    }
    dir
}

#[test]
fn the_limit_is_the_lowest_high_or_max_up_to_the_root() {
    for (files, limit) in [
        // MemoryHigh below MemoryMax on the unit.
        (
            &[
                ("user.slice/narrows.service/memory.high", "402653184\n"),
                ("user.slice/narrows.service/memory.max", "536870912\n"),
            ][..],
            Some(402653184),
        ),
        // An enclosing slice's limit holds when the unit sets none.
        (
            &[
                ("user.slice/narrows.service/memory.high", "max\n"),
                ("user.slice/narrows.service/memory.max", "max\n"),
                ("user.slice/memory.max", "1073741824\n"),
            ][..],
            Some(1073741824),
        ),
        // "max" everywhere, or no files: no limit, never a huge one.
        (
            &[
                ("user.slice/narrows.service/memory.high", "max\n"),
                ("user.slice/narrows.service/memory.max", "max\n"),
                ("user.slice/memory.max", "max\n"),
            ][..],
            None,
        ),
        (&[][..], None),
    ] {
        let dir = hierarchy(files);
        assert_eq!(limit_in(&dir.0, GROUP), limit, "{files:?}");
    }
    // cgroup v1 only: no "0::" line.
    let dir = hierarchy(&[("user.slice/narrows.service/memory.max", "1")]);
    assert_eq!(limit_in(&dir.0, "1:memory:/user.slice\n"), None);
}

#[test]
fn memory_bytes_is_the_override_else_the_limit_less_the_overhead() {
    let derived = Memory::new(None, Some(384 * MIB), 1).unwrap();
    assert_eq!(derived.bytes, 256 * MIB);
    assert_eq!(
        derived.to_string(),
        "memory_bytes=268435456 from=cgroup limit_bytes=402653184 overhead_bytes=134217728 \
         generations=1"
    );
    assert!(
        derived
            .refused("too small")
            .contains("limit 384 MiB less 128 MiB")
    );
    let set = Memory::new(Some(MIB), Some(384 * MIB), 1).unwrap();
    assert_eq!((set.bytes, set.limit), (MIB, None));
    assert_eq!(set.refused("too small"), "too small");
    assert_eq!(Memory::new(None, Some(MIB), 1).unwrap().bytes, 0);
    let none = Memory::new(None, None, 1).unwrap_err();
    assert!(
        none.contains("MemoryHigh") && none.contains("memory_bytes"),
        "{none}"
    );
}

// The coordinator's T-480 ruling: everything that can coexist fits the
// limit. The inner's draining worker keeps its budget beside the new
// one's, so each generation gets half of what the overhead leaves.
#[test]
fn generations_that_coexist_share_the_limit() {
    for limit in [202 * MIB, 480 * MIB, 2048 * MIB, 8192 * MIB] {
        let inner = Memory::new(None, Some(limit), 2).unwrap();
        assert!(inner.total() + OVERHEAD <= limit, "{limit}");
        assert!(2 * Memory::new(None, Some(limit), 1).unwrap().bytes + OVERHEAD > limit);
    }
    let beijing = Memory::new(None, Some(1638 * MIB), 2).unwrap();
    assert_eq!(beijing.bytes, 755 * MIB);
    assert!(beijing.refused("x").contains("2 times the difference"));
}

// T-480 review N1, as the gateway's total_memory: a MemoryHigh or slice
// limit wider than the machine yields the machine; no cgroup limit is
// still no limit.
#[test]
fn the_host_bounds_a_wider_cgroup_limit() {
    let host = mem_total("MemTotal:        2097152 kB\nMemFree: 1 kB\n");
    assert_eq!(host, Some(2048 * MIB));
    assert_eq!(bounded(Some(8192 * MIB), host), Some(2048 * MIB));
    assert_eq!(bounded(Some(384 * MIB), host), Some(384 * MIB));
    assert_eq!(bounded(Some(384 * MIB), None), Some(384 * MIB));
    assert_eq!(bounded(None, host), None);
    assert_eq!(mem_total("MemFree: 1 kB\n"), None);
}
