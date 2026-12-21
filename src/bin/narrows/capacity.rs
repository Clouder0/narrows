//! Size each role from the limits of the unit it runs in (T-480). The one
//! input is the process's cgroup v2 memory limit: the lowest `memory.high`
//! or `memory.max` of its group and every group above it (systemd's
//! MemoryHigh and MemoryMax on the unit or an enclosing slice). A role's
//! `memory_bytes` is that limit less [`OVERHEAD`]; the library splits it
//! into pools and sizes the outer's handshake pool from it and the open
//! file limit. A top-level `memory_bytes` in the TOML overrides the limit
//! (tests, unusual hosts). With neither, the role refuses to start and
//! names both. As in badjack's gateway, the host's memory (/proc/meminfo)
//! bounds a cgroup limit wider than the machine; unlike there, it is not a
//! limit on its own: the roles share hosts, and each would take all of it.
use std::{fmt, path::Path};

const MIB: usize = 1 << 20;
/// What a role holds outside its pools, charged to the same cgroup: the
/// process and runtime (about 20 MiB RSS idle), allocator retained memory,
/// thread stacks, TLS state of authenticated connections, the kernel's
/// socket memory and, on the inner, the store index and page cache.
pub const OVERHEAD: usize = 128 * MIB;

/// A role's `memory_bytes` and where it came from.
#[derive(Clone, Copy, Debug, Default, PartialEq)]
pub struct Memory {
    pub bytes: usize,
    /// The cgroup limit it was derived from; None when the TOML set it.
    pub limit: Option<usize>,
    /// Generations that can hold their budget at once: 2 on the inner,
    /// whose old worker drains beside the new one after a reload.
    pub generations: usize,
}

impl fmt::Display for Memory {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self.limit {
            Some(limit) => write!(
                f,
                "memory_bytes={} from=cgroup limit_bytes={limit} overhead_bytes={OVERHEAD} \
                 generations={}",
                self.bytes, self.generations
            ),
            None => write!(
                f,
                "memory_bytes={} from=toml generations={}",
                self.bytes, self.generations
            ),
        }
    }
}

impl Memory {
    /// The TOML's value, else the limit less [`OVERHEAD`], shared by
    /// `generations` that can coexist, so all of them fit the limit.
    pub fn new(
        configured: Option<usize>,
        limit: Option<usize>,
        generations: usize,
    ) -> Result<Self, String> {
        match (configured, limit) {
            (Some(bytes), _) => Ok(Self {
                bytes,
                limit: None,
                generations,
            }),
            (None, Some(limit)) => Ok(Self {
                bytes: limit.saturating_sub(OVERHEAD) / generations,
                limit: Some(limit),
                generations,
            }),
            (None, None) => Err("no memory limit is readable: set MemoryHigh on the \
                                 unit (cgroup v2), or memory_bytes in the TOML"
                .into()),
        }
    }

    /// What every coexisting generation may hold together.
    pub fn total(&self) -> usize {
        self.bytes * self.generations
    }

    /// Explain a refusal of this budget: when derived, the limit the
    /// unit needs follows from the role's minimum plus [`OVERHEAD`].
    pub fn refused(&self, error: impl fmt::Display) -> String {
        match (self.limit, self.generations) {
            (Some(limit), 1) => format!(
                "{error}; memory_bytes {} is the unit's memory limit {} MiB less \
                 {} MiB: raise the limit by the difference",
                self.bytes,
                limit / MIB,
                OVERHEAD / MIB
            ),
            (Some(limit), n) => format!(
                "{error}; memory_bytes {} is the unit's memory limit {} MiB less \
                 {} MiB, shared by {n} worker generations during a handover: raise \
                 the limit by {n} times the difference",
                self.bytes,
                limit / MIB,
                OVERHEAD / MIB
            ),
            (None, _) => error.to_string(),
        }
    }
}

/// This process's cgroup memory limit, if any group up to the root sets one.
pub fn limit() -> Option<usize> {
    // Fuzzed configurations parse the same on every host.
    #[cfg(fuzzing)]
    return Some(1 << 30);
    #[cfg_attr(fuzzing, allow(unreachable_code))]
    {
        let groups = std::fs::read_to_string("/proc/self/cgroup").ok()?;
        let host = std::fs::read_to_string("/proc/meminfo").ok();
        bounded(
            limit_in(Path::new("/sys/fs/cgroup"), &groups),
            host.as_deref().and_then(mem_total),
        )
    }
}

// A cgroup limit, at most the host's memory. ProcSubset=pid can hide
// /proc/meminfo; the cgroup limit then stands alone.
fn bounded(cgroup: Option<usize>, host: Option<usize>) -> Option<usize> {
    Some(cgroup?.min(host.unwrap_or(usize::MAX)))
}

fn mem_total(meminfo: &str) -> Option<usize> {
    let kib = meminfo.lines().find_map(|l| l.strip_prefix("MemTotal:"))?;
    kib.trim()
        .strip_suffix("kB")?
        .trim()
        .parse::<usize>()
        .ok()?
        .checked_mul(1024)
}

// cgroup v2 only: its line is "0::<path>". "max" and unreadable files set
// no limit; a group without a limit does not lift its parent's.
fn limit_in(root: &Path, groups: &str) -> Option<usize> {
    let path = groups.lines().find_map(|l| l.strip_prefix("0::"))?;
    let leaf = root.join(path.trim().trim_start_matches('/'));
    leaf.ancestors()
        .take_while(|dir| dir.starts_with(root))
        .flat_map(|dir| ["memory.high", "memory.max"].map(|file| dir.join(file)))
        .filter_map(|file| std::fs::read_to_string(file).ok()?.trim().parse().ok())
        .min()
}

/// The soft open file limit and the cores the process may use, for the
/// capacity report.
pub fn files_and_cores() -> (Option<u64>, usize) {
    let files = rustix::process::getrlimit(rustix::process::Resource::Nofile).current;
    let cores = std::thread::available_parallelism().map_or(1, |n| n.get());
    (files, cores)
}

/// `narrows <role> capacity FILE`: what this unit's limits give the role,
/// as JSON, without binding a socket, dialing or opening the store.
pub fn print(role: &str, path: &str) -> Result<(), crate::Error> {
    let text = std::fs::read_to_string(path).map_err(|e| format!("read config: {}", e.kind()))?;
    let runtime = tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .build()?;
    // Spawned tasks never run: nothing here awaits.
    let (memory, report) = runtime.block_on(async {
        Ok::<_, crate::Error>(match role {
            "outer" => {
                let loaded = crate::config::outer::parse(&text)?;
                let service = narrows::OuterService::new(loaded.value.service);
                (loaded.memory, service.report())
            }
            "inner" => {
                let loaded = crate::config::inner::parse(&text)?;
                (
                    loaded.memory,
                    narrows::InnerService::new(loaded.value).report(),
                )
            }
            _ => crate::relay::capacity(&text)?,
        })
    })?;
    let (files, cores) = files_and_cores();
    let budgets = report.status["budgets"]
        .as_object()
        .into_iter()
        .flatten()
        .map(|(name, pool)| (name.clone(), pool["limit_bytes"].clone()))
        .collect::<serde_json::Map<_, _>>();
    let mut out = serde_json::json!({
        "role": role,
        "memory_bytes": memory.bytes,
        "from": if memory.limit.is_some() { "cgroup" } else { "toml" },
        "limit_bytes": memory.limit,
        "overhead_bytes": memory.limit.map(|_| OVERHEAD),
        "generations": memory.generations,
        "handover_total_bytes": memory.total(),
        "open_files": files,
        "cores": cores,
        "budgets": budgets,
    });
    if let Some(places) = report.status.get("handshakes") {
        out["handshake_places"] = places["limit"].clone();
    }
    println!("{}", serde_json::to_string_pretty(&out)?);
    Ok(())
}

#[cfg(test)]
mod tests;
