//! A lost, outdated or unreadable snapshot is equivalent to an empty cache.
//! The only payloads here are fingerprints, lengths and index metadata.
use crate::{
    Volume,
    dedup::{Name, Part, Parts, Points, point_count, read_parts, write_parts},
    ensure, is_fresh, now,
    wire::number,
};
use bytes::Buf;
use std::{
    collections::{BTreeMap, BTreeSet},
    fs::{self, OpenOptions},
    io::{self, Read, Write},
    os::unix::fs::OpenOptionsExt,
    path::Path,
    sync::Mutex,
};

// One wire row, conversion into immutable parts, I/O and checksum.
pub const SNAPSHOT_WORK: usize = 4 << 20;
pub const LIMIT: usize = 128 << 20;
const MAGIC: &[u8] = b"NR1H";

type Key = (i64, Name);

// One age node per live key. Insertion order breaks ties between
// candidates with the same tenant and prefix checkpoint.
struct Entry {
    points: Points,
    parts: Parts,
    used: u64,
    order: u64,
    cost: usize,
}

pub struct Hints {
    pub volume: Volume,
    entries: BTreeMap<Key, Entry>,
    by_age: BTreeSet<(u64, u64, Key)>,
    prefixes: BTreeMap<(i64, u64, u64), Name>,
    next: u64,
    charged: usize,
    limit: usize,
}

impl Default for Hints {
    fn default() -> Self {
        Self::new(LIMIT)
    }
}

impl Hints {
    pub fn new(limit: usize) -> Self {
        Self {
            volume: [0; 16],
            entries: BTreeMap::new(),
            by_age: BTreeSet::new(),
            prefixes: BTreeMap::new(),
            next: 0,
            charged: 0,
            limit,
        }
    }

    pub fn usage(&self) -> (usize, usize, usize) {
        (self.charged, self.limit, self.entries.len())
    }
    pub fn resize(&mut self, limit: usize) {
        self.limit = limit;
        while self.charged > limit {
            let key = self.by_age.first().unwrap().2;
            self.remove(key);
        }
    }
    fn expire(&mut self, time: u64) {
        while let Some(&(used, _, key)) = self.by_age.first() {
            if is_fresh(used, time) {
                break;
            }
            self.remove(key);
        }
    }

    fn remove(&mut self, key: Key) {
        if let Some(entry) = self.entries.remove(&key) {
            self.charged -= entry.cost;
            self.by_age.remove(&(entry.used, entry.order, key));
            for &hash in entry.points.iter() {
                self.prefixes.remove(&(key.0, hash, entry.order));
            }
        }
    }

    /// Entries displaced by capacity only, excluding expiry and replacement.
    fn insert(&mut self, key: Key, points: Points, parts: Parts, time: u64) -> u64 {
        // Charge both trees, Arc headers and partially filled B-tree nodes.
        let cost = 512 + points.len() * 160 + parts.len() * size_of::<Part>();
        self.remove(key);
        self.expire(time);
        if cost > self.limit {
            return 0;
        }
        let mut evictions = 0;
        while self.charged + cost > self.limit {
            let &(_, _, oldest) = self.by_age.first().unwrap();
            self.remove(oldest);
            evictions += 1;
        }
        self.next += 1;
        let order = self.next;
        self.charged += cost;
        for &hash in points.iter() {
            self.prefixes.insert((key.0, hash, order), key.1);
        }
        self.by_age.insert((time, order, key));
        self.entries.insert(
            key,
            Entry {
                points,
                parts,
                used: time,
                order,
                cost,
            },
        );
        evictions
    }

    pub fn best(&mut self, tenant: i64, points: &[u64], time: u64) -> Option<(Name, Parts)> {
        self.expire(time);
        for &hash in points.iter().rev() {
            if let Some((_, &name)) = self
                .prefixes
                .range((tenant, hash, 0)..=(tenant, hash, u64::MAX))
                .next_back()
            {
                let key = (tenant, name);
                let entry = self.entries.get_mut(&key)?;
                if entry.used != time {
                    self.by_age.remove(&(entry.used, entry.order, key));
                    self.by_age.insert((time, entry.order, key));
                    entry.used = time;
                }
                return Some((name, entry.parts.clone()));
            }
        }
        None
    }

    #[cfg(test)]
    pub fn parts_mut(&mut self, tenant: i64, name: Name) -> &mut Parts {
        &mut self.entries.get_mut(&(tenant, name)).unwrap().parts
    }

    #[cfg(test)]
    pub fn is_empty(&self) -> bool {
        self.entries.is_empty()
    }

    pub fn bind(&mut self, volume: Volume) {
        if self.volume != volume {
            *self = Self {
                volume,
                ..Self::new(self.limit)
            };
        }
    }
    pub fn stored(
        &mut self,
        tenant: i64,
        name: Name,
        points: Points,
        parts: Parts,
        replaced: Option<Name>,
        clock: impl FnOnce() -> u64,
    ) -> u64 {
        if let Some(old) = replaced {
            self.remove((tenant, old));
        }
        if points.is_empty() {
            return 0;
        }
        self.insert((tenant, name), points, parts, clock())
    }

    #[cfg(test)]
    pub fn save(cache: &Mutex<Self>, path: &Path) -> io::Result<()> {
        Self::save_at(cache, path, now)
    }

    #[cfg(test)]
    fn save_at(cache: &Mutex<Self>, path: &Path, now: impl FnOnce() -> u64) -> io::Result<()> {
        Self::snapshot(
            cache,
            path,
            now,
            &crate::budget::Pool::default(),
            usize::MAX,
        )
    }

    pub fn snapshot(
        cache: &Mutex<Self>,
        path: &Path,
        now: impl FnOnce() -> u64,
        work: &crate::budget::Pool,
        limit: usize,
    ) -> io::Result<()> {
        // Hold the lock only to pin immutable metadata, never during I/O.
        let (volume, mut rows, _credit) = {
            let mut hints = cache.lock().unwrap();
            hints.expire(now());
            // Entries can be evicted during I/O. Their existing cache cost
            // bounds the pinned slices plus one row descriptor per entry.
            let credit = work
                .take(limit, hints.charged + SNAPSHOT_WORK)
                .map_err(|_| io::Error::other("hint snapshot budget exhausted"))?;
            let rows = hints
                .entries
                .iter()
                .map(|(&(tenant, name), e)| {
                    (
                        e.order,
                        e.used,
                        tenant,
                        name,
                        e.points.clone(),
                        e.parts.clone(),
                    )
                })
                .collect::<Vec<_>>();
            (hints.volume, rows, credit)
        };
        rows.sort_unstable_by_key(|row| row.0);
        let mut tmp = path.as_os_str().to_owned();
        tmp.push(format!(".{}.tmp", std::process::id()));
        let file = OpenOptions::new()
            .create(true)
            .write(true)
            .truncate(true)
            .mode(0o600)
            .open(&tmp)?;
        let mut writer = io::BufWriter::with_capacity(256 << 10, file);
        let mut checksum = blake3::Hasher::new();
        let mut buf = MAGIC.to_vec();
        buf.extend_from_slice(&volume);
        for (_, used, tenant, name, points, parts) in rows {
            buf.extend_from_slice(&used.to_le_bytes());
            buf.extend_from_slice(&tenant.to_le_bytes());
            buf.extend_from_slice(&name);
            buf.extend_from_slice(&(points.len() as u32).to_le_bytes());
            for p in points.iter() {
                buf.extend_from_slice(&p.to_le_bytes());
            }
            crate::wire::varint((parts.len() * 12) as u64, &mut buf);
            write_parts(&parts, &mut buf);
            checksum.update(&buf);
            writer.write_all(&buf)?;
            buf.clear();
        }
        checksum.update(&buf);
        writer.write_all(&buf)?;
        writer.write_all(checksum.finalize().as_bytes())?;
        writer.flush()?;
        fs::rename(tmp, path)
    }

    #[cfg(test)]
    pub fn load(path: &Path) -> io::Result<Self> {
        Self::read(path, LIMIT)
    }
    pub fn read(path: &Path, limit: usize) -> io::Result<Self> {
        Self::read_at(path, limit, now)
    }

    fn read_at(path: &Path, limit: usize, now: impl FnOnce() -> u64) -> io::Result<Self> {
        // Read only one row ahead. The table remains private until the
        // digest over these exact bytes succeeds, including on short reads.
        let file = fs::File::open(path)?;
        let size = file.metadata()?.len();
        ensure(
            (52..=limit as u64).contains(&size),
            "invalid hint snapshot size",
        )?;
        let mut input = io::BufReader::with_capacity(64 << 10, file);
        let mut data = input.by_ref().take(size - 32);
        let mut checksum = blake3::Hasher::new();
        let mut head = [0; 20];
        data.read_exact(&mut head)?;
        checksum.update(&head);
        ensure(head.starts_with(MAGIC), "invalid hint snapshot magic")?;
        let mut hints = Self::new(limit);
        hints.volume.copy_from_slice(&head[4..]);
        let time = now();
        let mut buf = Vec::new();
        while data.limit() != 0 {
            let mut fields = [0; 52];
            data.read_exact(&mut fields)?;
            checksum.update(&fields);
            let mut row = &fields[..];
            let used = row.get_u64_le();
            let tenant = row.get_i64_le();
            let mut name = [0; 32];
            row.copy_to_slice(&mut name);
            let count = row.get_u32_le() as usize;
            ensure(
                count > 0 && count <= point_count(crate::dedup::MAX_BODY),
                "invalid hint checkpoint count",
            )?;
            buf.resize(count * 8, 0);
            data.read_exact(&mut buf)?;
            checksum.update(&buf);
            let mut points = &buf[..];
            let points: Points = (0..count).map(|_| points.get_u64_le()).collect();
            let mut length = [0; 10];
            for byte in &mut length {
                data.read_exact(std::slice::from_mut(byte))?;
                checksum.update(std::slice::from_ref(byte));
                if *byte < 128 {
                    break;
                }
            }
            let n = number(&mut &length[..], "invalid hint parts length")? as usize;
            ensure(
                n <= 12 * crate::dedup::MAX_PARTS && n as u64 <= data.limit(),
                "invalid hint parts length",
            )?;
            buf.resize(n, 0);
            data.read_exact(&mut buf)?;
            checksum.update(&buf);
            let parts = read_parts(&buf)?;
            let size = parts.iter().map(|part| part.len as usize).sum();
            ensure(
                count == point_count(size),
                "hint checkpoints disagree with parts",
            )?;
            // Unlike a live entry, a snapshot from the future is untrusted.
            if used <= time && is_fresh(used, time) {
                hints.insert((tenant, name), points, parts, used);
            }
        }
        let mut digest = [0; 32];
        input.read_exact(&mut digest)?;
        ensure(
            checksum.finalize().as_bytes() == &digest && input.read(&mut [0])? == 0,
            "invalid hint snapshot checksum or size",
        )?;
        Ok(hints)
    }
}

#[cfg(test)]
mod tests;
