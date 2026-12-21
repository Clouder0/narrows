//! Only heads contain journal records. Group files are DATA only. Validate
//! their tails first, then replay heads in (immutable id, offset) order.
use super::*;
use bytes::{Buf, BufMut};
use rustix::fs::{FallocateFlags, fallocate};
use std::{
    collections::{BTreeMap, BTreeSet},
    fs::{self, OpenOptions},
    io::{BufReader, Read, Seek, SeekFrom, Write},
    os::unix::fs::{FileExt, MetadataExt, OpenOptionsExt},
    path::{Path, PathBuf},
};

mod recovery;
const FILE_BYTES: u64 = 256 << 20;
const MAX_CHECKPOINT: u64 = 104 << 20;
const CLOCK_TOLERANCE: u64 = 5;
const VOLUME_MAGIC: &[u8; 4] = b"NR2U";
const MAGIC: &[u8] = b"NR2I";
pub(super) type Ends = BTreeMap<u32, u32>;

pub(super) struct Segment {
    path: PathBuf,
    pub expires: u64,
    group: bool,
    sealed: bool,
    file: Arc<File>,
}

pub(super) struct Log {
    root: PathBuf,
    dir: File,
    volume: Volume,
    next: u32,
    last: u64,
    pub backwards: bool,
    pub invalidated: bool,
    pub segments: BTreeMap<u32, Segment>,
    pub ends: Ends,
    pub index: Catalog,
    pub windows: reader::Windows,
    pub retiring: BTreeSet<u32>,
    head: Option<u32>,
    groups: BTreeMap<u64, u32>,
    pub capacity: usize,
    pub file_bytes: u64,
    read_only: bool,
    // Tests and fuzzing run on a set clock.
    #[cfg(any(test, fuzzing))]
    pub time: Option<u64>,
}

// Checkpoints restored so far, for the store fuzz target's report.
#[cfg(fuzzing)]
pub(super) static RESTORED: std::sync::atomic::AtomicU64 = std::sync::atomic::AtomicU64::new(0);

// One process per store: a second open fails at once.
#[cfg(not(test))]
fn lock(dir: &File) -> io::Result<()> {
    Ok(dir.try_lock()?)
}

// The test process also spawns children (crash and power tests) while other
// tests reopen their stores. Between fork and exec a child holds a copy of
// every descriptor, a store's directory lock included: wait that out.
#[cfg(test)]
fn lock(dir: &File) -> io::Result<()> {
    let deadline = std::time::Instant::now() + std::time::Duration::from_secs(5);
    loop {
        match dir.try_lock() {
            Err(std::fs::TryLockError::WouldBlock) if std::time::Instant::now() < deadline => {
                std::thread::sleep(std::time::Duration::from_millis(1))
            }
            result => return Ok(result?),
        }
    }
}

pub(super) fn capacity(bytes: u64, file_bytes: u64) -> usize {
    ((bytes / 10 * 7).saturating_sub(3 * MAX_CHECKPOINT + (1 << 20)) / file_bytes) as usize
}

fn create(path: &Path) -> io::Result<File> {
    OpenOptions::new()
        .create_new(true)
        .mode(0o600)
        .read(true)
        .write(true)
        .open(path)
}

fn replace(root: &Path, dir: &File, name: &str, buf: &[u8]) -> io::Result<()> {
    replace_with(root, dir, name, |file| file.write_all(buf))
}

fn replace_with(
    root: &Path,
    dir: &File,
    name: &str,
    write: impl FnOnce(&mut File) -> io::Result<()>,
) -> io::Result<()> {
    let temp = root.join(if name == "volume" {
        "volume.tmp"
    } else {
        "pending"
    });
    let mut file = OpenOptions::new()
        .mode(0o600)
        .create(true)
        .truncate(true)
        .write(true)
        .open(&temp)?;
    write(&mut file)?;
    #[cfg(test)]
    super::tests::crash::at(
        if name == "volume" { "volume" } else { "index" },
        file.metadata()?.len(),
        |tear| match tear {
            super::tests::crash::Tear::Prefix(keep) => file.set_len(keep),
            super::tests::crash::Tear::Hole(_) => unreachable!("files tear as prefixes"),
        },
    );
    file.sync_all()?;
    fs::rename(temp, root.join(name))?;
    #[cfg(test)]
    super::tests::crash::at(
        if name == "volume" {
            "volume-renamed"
        } else {
            "index-renamed"
        },
        0,
        |_| Ok(()),
    );
    dir.sync_all()?;
    #[cfg(test)]
    super::tests::power::durable(&root.join(name));
    Ok(())
}

fn checkpoint_name(seq: u64) -> &'static str {
    if seq.is_multiple_of(2) {
        "index.0"
    } else {
        "index.1"
    }
}

fn uuid(v: &Volume) -> String {
    let hex: String = v.iter().map(|b| format!("{b:02x}")).collect();
    format!(
        "{}-{}-{}-{}-{}",
        &hex[..8],
        &hex[8..12],
        &hex[12..16],
        &hex[16..20],
        &hex[20..]
    )
}

// The marker survives an interrupted purge. Never admit a new writer with
// the previous UUID, including if the wall clock has caught up meanwhile.
fn invalidate(root: &Path, dir: &File) -> io::Result<()> {
    let marker = root.join("invalid");
    if !marker.try_exists()? {
        create(&marker)?.sync_all()?;
        dir.sync_all()?;
    }
    #[cfg(test)]
    super::tests::crash::at("invalid-marked", 0, |_| Ok(()));
    for item in fs::read_dir(root)? {
        let item = item?;
        if item.file_name().to_str().is_some_and(|name| {
            name.ends_with(".log")
                || matches!(
                    name,
                    "volume" | "volume.tmp" | "index.0" | "index.1" | "pending"
                )
        }) {
            fs::remove_file(item.path())?;
            #[cfg(test)]
            super::tests::crash::at("invalid-unlink", 0, |_| Ok(()));
        }
    }
    dir.sync_all()?;
    #[cfg(test)]
    super::tests::crash::at("invalid-purged", 0, |_| Ok(()));
    fs::remove_file(marker)?;
    dir.sync_all()
}

fn legacy(tag: &[u8]) -> bool {
    matches!(tag, b"NR1D" | b"NR1V" | b"NR1T")
}

impl Log {
    pub fn discover(root: &Path) -> io::Result<(Volume, Self)> {
        Self::discover_at(root, None)
    }

    pub fn discover_at(root: &Path, time: Option<u64>) -> io::Result<(Volume, Self)> {
        let dir = File::open(root)?;
        lock(&dir)?;
        if root.join("invalid").try_exists()? {
            invalidate(root, &dir)?;
        }
        let record = fs::read(root.join("volume"));
        let mut upgrade =
            matches!(&record, Ok(bytes) if bytes.len() == 32 && bytes.starts_with(b"NR1U"));
        let mut segments = BTreeMap::new();
        let mut next = 0;
        let mut last = 0;
        for item in fs::read_dir(root)? {
            let item = item?;
            let name = item.file_name();
            let Some(stem) = name.to_str().and_then(|s| s.strip_suffix(".log")) else {
                continue;
            };
            let (number, stamp) = stem
                .split_once('-')
                .ok_or_else(|| invalid("missing log filename separator"))?;
            let id = number
                .parse::<u32>()
                .map_err(|_| invalid("invalid log file id"))?;
            let (group, expiry) = match stamp.as_bytes().first() {
                Some(b'g' | b's') => (true, &stamp[1..]),
                Some(b'h') => (false, &stamp[1..]),
                _ => return Err(invalid("invalid log segment kind")),
            };
            let expires = expiry
                .parse::<u64>()
                .map_err(|_| invalid("invalid log expiry"))?;
            let path = item.path();
            let file = OpenOptions::new().read(true).write(true).open(&path)?;
            // A whole old segment must not hide below a checkpoint.
            let mut tag = [0; 4];
            match file.read_exact_at(&mut tag, 4) {
                Ok(()) => upgrade |= legacy(&tag),
                Err(e) if e.kind() == io::ErrorKind::UnexpectedEof => {}
                Err(e) => return Err(e),
            }
            if time.is_none() {
                last = last.max(file.metadata()?.mtime().max(0) as u64);
            }
            next = next.max(
                id.checked_add(1)
                    .ok_or_else(|| invalid("log file id overflow"))?,
            );
            ensure(
                segments
                    .insert(
                        id,
                        Segment {
                            path,
                            expires,
                            group,
                            sealed: stamp.starts_with('s'),
                            file: Arc::new(file),
                        },
                    )
                    .is_none(),
                "duplicate log file id",
            )?;
        }
        let mut volume: Volume = if upgrade {
            segments.clear();
            invalidate(root, &dir)?;
            next = 0;
            last = 0;
            let volume = rand::random();
            // An expected step on upgrade: the store refills from new uploads.
            narrows_log!(
                Event,
                "store format NR1 replaced by NR2, volume invalidated new_volume={}",
                uuid(&volume)
            );
            volume
        } else {
            match record {
                Ok(bytes) => {
                    ensure(
                        bytes.len() == 32 && bytes.starts_with(VOLUME_MAGIC),
                        "invalid volume record",
                    )?;
                    let mut fields = &bytes[20..];
                    last = last.max(fields.get_u64_le());
                    next = next.max(fields.get_u32_le());
                    bytes[4..20].try_into().unwrap()
                }
                Err(e) if e.kind() == io::ErrorKind::NotFound && segments.is_empty() => {
                    rand::random()
                }
                Err(e) => return Err(e),
            }
        };
        let current = time.unwrap_or_else(now);
        if last.saturating_sub(current) > CLOCK_TOLERANCE {
            let old = volume;
            segments.clear();
            invalidate(root, &dir)?;
            volume = rand::random();
            // The only trace of a step back while stopped.
            narrows_log!(
                Event,
                "error: clock went back while stopped, volume invalidated \
                 last_seen={last} now={current} old_volume={} new_volume={}",
                uuid(&old),
                uuid(&volume)
            );
            last = current;
            next = 0;
        }
        let stat = rustix::fs::fstatvfs(&dir)?;
        let bytes = stat.f_blocks.saturating_mul(stat.f_frsize);
        // Include both snapshots, the pending replacement and metadata.
        let capacity = capacity(bytes, FILE_BYTES);
        ensure(capacity >= 2, "insufficient log capacity")?;
        let log = Self {
            dir,
            root: root.into(),
            volume,
            next,
            last: last.max(current),
            backwards: false,
            invalidated: false,
            ends: segments.keys().map(|&i| (i, 0)).collect(),
            segments,
            index: Catalog::default(),
            windows: Default::default(),
            retiring: BTreeSet::new(),
            head: None,
            groups: BTreeMap::new(),
            capacity,
            file_bytes: FILE_BYTES,
            read_only: false,
            #[cfg(any(test, fuzzing))]
            time,
        };
        log.persist()?;
        Ok((volume, log))
    }

    // Reserve an id durably before using it. Even a deleted highest-numbered
    // group may still be mentioned by a stale record during a full scan.
    fn persist(&self) -> io::Result<()> {
        let mut bytes = VOLUME_MAGIC.to_vec();
        bytes.extend_from_slice(&self.volume);
        bytes.put_u64_le(self.last);
        bytes.put_u32_le(self.next);
        replace(&self.root, &self.dir, "volume", &bytes)
    }

    pub fn now(&mut self) -> u64 {
        let time = now();
        #[cfg(any(test, fuzzing))]
        let time = self.time.unwrap_or(time);
        self.backwards |= self.last.saturating_sub(time) > CLOCK_TOLERANCE;
        self.last = self.last.max(time);
        self.last
    }

    pub fn check_clock(&mut self) -> io::Result<()> {
        self.now();
        if self.backwards && !self.invalidated {
            self.read_only = true;
            self.index = Catalog::default();
            self.windows = Default::default();
            self.segments.clear();
            self.ends.clear();
            invalidate(&self.root, &self.dir)?;
            self.dir.unlock()?;
            self.invalidated = true;
            return Err(io::Error::other(
                "narrows clock reversed, volume invalidated",
            ));
        }
        ensure(!self.invalidated, "store volume invalidated")
    }

    pub fn file(&self, addr: Address) -> io::Result<Arc<File>> {
        ensure(addr.valid(&self.ends), "invalid log address")?;
        Ok(self.segments[&addr.file].file.clone())
    }

    fn allocate(&mut self, group: bool, expires: u64) -> io::Result<u32> {
        if self.segments.len() >= self.capacity {
            return Err(io::ErrorKind::StorageFull.into());
        }
        let id = self.next;
        self.next = self
            .next
            .checked_add(1)
            .ok_or_else(|| invalid("log file id overflow"))?;
        self.persist()?;
        let kind = if group { 'g' } else { 'h' };
        let path = self.root.join(format!("{id:04}-{kind}{expires}.log"));
        let file = create(&path)?;
        // An empty new file before its space is reserved.
        #[cfg(test)]
        super::tests::crash::at("created", 0, |_| Ok(()));
        let allocated = fallocate(&file, FallocateFlags::empty(), 0, self.file_bytes)
            .map_err(io::Error::from)
            .and_then(|()| self.dir.sync_all());
        if let Err(error) = allocated {
            if fs::remove_file(path).is_err() {
                self.read_only = true;
            }
            return Err(error);
        }
        self.segments.insert(
            id,
            Segment {
                path,
                expires,
                group,
                sealed: false,
                file: Arc::new(file),
            },
        );
        self.ends.insert(id, 0);
        Ok(id)
    }

    pub fn append(&mut self, buf: &[u8], time: u64) -> io::Result<Address> {
        self.write_frame(buf, time, None)
    }

    pub fn write_frame(
        &mut self,
        buf: &[u8],
        time: u64,
        group: Option<u64>,
    ) -> io::Result<Address> {
        if self.read_only || self.backwards {
            return Err(io::ErrorKind::ReadOnlyFilesystem.into());
        }
        ensure(
            buf.len() as u64 <= self.file_bytes,
            "log frame exceeds file size",
        )?;
        let current = match group {
            Some(exp) => self.groups.get(&exp).copied(),
            None => self.head,
        };
        let file = if let Some(i) = current
            && !self.retiring.contains(&i)
            && (group.is_some() || self.segments[&i].expires > time + RETENTION_SECS)
            && self.ends[&i] as u64 + buf.len() as u64 <= self.file_bytes
        {
            i
        } else {
            if let (None, Some(i)) = (group, current)
                && self.segments[&i].expires > time + RETENTION_SECS
            {
                // A full head expires 60 minutes after rotation.
                let s = self.segments.get_mut(&i).unwrap();
                let exp = time + RETENTION_SECS;
                let path = self.root.join(format!("{i:04}-h{exp}.log"));
                fs::rename(&s.path, &path)?;
                s.expires = exp;
                s.path = path;
            }
            let id = self.allocate(
                group.is_some(),
                group.unwrap_or(time + SEGMENT_LIFETIME_SECS),
            )?;
            if let Some(exp) = group {
                self.groups.insert(exp, id);
            } else {
                self.head = Some(id);
            }
            id
        };
        let offset = self.ends[&file];
        #[cfg(test)]
        super::tests::crash::at("append", buf.len() as u64, |tear| {
            let mut torn = buf.to_vec();
            match tear {
                super::tests::crash::Tear::Prefix(keep) => torn.truncate(keep as usize),
                super::tests::crash::Tear::Hole(hole) => torn[hole].fill(0),
            }
            self.segments[&file].file.write_all_at(&torn, offset as u64)
        });
        if let Err(e) = self.segments[&file].file.write_all_at(buf, offset as u64) {
            if let Some(exp) = group {
                self.groups.remove(&exp);
            } else {
                self.head = None;
            }
            return Err(e);
        }
        self.ends.insert(file, offset + buf.len() as u32);
        Ok(Address {
            file,
            offset,
            bytes: buf.len() as u32,
        })
    }

    pub fn release(&mut self) -> io::Result<()> {
        self.dir.unlock()?;
        self.read_only = true;
        self.index = Catalog::default();
        self.windows = Default::default();
        self.segments.clear();
        self.ends.clear();
        Ok(())
    }

    pub fn unlink(&mut self) -> io::Result<()> {
        self.windows = Default::default();
        while let Some(&id) = self.retiring.first() {
            #[cfg(test)]
            super::tests::crash::at("unlink", 0, |_| Ok(()));
            fs::remove_file(&self.segments[&id].path)?;
            self.segments.remove(&id);
            self.ends.remove(&id);
            self.groups.retain(|_, i| *i != id);
            self.head = self.head.filter(|&i| i != id);
            self.retiring.remove(&id);
        }
        self.dir.sync_all()?;
        #[cfg(test)]
        super::tests::power::sync_removals(&self.root);
        Ok(())
    }
}

pub(super) fn mask(ids: &BTreeSet<u32>) -> u64 {
    ids.iter().fold(0, |m, i| m | 1 << (i % 64))
}

impl Store {
    pub(super) fn snapshot(&self, sequence: &std::sync::MutexGuard<'_, u64>) -> io::Result<()> {
        // One 512 KiB segment. The rest of the exclusive maintenance
        // share covers 4096 preimages and <= PREFIXES shared hashes.
        let next = **sequence + 1;
        let mut out = Vec::with_capacity(self.memory.maintenance / 8);
        let (root, dir, cut, head, count) = {
            let mut log = self.log.lock().unwrap();
            log.check_clock()?;
            log.persist()?;
            out.extend_from_slice(MAGIC);
            out.extend_from_slice(&self.volume);
            out.put_u64_le(next);
            out.put_u32_le(log.ends.len() as u32);
            let dir = log.dir.try_clone()?;
            // Only the current head can grow across this cut. New
            // segments get fresh ids; relocation and unlink are serial.
            let head = log.head.map(|id| (id, log.ends[&id]));
            log.index.freeze();
            (
                log.root.clone(),
                dir,
                log.next,
                head,
                log.index.entries.len(),
            )
        };
        let _thaw = scopeguard::guard((), |_| self.log.lock().unwrap().index.thaw());
        #[cfg(test)]
        if let Some(cut) = &self.cut {
            cut.frozen();
        }
        replace_with(&root, &dir, checkpoint_name(next), |file| {
            let mut digest = CRC.digest();
            let mut size = 4;
            let mut flush = |out: &mut Vec<u8>| -> io::Result<()> {
                size += out.len() as u64;
                ensure(size <= MAX_CHECKPOINT, "encoded checkpoint too large")?;
                digest.update(out);
                file.write_all(out)?;
                out.clear();
                Ok(())
            };
            let mut from = 0;
            loop {
                if out.len() + 8 > out.capacity() {
                    flush(&mut out)?;
                }
                let data = {
                    let log = self.log.lock().unwrap();
                    let Some((&id, &end)) = log.ends.range(from..cut).next() else {
                        break;
                    };
                    from = id + 1;
                    out.put_u32_le(id);
                    if log.retiring.contains(&id) {
                        out.put_u32_le(u32::MAX);
                        continue;
                    }
                    let end = head
                        .filter(|&(i, _)| i == id)
                        .map_or(end, |(_, saved)| saved);
                    out.put_u32_le(end);
                    log.segments[&id].file.clone()
                };
                data.sync_all()?;
                #[cfg(test)]
                {
                    use std::os::fd::AsRawFd;
                    super::tests::power::durable(&fs::read_link(format!(
                        "/proc/self/fd/{}",
                        data.as_raw_fd()
                    ))?);
                }
            }
            dir.sync_all()?;
            out.put_u32_le(count as u32);
            loop {
                let done = self.log.lock().unwrap().index.save_chunk(&mut out)?;
                flush(&mut out)?;
                if done {
                    break;
                }
            }
            file.write_all(&digest.finalize().to_le_bytes())
        })
    }
}
#[cfg(test)]
impl Log {
    pub(super) fn head_for_test(&self) -> Option<u32> {
        self.head
    }
    pub(super) fn groups_for_test(&self) -> BTreeMap<u64, u32> {
        self.groups.clone()
    }
    pub(super) fn path_for_test(&self, id: u32) -> &Path {
        &self.segments[&id].path
    }
    pub(super) fn disable_writes_for_test(&mut self) {
        self.read_only = true;
    }
    pub(super) fn rotate_for_test(&mut self) {
        self.head = None;
    }
}

#[cfg(test)]
mod tests;
