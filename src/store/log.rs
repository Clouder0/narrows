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

const FILE_BYTES: u64 = 256 << 20;
const MAX_CHECKPOINT: u64 = 104 << 20;
const CLOCK_TOLERANCE: u64 = 5;
const MAGIC: &[u8] = b"OL2I";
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
    pub retiring: BTreeSet<u32>,
    head: Option<u32>,
    groups: BTreeMap<u64, u32>,
    pub capacity: usize,
    pub file_bytes: u64,
    read_only: bool,
    #[cfg(test)]
    pub time: Option<u64>,
    #[cfg(test)]
    pub written: [u64; 4],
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
    file.write_all(buf)?;
    file.sync_all()?;
    fs::rename(temp, root.join(name))?;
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
        }
    }
    dir.sync_all()?;
    fs::remove_file(marker)?;
    dir.sync_all()
}

impl Log {
    pub fn discover(root: &Path) -> io::Result<(Volume, Self)> {
        Self::discover_at(root, None)
    }

    pub fn discover_at(root: &Path, time: Option<u64>) -> io::Result<(Volume, Self)> {
        let dir = File::open(root)?;
        dir.try_lock()?;
        if root.join("invalid").try_exists()? {
            invalidate(root, &dir)?;
        }
        let mut segments = BTreeMap::new();
        let mut next = 0;
        let mut last = 0;
        for item in fs::read_dir(root)? {
            let item = item?;
            let name = item.file_name();
            let Some(stem) = name.to_str().and_then(|s| s.strip_suffix(".log")) else {
                continue;
            };
            let (number, stamp) = stem.split_once('-').ok_or_else(invalid)?;
            let id = number.parse::<u32>().map_err(|_| invalid())?;
            let (group, expiry) = match stamp.as_bytes().first() {
                Some(b'g' | b's') => (true, &stamp[1..]),
                Some(b'h') => (false, &stamp[1..]),
                _ => (false, stamp),
            };
            let mut expires = expiry.parse::<u64>().map_err(|_| invalid())?;
            if stamp == expiry {
                expires = expires.checked_add(3900).ok_or_else(invalid)?;
            }
            let path = item.path();
            let file = OpenOptions::new().read(true).write(true).open(&path)?;
            if time.is_none() {
                last = last.max(file.metadata()?.mtime().max(0) as u64);
            }
            next = next.max(id.checked_add(1).ok_or_else(invalid)?);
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
            )?;
        }
        let mut volume = match fs::read(root.join("volume")) {
            Ok(bytes) => {
                ensure(matches!(bytes.len(), 16 | 28))?;
                if bytes.len() == 28 {
                    let mut fields = &bytes[16..];
                    last = last.max(fields.get_u64_le());
                    next = next.max(fields.get_u32_le());
                }
                *bytes.first_chunk::<16>().unwrap()
            }
            Err(e) if e.kind() == io::ErrorKind::NotFound && segments.is_empty() => rand::random(),
            Err(e) => return Err(e),
        };
        let current = time.unwrap_or_else(now);
        if last.saturating_sub(current) > CLOCK_TOLERANCE {
            let old = volume;
            segments.clear();
            invalidate(root, &dir)?;
            volume = rand::random();
            // The only trace of a step back while stopped: the operator's alert
            // (deploy/origin-link/README.md §6.1) matches this line.
            eprintln!(
                "origin-link: error: clock went back while stopped, volume invalidated \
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
        ensure(capacity >= 2)?;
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
            retiring: BTreeSet::new(),
            head: None,
            groups: BTreeMap::new(),
            capacity,
            file_bytes: FILE_BYTES,
            read_only: false,
            #[cfg(test)]
            time,
            #[cfg(test)]
            written: [0; 4],
        };
        log.persist()?;
        Ok((volume, log))
    }

    // Reserve an id durably before using it. Even a deleted highest-numbered
    // group may still be mentioned by a stale record during a full scan.
    fn persist(&self) -> io::Result<()> {
        let mut bytes = self.volume.to_vec();
        bytes.put_u64_le(self.last);
        bytes.put_u32_le(self.next);
        replace(&self.root, &self.dir, "volume", &bytes)
    }

    pub fn now(&mut self) -> u64 {
        let time = now();
        #[cfg(test)]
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
            self.segments.clear();
            self.ends.clear();
            invalidate(&self.root, &self.dir)?;
            self.dir.unlock()?;
            self.invalidated = true;
            return Err(io::Error::other(
                "origin-link clock reversed, volume invalidated",
            ));
        }
        ensure(!self.invalidated)
    }

    pub fn recover(&mut self, volume: Volume) -> io::Result<u64> {
        let mut candidates = vec![];
        for slot in 0..2 {
            let path = self.root.join(checkpoint_name(slot));
            if let Ok(mut file) = File::open(&path) {
                let mut prefix = [0; 28];
                if file.read_exact(&mut prefix).is_ok()
                    && &prefix[..4] == MAGIC
                    && prefix[4..20] == volume
                {
                    candidates.push(((&prefix[20..]).get_u64_le(), path));
                }
            }
        }
        candidates.sort_unstable();
        let mut sequence = 0;
        for (seq, path) in candidates.into_iter().rev() {
            if self.restore(&path).is_ok() {
                sequence = seq;
                break;
            }
        }
        if !self.retiring.is_empty() {
            self.unlink()?;
        }
        let time = self.now();
        let mut torn = BTreeSet::new();
        for group in [true, false] {
            for i in self.ends.keys().copied().collect::<Vec<_>>() {
                let s = &self.segments[&i];
                if s.group != group {
                    continue;
                }
                let expires = s.expires;
                self.scan(i, &mut torn)?;
                if group {
                    if expires > time && !self.segments[&i].sealed {
                        self.groups.insert(expires, i);
                    }
                } else {
                    self.head = (expires > time + 3600).then_some(i);
                }
            }
        }
        // A later head can contain a surviving VERSION beyond the
        // durable end of a group. Never let new DATA fill that address,
        // even across another restart and loss of both checkpoints.
        for id in torn {
            let Some(s) = self.segments.get_mut(&id) else {
                continue;
            };
            if s.group && !s.sealed {
                let path = self.root.join(format!("{id:04}-s{}.log", s.expires));
                fs::rename(&s.path, &path)?;
                s.sealed = true;
                s.path = path;
                self.groups.retain(|_, i| *i != id);
                self.dir.sync_all()?;
            }
        }
        self.index.expire(time);
        // Truncate every file we might append to before reusing a torn tail.
        let mut writable = Vec::new();
        for &i in self.groups.values().chain(self.head.iter()) {
            let file = &self.segments[&i].file;
            file.set_len(self.ends[&i] as u64)?;
            if fallocate(file, FallocateFlags::empty(), 0, self.file_bytes).is_ok() {
                writable.push(i);
            }
            file.sync_all()?;
        }
        self.head = self.head.filter(|i| writable.contains(i));
        self.groups.retain(|_, i| writable.contains(i));
        self.check_clock()?;
        Ok(sequence)
    }

    fn restore(&mut self, path: &Path) -> io::Result<()> {
        ensure(path.metadata()?.len() <= MAX_CHECKPOINT)?;
        let data = fs::read(path)?;
        ensure(data.len() >= 36)?;
        let (bytes, mut checksum) = data.split_at(data.len() - 4);
        ensure(CRC.checksum(bytes) == checksum.get_u32_le())?;
        let mut buf = &bytes[28..];
        let n = buf.get_u32_le() as usize;
        ensure(buf.len() >= 8 * n)?;
        let mut ends = self.ends.clone();
        let mut missing = BTreeSet::new();
        let mut retired = BTreeSet::new();
        for _ in 0..n {
            let i = buf.get_u32_le();
            let end = buf.get_u32_le();
            if end == u32::MAX {
                if self.segments.contains_key(&i) {
                    retired.insert(i);
                }
                continue;
            }
            if let Some(s) = self.segments.get(&i) {
                ensure(end as u64 <= s.file.metadata()?.len() && end as u64 <= FILE_BYTES)?;
                ends.insert(i, end);
            } else {
                missing.insert(i);
            }
        }
        let mut index = Catalog::load(buf, &ends)?;
        // An older checkpoint may predate an unlink. Filter exact references
        // before replaying the relocation records in the surviving tail.
        let mask = mask(&missing);
        if mask != 0 {
            let mut drop_keys = vec![];
            for (&key, e) in &index.entries {
                if e.files & mask != 0 {
                    let v = Version::decode(&reader::load(
                        &self.segments[&e.addr.file].file,
                        e.addr,
                        VERSION,
                    )?)?;
                    if v.spans.iter().any(|s| !s.addr.valid(&ends)) {
                        drop_keys.push(key);
                    }
                }
            }
            for key in drop_keys {
                index.remove(key);
            }
        }
        self.index = index;
        self.ends = ends;
        self.retiring = retired;
        Ok(())
    }

    fn scan(&mut self, i: u32, torn: &mut BTreeSet<u32>) -> io::Result<()> {
        let s = &self.segments[&i];
        let mut reader = BufReader::with_capacity(WINDOW, &*s.file);
        reader.seek(SeekFrom::Start(self.ends[&i] as u64))?;
        let mut buf = vec![];
        loop {
            buf.resize(HEADER, 0);
            if !read_exact(&mut reader, &mut buf)? {
                break;
            }
            let Ok((_, len, _)) = header(&buf) else { break };
            buf.resize(HEADER + len, 0);
            let addr = Address {
                file: i,
                offset: self.ends[&i],
                bytes: buf.len() as u32,
            };
            if addr.end() > FILE_BYTES || !read_exact(&mut reader, &mut buf[HEADER..])? {
                break;
            }
            let Ok((tag, _)) = check(&buf) else { break };
            if s.group && tag != DATA {
                break;
            }
            match tag {
                VERSION => {
                    let Ok(v) = Version::decode(&buf[HEADER..]) else {
                        break;
                    };
                    if v.spans.iter().all(|s| s.addr.valid(&self.ends)) {
                        self.last = self.last.max(v.time);
                        if !self.index.room(&v) {
                            self.index.expire(v.time);
                        }
                        if self.index.room(&v) {
                            self.index.publish(addr, v);
                        }
                    } else {
                        torn.extend(
                            v.spans
                                .iter()
                                .filter(|s| !s.addr.valid(&self.ends))
                                .map(|s| s.addr.file),
                        );
                    }
                }
                TOUCH => {
                    let mut fields = &buf[HEADER..];
                    let Ok((key, time)) = read_touch(&mut fields) else {
                        break;
                    };
                    if !fields.is_empty() {
                        break;
                    }
                    self.last = self.last.max(time);
                    if let Some(e) = self.index.entries.get_mut(&key) {
                        e.used = e.used.max(time);
                    }
                }
                _ => {}
            }
            self.ends.insert(i, addr.end() as u32);
        }
        Ok(())
    }

    pub fn file(&self, addr: Address) -> io::Result<Arc<File>> {
        ensure(addr.valid(&self.ends))?;
        Ok(self.segments[&addr.file].file.clone())
    }

    fn allocate(&mut self, group: bool, expires: u64) -> io::Result<u32> {
        if self.segments.len() >= self.capacity {
            return Err(io::ErrorKind::StorageFull.into());
        }
        let id = self.next;
        self.next = self.next.checked_add(1).ok_or_else(invalid)?;
        self.persist()?;
        let kind = if group { 'g' } else { 'h' };
        let path = self.root.join(format!("{id:04}-{kind}{expires}.log"));
        let file = create(&path)?;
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
        ensure(buf.len() as u64 <= self.file_bytes)?;
        let current = match group {
            Some(exp) => self.groups.get(&exp).copied(),
            None => self.head,
        };
        let file = if let Some(i) = current
            && !self.retiring.contains(&i)
            && (group.is_some() || self.segments[&i].expires > time + 3600)
            && self.ends[&i] as u64 + buf.len() as u64 <= self.file_bytes
        {
            i
        } else {
            if let (None, Some(i)) = (group, current)
                && self.segments[&i].expires > time + 3600
            {
                // A full head expires 60 minutes after rotation.
                let s = self.segments.get_mut(&i).unwrap();
                let exp = time + 3600;
                let path = self.root.join(format!("{i:04}-h{exp}.log"));
                fs::rename(&s.path, &path)?;
                s.expires = exp;
                s.path = path;
            }
            let id = self.allocate(group.is_some(), group.unwrap_or(time + 3900))?;
            if let Some(exp) = group {
                self.groups.insert(exp, id);
            } else {
                self.head = Some(id);
            }
            id
        };
        let offset = self.ends[&file];
        if let Err(e) = self.segments[&file].file.write_all_at(buf, offset as u64) {
            if let Some(exp) = group {
                self.groups.remove(&exp);
            } else {
                self.head = None;
            }
            return Err(e);
        }
        self.ends.insert(file, offset + buf.len() as u32);
        #[cfg(test)]
        {
            let category = match (&buf[4..]).get_u32_le() {
                DATA => 0,
                VERSION => 1,
                _ => 2,
            };
            self.written[category] += buf.len() as u64;
        }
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
        self.segments.clear();
        self.ends.clear();
        Ok(())
    }

    pub fn unlink(&mut self) -> io::Result<()> {
        while let Some(&id) = self.retiring.first() {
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

fn read_exact(reader: &mut impl Read, buf: &mut [u8]) -> io::Result<bool> {
    match reader.read_exact(buf) {
        Ok(()) => Ok(true),
        Err(e) if e.kind() == io::ErrorKind::UnexpectedEof => Ok(false),
        Err(e) => Err(e),
    }
}

impl Store {
    pub(super) fn snapshot(&self, next: u64) -> io::Result<()> {
        let (root, dir, files, mut out) = {
            let mut log = self.log.lock().unwrap();
            log.check_clock()?;
            log.persist()?;
            let mut out = Vec::with_capacity(512 + log.index.encoded_size());
            out.extend_from_slice(MAGIC);
            out.extend_from_slice(&self.volume);
            out.put_u64_le(next);
            out.put_u32_le(log.ends.len() as u32);
            let mut files = vec![];
            for (&id, &end) in &log.ends {
                out.put_u32_le(id);
                if log.retiring.contains(&id) {
                    out.put_u32_le(u32::MAX);
                } else {
                    out.put_u32_le(end);
                    files.push(log.segments[&id].file.clone());
                }
            }
            log.index.save(&mut out);
            (log.root.clone(), log.dir.try_clone()?, files, out)
        };
        for file in files {
            file.sync_all()?;
            #[cfg(test)]
            {
                use std::os::fd::AsRawFd;
                super::tests::power::durable(&fs::read_link(format!(
                    "/proc/self/fd/{}",
                    file.as_raw_fd()
                ))?);
            }
        }
        dir.sync_all()?;
        let crc = CRC.checksum(&out);
        out.put_u32_le(crc);
        ensure(out.len() as u64 <= MAX_CHECKPOINT)?;
        replace(&root, &dir, checkpoint_name(next), &out)
    }
}
#[cfg(test)]
impl Log {
    pub(super) fn disable_writes_for_test(&mut self) {
        self.read_only = true;
    }
    pub(super) fn rotate_for_test(&mut self) {
        self.head = None;
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    #[test]
    fn preallocates_then_rotates_at_five_minutes_and_before_overflow() {
        let store = Store::default();
        let data = frame(DATA, b"literal").unwrap();
        let mut log = store.log.lock().unwrap();
        let t = now();
        let addr = log.append(&data, t).unwrap();
        assert_eq!(
            log.file(addr).unwrap().metadata().unwrap().len(),
            FILE_BYTES
        );
        assert_eq!(log.append(&data, t + 299).unwrap().file, 0);
        assert_eq!(log.append(&data, t + 300).unwrap().file, 1);
        log.ends.insert(1, (FILE_BYTES - data.len() as u64) as u32);
        let last = log.append(&data, t + 301).unwrap();
        assert_eq!(last.end(), FILE_BYTES);
        assert_eq!(log.append(&data, t + 301).unwrap().file, 2);
    }
}
