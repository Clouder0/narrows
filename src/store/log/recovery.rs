//! Restore checkpoints and replay valid log tails. Allocation and rotation stay in log.
use super::*;

impl Log {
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
                #[cfg(fuzzing)]
                RESTORED.fetch_add(1, std::sync::atomic::Ordering::Relaxed);
                sequence = seq;
                break;
            }
        }
        if !self.retiring.is_empty() {
            self.unlink()?;
        }
        #[cfg(test)]
        super::super::tests::crash::at("restored", 0, |_| Ok(()));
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
                    self.head = (expires > time + RETENTION_SECS).then_some(i);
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
            #[cfg(test)]
            super::super::tests::crash::at("truncate", 0, |_| Ok(()));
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
        let file = File::open(path)?;
        let len = file.metadata()?.len();
        ensure(
            (40..=MAX_CHECKPOINT).contains(&len),
            "invalid checkpoint size",
        )?;
        let mut input = BufReader::with_capacity(256 << 10, file);
        let mut digest = CRC.digest();
        let mut read = |bytes: &mut [u8]| -> io::Result<()> {
            input.read_exact(bytes)?;
            digest.update(bytes);
            Ok(())
        };
        let mut prefix = [0; 32];
        read(&mut prefix)?;
        let n = (&prefix[28..]).get_u32_le() as usize;
        ensure(40 + 8 * n as u64 <= len, "truncated checkpoint file table")?;
        let mut ends = self.ends.clone();
        let mut mask = 0u64;
        let mut retired = BTreeSet::new();
        for _ in 0..n {
            let mut pair = [0; 8];
            read(&mut pair)?;
            let mut buf = &pair[..];
            let i = buf.get_u32_le();
            let end = buf.get_u32_le();
            if end == u32::MAX {
                if self.segments.contains_key(&i) {
                    retired.insert(i);
                }
                continue;
            }
            if let Some(s) = self.segments.get(&i) {
                ensure(
                    end as u64 <= s.file.metadata()?.len() && end as u64 <= FILE_BYTES,
                    "checkpoint offset outside log",
                )?;
                ends.insert(i, end);
            } else {
                mask |= 1 << (i % 64);
            }
        }
        let mut index = Catalog::load(read, &ends)?;
        let mut checksum = [0; 4];
        input.read_exact(&mut checksum)?;
        ensure(
            input.stream_position()? == len && digest.finalize() == u32::from_le_bytes(checksum),
            "checkpoint length or checksum mismatch",
        )?;
        // An older checkpoint may predate an unlink. Filter exact references
        // before replaying the relocation records in the surviving tail.
        if mask != 0 {
            use std::ops::Bound::{Excluded, Unbounded};
            let mut start = Unbounded;
            loop {
                let mut keys = index.entries.range((start, Unbounded));
                let Some((&key, e)) = keys.find(|(_, e)| e.files & mask != 0) else {
                    break;
                };
                start = Excluded(key);
                let v = Version::decode(&reader::load(
                    &self.segments[&e.addr.file].file,
                    e.addr,
                    VERSION,
                )?)?;
                if v.spans.iter().any(|s| !s.addr.valid(&ends)) {
                    index.remove(key);
                }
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
            if legacy(&buf[4..8]) {
                // Discovery already announced the UUID. Force a new
                // generation to acquire a fresh one before serving.
                invalidate(&self.root, &self.dir)?;
                return Err(invalid("mixed store versions, volume invalidated"));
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
}
fn read_exact(reader: &mut impl Read, buf: &mut [u8]) -> io::Result<bool> {
    match reader.read_exact(buf) {
        Ok(()) => Ok(true),
        Err(e) if e.kind() == io::ErrorKind::UnexpectedEof => Ok(false),
        Err(e) => Err(e),
    }
}
