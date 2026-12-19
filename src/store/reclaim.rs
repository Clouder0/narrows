//! One collector, concurrent uploads. Freeze the victim set at the start
//! of a pass. An upload may still read those files, but must rewrite such
//! spans at publication. Never hold the log lock over a pass or an fsync
//! of the data files.
use super::*;
use std::collections::{BTreeMap, BTreeSet};

impl Store {
    pub fn release(&self) -> io::Result<()> {
        // The next worker runs startup cleanup before admitting OPEN.
        // No further writes or maintenance can race this final snapshot.
        let seq = self.sequence.lock().unwrap();
        self.snapshot(*seq + 1)?;
        self.log.lock().unwrap().release()
    }

    pub fn invalidated(&self) -> bool {
        self.log.lock().unwrap().invalidated
    }

    pub fn full(&self) -> bool {
        let log = self.log.lock().unwrap();
        log.segments.len() >= log.capacity
    }

    pub fn clock(&self) -> io::Result<()> {
        self.log.lock().unwrap().check_clock()
    }

    pub(super) fn needs_cleanup(&self) -> io::Result<bool> {
        let mut log = self.log.lock().unwrap();
        log.check_clock()?;
        let time = log.now();
        Ok(log.segments.len() >= log.capacity || log.segments.values().any(|s| s.expires <= time))
    }

    pub fn checkpoint(&self) -> io::Result<()> {
        self.collect(false)
    }

    pub(super) fn checkpoint_startup(&self) -> io::Result<()> {
        self.collect(true)
    }

    fn collect(&self, startup: bool) -> io::Result<()> {
        let mut sequence = self.sequence.lock().unwrap();
        #[cfg(test)]
        super::tests::power::cut("before");
        self.reclaim(startup)?;
        #[cfg(test)]
        super::tests::power::cut("moved");
        self.snapshot(*sequence + 1)?;
        *sequence += 1;
        let mut log = self.log.lock().unwrap();
        if !log.retiring.is_empty() {
            #[cfg(test)]
            super::tests::power::cut("checkpointed");
            log.unlink()?;
            #[cfg(test)]
            super::tests::power::cut("unlinked");
        }
        Ok(())
    }

    pub(super) fn reclaim(&self, startup: bool) -> io::Result<()> {
        let (victims, early, mut work, deadline) = {
            let mut log = self.log.lock().unwrap();
            log.check_clock()?;
            let time = log.now();
            log.index.expire(time);
            let mut files = log
                .segments
                .iter()
                .map(|(&id, s)| (s.expires, id))
                .collect::<Vec<_>>();
            files.sort_unstable();
            // Reserve space for the next head before the hard allocation
            // limit. A full volume may sacrifice hits, never overshoot.
            let count = files.len().saturating_sub(log.capacity - 1);
            let mut early = BTreeSet::new();
            for (i, (expiry, id)) in files.into_iter().enumerate() {
                if expiry <= time || i < count {
                    if expiry > time {
                        early.insert(id);
                    }
                    log.retiring.insert(id);
                }
            }
            if log.retiring.is_empty() {
                return Ok(());
            }
            let mask = log::mask(&log.retiring);
            let work = log
                .index
                .entries
                .iter()
                .filter(|(_, e)| e.files & mask != 0)
                .map(|(&k, e)| (std::cmp::Reverse(e.used / ROTATION_SECS), e.addr, k))
                .collect::<Vec<_>>();
            (
                log.retiring.clone(),
                early,
                work,
                log.retiring
                    .iter()
                    .map(|id| log.segments[id].expires)
                    .min()
                    .unwrap()
                    .max(if startup { time } else { 0 })
                    + RECLAIM_GRACE_SECS,
            )
        };
        // The last use of a shared range is the latest of its users.
        // Visit newest buckets first so an identical range is written
        // just once. Never coalesce overlapping but unequal ranges.
        work.sort_unstable();
        let mut moved = BTreeMap::new();
        for (bucket, addr, key) in work {
            let file = {
                let mut log = self.log.lock().unwrap();
                let time = log.now();
                let Some(e) = log.index.entries.get(&key) else {
                    continue;
                };
                if e.addr != addr {
                    continue;
                }
                if time >= deadline {
                    // Stop issuing reads on a slow device. A mask collision
                    // can cost a hit, never retain an expired file.
                    log.index.remove(key);
                    continue;
                }
                log.file(addr)?
            };
            let record =
                reader::load(&file, addr, VERSION).and_then(|bytes| Version::decode(&bytes));
            let Some(mut v) = record.ok().filter(|v| v.key == key) else {
                // A damaged record must not prevent this entire file from
                // ever being collected. Do not remove a concurrent successor.
                let mut log = self.log.lock().unwrap();
                if log.index.entries.get(&key).is_some_and(|e| e.addr == addr) {
                    log.index.remove(key);
                }
                continue;
            };
            let references = |ids: &BTreeSet<u32>| {
                ids.contains(&addr.file) || v.spans.iter().any(|s| ids.contains(&s.addr.file))
            };
            if !references(&victims) {
                continue;
            }
            let keep = !references(&early)
                && self
                    .relocate(
                        &mut v,
                        bucket.0 * ROTATION_SECS + SEGMENT_LIFETIME_SECS,
                        &victims,
                        &mut moved,
                        deadline,
                    )
                    .unwrap_or(false);
            let mut log = self.log.lock().unwrap();
            let Some(&entry) = log.index.entries.get(&key) else {
                continue;
            };
            // A later publication has already satisfied the fence.
            if entry.addr != addr {
                continue;
            }
            if keep {
                v.time = entry.used;
                v.moved = Some(Relocation {
                    order: entry.order,
                    retired: !log.index.points.contains_key(&key),
                });
                let time = log.now();
                if let Ok(new) = log.append(&v.encode()?, time) {
                    log.index.publish(new, v);
                    continue;
                }
            }
            log.index.remove(key);
        }
        Ok(())
    }

    fn relocate(
        &self,
        v: &mut Version,
        expiry: u64,
        victims: &BTreeSet<u32>,
        moved: &mut BTreeMap<(Address, u32, u32), Span>,
        deadline: u64,
    ) -> io::Result<bool> {
        let mut cache = Cache::default();
        let mut layout = Cache::default();
        for s in &mut v.spans {
            if victims.contains(&s.addr.file) {
                let key = (s.addr, s.start, s.len);
                if let Some(&dest) = moved.get(&key) {
                    *s = dest;
                } else {
                    let bytes = cache.get(*s, || self.log.lock().unwrap().file(s.addr))?;
                    let buf = frame(DATA, bytes)?;
                    let mut log = self.log.lock().unwrap();
                    let now = log.now();
                    if now >= expiry || now >= deadline {
                        return Ok(false);
                    }
                    let addr = log.write_frame(&buf, now, Some(expiry))?;
                    *s = span(addr, bytes.len());
                    // Bound temporary metadata when many versions share ranges.
                    if moved.len() >= 131072 {
                        moved.clear();
                    }
                    moved.insert(key, *s);
                }
            }
            layout.visit(*s);
        }
        if layout.seeks > 32 {
            let mut log = self.log.lock().unwrap();
            v.spans = compact(&mut log, std::mem::take(&mut v.spans), Some(expiry))?;
        }
        Ok(true)
    }
}
