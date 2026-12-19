//! A lost, outdated or unreadable snapshot is equivalent to an empty cache.
//! The only payloads here are fingerprints, lengths and index metadata.
use crate::{
    dedup::{Name, Part, Parts, Points, point_count, read_parts, write_parts},
    ensure,
    index::{Index, Volume, now},
    wire::take,
};
use bytes::Buf;
use std::{
    fs::{self, OpenOptions},
    io::{self, Read, Write},
    os::unix::fs::OpenOptionsExt,
    path::Path,
    sync::Mutex,
};

pub const LIMIT: usize = 128 << 20;
const MAGIC: &[u8] = b"BJH3";

pub struct Hints {
    limit: usize,
    pub volume: Volume,
    pub index: Index<Parts>,
}

impl Default for Hints {
    fn default() -> Self {
        Self::new(LIMIT)
    }
}

impl Hints {
    pub fn new(limit: usize) -> Self {
        Self {
            limit,
            volume: [0; 16],
            index: Index::new(limit),
        }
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
    ) -> u64 {
        if let Some(old) = replaced {
            self.index.retire((tenant, old), false);
        }
        if points.is_empty() {
            return 0;
        }
        let bytes = parts.len() * size_of::<Part>();
        self.index
            .insert((tenant, name), points, parts, bytes, now())
    }

    pub fn save(cache: &Mutex<Self>, path: &Path) -> io::Result<()> {
        Self::save_at(cache, path, now)
    }

    fn save_at(cache: &Mutex<Self>, path: &Path, now: impl FnOnce() -> u64) -> io::Result<()> {
        // Hold the lock only to pin immutable metadata, never during I/O.
        let (volume, mut rows) = {
            let mut hints = cache.lock().unwrap();
            hints.index.expire(now());
            let rows = hints
                .index
                .entries
                .iter()
                .map(|(&(tenant, name), e)| {
                    (
                        e.order,
                        e.used,
                        tenant,
                        name,
                        e.points.clone(),
                        e.value.clone(),
                    )
                })
                .collect::<Vec<_>>();
            (hints.volume, rows)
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
        let mut bytes = Vec::new();
        fs::File::open(path)?
            .take(limit as u64 + 1)
            .read_to_end(&mut bytes)?;
        ensure(bytes.len() <= limit && bytes.len() >= 52)?;
        let (mut data, digest) = bytes.split_at(bytes.len() - 32);
        ensure(blake3::hash(data).as_bytes() == digest && data.starts_with(MAGIC))?;
        data.advance(4);
        let mut hints = Self::new(limit);
        data.copy_to_slice(&mut hints.volume);
        let time = now();
        while !data.is_empty() {
            ensure(data.len() >= 52)?;
            let used = data.get_u64_le();
            let tenant = data.get_i64_le();
            let mut name = [0; 32];
            data.copy_to_slice(&mut name);
            let count = data.get_u32_le() as usize;
            ensure(
                count > 0
                    && count <= point_count(crate::dedup::MAX_BODY)
                    && data.len() >= count * 8,
            )?;
            let points: Points = (0..count).map(|_| data.get_u64_le()).collect();
            let parts = read_parts(take(&mut data)?)?;
            let size = parts.iter().map(|part| part.len as usize).sum();
            ensure(count == point_count(size))?;
            if used <= time && time - used < 3600 {
                let bytes = parts.len() * size_of::<Part>();
                hints
                    .index
                    .insert((tenant, name), points, parts, bytes, used);
            }
        }
        Ok(hints)
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::{
        dedup::{Base, Plan},
        store::Store,
        wire::Open,
    };

    #[test]
    fn hints_vectors() {
        use crate::carrier::vectors::{VOLUME, golden};
        let dir = crate::store::Temp::new();
        let path = dir.0.join("hints");
        let mut hints = Hints::default();
        hints.bind(VOLUME);
        let time = || 1_800_000_000;
        for (id, tenant) in [(1, 42), (2, 17)] {
            let bytes = document(id, 0);
            let (hash, points) = crate::upload::digest_body(&bytes);
            let parts = crate::fingerprint(&bytes).unwrap();
            hints
                .index
                .insert((tenant, hash), points, parts, 0, time() - id as u64);
        }
        let cache = Mutex::new(hints);
        Hints::save_at(&cache, &path, time).unwrap();
        let bytes = fs::read(&path).unwrap();
        golden("hints", &bytes);
        let restored = Hints::read_at(&path, LIMIT, time).unwrap();
        assert_eq!(restored.index.entries.len(), 2);
        Hints::save_at(&Mutex::new(restored), &path, time).unwrap();
        assert_eq!(fs::read(&path).unwrap(), bytes);
    }

    fn document(id: usize, round: usize) -> Vec<u8> {
        serde_json::to_vec(&(
            "s".repeat(8192),
            format!("{id:04}{}", "h".repeat(96 * 1024)),
            format!("{round}{}", "x".repeat(5120)),
            "tools".repeat(3277),
        ))
        .unwrap()
    }

    fn call(cache: &mut Hints, store: &Store, id: usize, round: usize) -> (usize, usize) {
        let (ask, lit, base) = turn(cache, store, document(id, round));
        if round > 0 {
            let Base::Named { name, .. } = base else {
                panic!()
            };
            assert_eq!(name, *blake3::hash(&document(id, round - 1)).as_bytes());
        }
        (ask, lit)
    }

    fn turn(cache: &mut Hints, store: &Store, body: Vec<u8>) -> (usize, usize, Base) {
        let (hash, points) = crate::upload::digest_body(&body);
        let parts = crate::fingerprint(&body).unwrap();
        let candidate = cache.index.best(42, &points, now());
        let mut plan = Plan::choose(hash, &parts, candidate, false);
        let mut open = Open {
            method: http::Method::POST,
            tenant: 42,
            session: Some(1),
            target: "127.0.0.1:1".parse().unwrap(),
            path: "/".parse().unwrap(),
            size: body.len(),
            hash,
            headers: Default::default(),
            points,
            base: plan.base,
        };
        let ask = plan.base == Base::Ask;
        if ask {
            let reply = store.best(&open).unwrap();
            let candidate = if reply.is_empty() {
                None
            } else {
                Some((
                    *reply.first_chunk().unwrap(),
                    read_parts(&reply[32..]).unwrap(),
                ))
            };
            plan = Plan::choose(hash, &parts, candidate, true);
            open.base = plan.base;
        }
        let mut write = store.begin(&open).unwrap().unwrap();
        write.append(&body);
        assert_eq!(write.commit().as_ref(), hash);
        cache.stored(open.tenant, hash, open.points, parts, plan.base.replaced());
        (usize::from(ask), plan.lit, plan.base)
    }

    #[test]
    fn two_live_branches_sharing_prefix() {
        let store = Store::default();
        let mut hints = Hints::default();
        hints.bind(store.volume);
        for round in 0..6 {
            for b in 0..2 {
                let body = serde_json::to_vec(&(
                    "s".repeat(700 * 1024),
                    format!("{b}{}", "q".repeat(70 * 1024)),
                    (0..round)
                        .map(|r| format!("{b}-{r}{}", "t".repeat(5000)))
                        .collect::<Vec<_>>(),
                ))
                .unwrap();
                let (ask, lit, _) = turn(&mut hints, &store, body);
                if round > 0 {
                    assert_eq!(ask, 0, "branch {b} round {round} sent {lit} B");
                    assert!(
                        (5003..=5012).contains(&lit),
                        "branch {b} round {round} sent {lit} B"
                    );
                }
            }
        }
    }

    #[test]
    fn lost_hints_shared_prefix_partial_restart_no_extra_literal_bytes() {
        let path = std::path::PathBuf::from(
            std::env::var_os("BADJACK_TEST_DIR").unwrap_or_else(|| "/var/tmp".into()),
        )
        .join(format!("origin-link-{:032x}", rand::random::<u128>()));
        let _cleanup = scopeguard::guard(&path, |p| {
            let _ = fs::remove_file(p);
        });
        let run = |clear: bool| {
            let store = Store::default();
            let mut hints = Hints::default();
            hints.bind(store.volume);
            const N: usize = 32;
            for id in 0..N {
                call(&mut hints, &store, id, 0);
            }
            assert_eq!(hints.index.entries.len(), N);
            if clear {
                hints = Hints::default();
                hints.bind(store.volume);
            }
            let mut lit = 0;
            let mut asks = [0; N];
            for round in 1..=3 {
                for (id, count) in asks.iter_mut().enumerate() {
                    if clear && round == 1 && id == N / 2 {
                        Hints::save(&Mutex::new(hints), &path).unwrap();
                        let bytes = fs::read(&path).unwrap();
                        assert!(bytes.len() < N * 512);
                        hints = Hints::load(&path).unwrap();
                        hints.bind(store.volume);
                        assert_eq!(hints.index.entries.len(), N / 2);
                        fs::write(&path, &bytes[..bytes.len() - 1]).unwrap();
                        assert!(Hints::load(&path).is_err());
                    }
                    let (ask, sent) = call(&mut hints, &store, id, round);
                    *count += ask;
                    lit += sent;
                }
            }
            assert_eq!(asks, [usize::from(clear); N]);
            assert_eq!(hints.index.entries.len(), N);
            hints.bind([17; 16]);
            assert!(hints.index.entries.is_empty());
            lit
        };
        let warm = run(false);
        assert!(warm > 0 && warm < 32 * 3 * 6000);
        assert_eq!(warm, run(true));
    }
}
