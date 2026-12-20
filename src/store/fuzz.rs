//! Open a store directory: volume, both checkpoints, log tails. Files are
//! 1 MiB instead of 256 MiB so each input allocates little.
use super::*;

// A set clock just after the golden store vectors were written, so their
// checkpoints are live and an input means the same on any date.
const NOW: u64 = 1_800_000_400;

pub(crate) fn small(root: &Path) -> io::Result<Store> {
    let (volume, mut log) = Log::discover_at(root, Some(NOW))?;
    log.file_bytes = 1 << 20;
    log.time = Some(NOW);
    let store = Store::from_log(volume, log, InnerMemory::default());
    store.recover()?;
    Ok(store)
}

pub(crate) fn open(root: &Path) {
    let opened = small(root);
    if std::env::var_os("NARROWS_FUZZ_STATS").is_some() {
        let restored = log::RESTORED.load(std::sync::atomic::Ordering::Relaxed);
        eprintln!("narrows-fuzz store restored={restored}");
    }
    if let Ok(store) = opened {
        // A restored catalog must serve what it lists, or nothing.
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
            if let Some(bytes) = store.read(tenant, hash).as_deref() {
                assert!(
                    *blake3::hash(bytes).as_bytes() == hash,
                    "store served wrong bytes"
                );
            }
        }
    }
}
