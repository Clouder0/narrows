use narrows::Compression;

pub type Error = Box<dyn std::error::Error>;

pub fn setup(mut compression: Compression) -> Result<Compression, Error> {
    rustix::process::set_dumpable_behavior(rustix::process::DumpableBehavior::NotDumpable)?;
    if let Ok(pair) = std::env::var("ORIGIN_ZSTD") {
        let (level, log) = pair.split_once('/').ok_or("expected level/window_log")?;
        compression.level = level.parse()?;
        compression.window_log = log.parse()?;
        if !(-5..=5).contains(&compression.level) || !(10..=23).contains(&compression.window_log) {
            return Err("invalid compression parameters".into());
        }
    }
    Ok(compression)
}
