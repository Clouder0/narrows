//! Process diagnostics to stderr. Each warning site owns a fixed suppression window.
use std::sync::atomic::{AtomicU8, AtomicU64, Ordering::Relaxed};
use tokio::time::Instant;

/// Diagnostic verbosity. Lifecycle and store events are unconditional.
#[derive(Clone, Copy, Default, serde::Deserialize, serde::Serialize)]
#[serde(rename_all = "lowercase")]
pub enum Level {
    /// Only required events.
    Error,
    /// Also include warnings.
    Warn,
    /// Also include routine diagnostics.
    #[default]
    Info,
    /// Include connection attempts.
    Debug,
}

static LEVEL: AtomicU8 = AtomicU8::new(Level::Info as u8);

impl Level {
    /// Set the process diagnostic threshold.
    pub fn install(self) {
        LEVEL.store(self as u8, Relaxed);
    }

    /// Test a diagnostic before formatting it.
    pub fn enabled(self) -> bool {
        LEVEL.load(Relaxed) >= self as u8
    }
}

/// A fixed-size per-kind limiter. No message keys or peer data are retained.
#[derive(Default)]
pub struct Limiter {
    epoch: std::sync::OnceLock<Instant>,
    next: AtomicU64,
    suppressed: AtomicU64,
}
impl Limiter {
    /// Write a diagnostic only when this kind is due. Keep the message out
    /// of the limiter so no request or peer identity can become a key.
    pub fn emit(&self, mut out: impl std::io::Write, message: std::fmt::Arguments<'_>) {
        match self.admit() {
            Some(0) => {
                let _ = writeln!(out, "narrows: {message}");
            }
            Some(n) => {
                let _ = writeln!(out, "narrows: {message} suppressed={n}");
            }
            None => {}
        }
    }
    /// Return the count suppressed since the last emitted line.
    pub fn admit(&self) -> Option<u64> {
        let ns = self.epoch.get_or_init(Instant::now).elapsed().as_nanos() as u64;
        if self
            .next
            .try_update(Relaxed, Relaxed, |next| {
                (ns >= next).then_some(ns.saturating_add(10_000_000_000))
            })
            .is_ok()
        {
            Some(self.suppressed.swap(0, Relaxed))
        } else {
            self.suppressed.fetch_add(1, Relaxed);
            None
        }
    }
}

/// Emit a bounded diagnostic. Use literal formats and safe fields only.
#[macro_export]
macro_rules! narrows_log {
    ($level:ident, $fmt:literal $(, $arg:expr)* $(,)?) => {{
        static LIMIT: std::sync::LazyLock<$crate::logging::Limiter> = std::sync::LazyLock::new(Default::default);
        if $crate::logging::Level::$level.enabled() {
            LIMIT.emit(std::io::stderr(),format_args!($fmt $(, $arg)*));
        }
    }};
    ($fmt:literal $(, $arg:expr)* $(,)?) => { $crate::narrows_log!(Error, $fmt $(, $arg)*) };
}
