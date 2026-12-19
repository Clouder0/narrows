//! Prefix diagnostics and access lines. Call sites select fields and exclude payloads.
macro_rules! narrows_log {
    ($($arg:tt)*) => { eprintln!("narrows: {}", format_args!($($arg)*)) };
}
