// The standalone relay access log has no prefix.
macro_rules! link_log {
    (access, $($arg:tt)*) => { eprintln!($($arg)*) };
    ($($arg:tt)*) => { eprintln!("origin-link: {}", format_args!($($arg)*)) };
}
