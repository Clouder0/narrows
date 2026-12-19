//! `--help` and `--version` for the shipped binaries, answered before any
//! socket, key or volume is touched (deploy/origin-link/package.sh checks both).

/// The release version tools/deploy and deploy/origin-link/package.sh stamp in.
pub const VERSION: &str = match option_env!("NARROWS_VERSION") {
    Some(version) => version,
    None => env!("CARGO_PKG_VERSION"),
};

/// Prints `usage` for `--help` or `-h`, or [`VERSION`] for `--version`, and exits.
/// Any other first argument returns, so the caller parses its own.
pub fn answer(usage: &str) {
    let line = match std::env::args().nth(1).as_deref() {
        Some("--version") => VERSION,
        Some("--help" | "-h") => usage,
        _ => return,
    };
    println!("{line}");
    std::process::exit(0);
}
