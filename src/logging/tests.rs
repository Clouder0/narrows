//! The installed threshold gates each level, and only it.
use super::*;

#[test]
fn installed_level_gates_diagnostics() {
    for (installed, enabled) in [
        (Level::Error, [true, false, false, false]),
        (Level::Warn, [true, true, false, false]),
        (Level::Info, [true, true, true, false]),
        (Level::Debug, [true, true, true, true]),
    ] {
        installed.install();
        let seen = [Level::Error, Level::Warn, Level::Info, Level::Debug].map(Level::enabled);
        assert_eq!(seen, enabled, "{}", installed as u8);
    }
    Level::default().install();
}
