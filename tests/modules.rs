//! Enforce the source map convention, independently of conditional compilation.
use std::{fs, path::Path};

#[test]
fn every_source_module_starts_with_a_scope_comment() {
    fn check(dir: &Path) {
        for entry in fs::read_dir(dir).unwrap() {
            let path = entry.unwrap().path();
            if path.is_dir() {
                check(&path);
            } else if path.extension().is_some_and(|s| s == "rs") {
                let source = fs::read_to_string(&path).unwrap();
                assert!(
                    source
                        .lines()
                        .next()
                        .and_then(|line| line.strip_prefix("//!"))
                        .is_some_and(|text| !text.trim().is_empty()),
                    "{} needs a leading //! describing ownership and boundaries",
                    path.display()
                );
            }
        }
    }
    check(Path::new("src"));
}
