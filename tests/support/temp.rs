//! Isolate temporary test data and clean up only its directory.
use std::path::Path;
pub struct Temp(pub std::path::PathBuf);
impl Temp {
    pub fn create() -> Self {
        Self::under(&std::path::PathBuf::from(
            std::env::var_os("NARROWS_TEST_DIR").unwrap_or_else(|| "/var/tmp".into()),
        ))
    }

    pub fn under(root: &Path) -> Self {
        let dir = root.join(format!("narrows-{:032x}", rand::random::<u128>()));
        std::fs::create_dir(&dir).unwrap();
        Self(dir)
    }
}
impl Drop for Temp {
    fn drop(&mut self) {
        std::fs::remove_dir_all(&self.0).unwrap();
    }
}
