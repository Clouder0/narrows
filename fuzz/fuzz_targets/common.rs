// The bin's TOML schemas, with TLS from a generated identity.
type Error = Box<dyn std::error::Error>;
#[path = "../../src/bin/narrows"]
#[allow(dead_code)]
mod bin {
    pub mod config;
}
use bin::config;
// T-490 review: the config modules name crate::capacity since T-480.
#[path = "../../src/bin/narrows/capacity.rs"]
#[allow(dead_code)]
mod capacity;
#[allow(dead_code)]
mod relay {
    pub fn capacity(_: &str) -> Result<(crate::capacity::Memory, narrows::observe::Report), crate::Error> {
        unreachable!()
    }
}

fn fuzz_identity() -> std::io::Result<narrows::Tls> {
    static FILES: std::sync::OnceLock<[String; 2]> = std::sync::OnceLock::new();
    let [cert, key] = FILES.get_or_init(|| {
        let id = rcgen::generate_simple_self_signed(vec!["localhost".into()]).unwrap();
        let root = std::env::var_os("NARROWS_FUZZ_DIR").map_or_else(std::env::temp_dir, Into::into);
        let dir = root.join(format!("narrows-fuzz-tls-{}", std::process::id()));
        std::fs::create_dir_all(&dir).unwrap();
        let (cert, key) = (dir.join("cert.pem"), dir.join("key.pem"));
        std::fs::write(&cert, id.cert.pem()).unwrap();
        std::fs::write(&key, id.signing_key.serialize_pem()).unwrap();
        [cert.display().to_string(), key.display().to_string()]
    });
    narrows::Tls::load(cert, cert, key)
}
