//! Create test-only loopback identities independently of TLS files.
use super::Tls;
use rustls::{RootCertStore, pki_types::PrivatePkcs8KeyDer};

pub fn localhost_tls() -> impl Fn() -> Tls {
    let cert = rcgen::generate_simple_self_signed(vec!["localhost".into()]).unwrap();
    move || {
        let mut roots = RootCertStore::empty();
        roots.add(cert.cert.der().clone()).unwrap();
        Tls::new(
            roots,
            vec![cert.cert.der().clone()],
            PrivatePkcs8KeyDer::from(cert.signing_key.serialize_der()).into(),
        )
    }
}
