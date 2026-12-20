//! Check shipped role examples and reject ambiguous or unsafe settings before serving.
use super::*;
use std::fs;
#[path = "../../../../tests/support/temp.rs"]
mod temp;

const INNER: &str = include_str!("../../../../examples/inner.toml");
const OUTER: &str = include_str!("../../../../examples/outer.toml");

#[test]
fn examples_and_limits() {
    let dir = temp::Temp::create();
    let identity = rcgen::generate_simple_self_signed(vec!["127.0.0.1".into()]).unwrap();
    let cert = dir.0.join("node.pem");
    let key = dir.0.join("node.key");
    fs::write(&cert, identity.cert.pem()).unwrap();
    fs::write(&key, identity.signing_key.serialize_pem()).unwrap();
    let example = OUTER
        .replace("ca.pem", cert.to_str().unwrap())
        .replace("outer.pem", cert.to_str().unwrap())
        .replace("outer.key", key.to_str().unwrap());
    outer::parse(&example).unwrap();
    // WAN mTLS instead of the tunnel loads the [wan_tls] identity.
    let wan_tls = format!(
        "{}\n[wan_tls]\nca='{cert}'\ncert='{cert}'\nkey='{key}'\n",
        example.replace("tunnel = true", "tunnel = false"),
        cert = cert.display(),
        key = key.display()
    );
    outer::parse(&wan_tls).unwrap();

    assert!(outer::parse(&example.replace("805306368", "268435455")).is_err());
    assert!(outer::parse(&example.replace("3750000", "0")).is_err());
    assert!(outer::parse(&example.replace("cancel_ms", "cancel_seconds")).is_err());

    inner::parse(INNER).unwrap();
    // WAN mTLS for the inner needs the outer's certificate name, and only then.
    let identity = format!(
        "\n[wan_tls]\nca='{cert}'\ncert='{cert}'\nkey='{key}'\n",
        cert = cert.display(),
        key = key.display()
    );
    let named = "tunnel = false\nserver_name = \"127.0.0.1\"";
    for (tunnel, wan_tls, ok) in [
        (named, true, true),
        ("tunnel = false", true, false),
        ("tunnel = true\nserver_name = \"127.0.0.1\"", false, false),
    ] {
        let mut text = INNER.replace("tunnel = true", tunnel);
        if wan_tls {
            text.push_str(&identity);
        }
        assert_eq!(inner::parse(&text).is_ok(), ok, "{tunnel} {wan_tls}");
    }
    inner::parse(&INNER.replace("memory_bytes = 557842432", "")).unwrap();
    for (key, invalid) in [
        ("557842432", "38797311"),
        ("1000", "0"),
        ("level = 3", "level = 6"),
        ("window_log = 20", "window_log = 24"),
        ("127.0.0.1", "203.0.113.5"),
        ("tunnel = true", "tunnel = false"),
        ("allowlist", "typo"),
    ] {
        assert!(inner::parse(&INNER.replace(key, invalid)).is_err(), "{key}");
    }
    assert!(
        outer::parse(&format!("{OUTER}\n[wan_tls]\nca='x'\nkey='x'\ncert='x'"))
            .err()
            .unwrap()
            .to_string()
            .contains("choose")
    );
}
