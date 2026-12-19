//! Check authority and path parsing without DNS or TLS.
use super::*;

#[test]
fn channels_keep_the_authority_separate_from_the_path() {
    for (path, host, port, tls) in [
        (
            "http://upstream.internal:30000",
            "upstream.internal",
            30000,
            false,
        ),
        ("http://localhost", "localhost", 80, false),
        ("https://api.example", "api.example", 443, true),
        ("https://[::1]:8443", "::1", 8443, true),
    ] {
        let dest = target(&format!("{path}/prefix")).unwrap();
        let t = &dest.target;
        assert_eq!((t.host(), t.port(), t.https()), (host, port, tls));
        assert_eq!(t.to_string().parse::<Target>().unwrap(), *t);
        assert_eq!(
            dest.path("/v1/chat/completions?q=x").unwrap(),
            "/prefix/v1/chat/completions?q=x"
        );
    }
    let old = target("http://[fe80::1%3]:80").unwrap();
    let wire: Target = old.target.to_string().parse().unwrap();
    assert_eq!(wire.socket(), Some("[fe80::1%3]:80".parse().unwrap()));

    for bad in [
        "api.example:443",
        "https://api.example:65536",
        "https://api.example:",
        "https://api.example:xyz",
        "https://user@api.example",
        "https://u:p@api.example",
        "https://api.example%2fother",
        "https://[::1]wrong:44",
        "https://[not-ip]",
        "https:///api.example",
        "ftp://api.example",
        "https://api.example?x=y",
        "https://:443",
    ] {
        assert!(target(bad).is_none(), "{bad}");
    }
}
