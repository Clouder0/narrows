//! Check route precedence and identity selection without a running relay.
use super::*;
const EXAMPLE: &str = include_str!("../../../../../examples/relay.toml");

fn parse(text: &str) -> Result<Config, crate::Error> {
    Config::parse_with(text, Some(1 << 30))
}

// The budget must hold one body of max_body_bytes whole and scan it
// (T-480): 4 × 64 MiB for the example, 1 GiB for 256 MiB bodies.
#[test]
fn the_budget_must_carry_max_body_bytes() {
    assert_eq!(min_memory(1), 64 << 20);
    assert_eq!(min_memory(64 << 20), 256 << 20);
    assert_eq!(min_memory(MAX_BODY), 1 << 30);
    // Scanning, not the body, sets the minimum for a few MiB.
    assert_eq!(min_memory(2 << 20), 140 << 20);
    Config::parse_with(EXAMPLE, Some(384 << 20)).unwrap();
    let error = Config::parse_with(EXAMPLE, Some((384 << 20) - 1))
        .err()
        .unwrap()
        .to_string();
    assert!(
        error.contains("at least 268435456 (256 MiB) to carry max_body_bytes")
            && error.contains("raise the limit"),
        "{error}"
    );
}

#[test]
fn first_match_requires_both_host_and_path_when_configured() {
    let config = parse(EXAMPLE).unwrap();
    for (url, route) in [
        ("http://API.example.org:8080/v1/chat", 0),
        ("http://api.example.org/other", 1),
        ("http://example.org/v1/chat", 1),
    ] {
        assert_eq!(
            config
                .route(&url.parse().unwrap(), &HeaderMap::new())
                .unwrap()
                .0,
            route
        );
    }
    assert!(parse(&EXAMPLE.replace("127.0.0.1:7443", "localhost")).is_err());
    assert!(parse(&EXAMPLE.replace("67108864", "268435457")).is_err());
    let routes = EXAMPLE.find("[[routes]]").unwrap()..EXAMPLE.find("# Optional read-only").unwrap();
    let anywhere = "[[routes]]\nprefix = \"/\"\n";
    for (from, to, ok) in [
        ("prefix = \"/v1/\"\n", "", true),
        (&EXAMPLE[routes.clone()], "", false),
        (anywhere, "[[routes]]\n", false),
        (anywhere, "[[routes]]\nprefix = \"v1/\"\n", false),
        ("\"api.example.org\"", "\"api.example.org:8080\"", false),
        ("\"api.example.org\"", "\"api example\"", false),
    ] {
        assert!(EXAMPLE.contains(from), "{from}");
        let text = EXAMPLE.replacen(from, to, 1);
        assert_eq!(parse(&text).is_ok(), ok, "{from:?} -> {to:?}");
    }
}

#[test]
fn anonymous_is_opt_in_and_credentials_and_session_are_separate() {
    let mut config = parse(EXAMPLE).unwrap();
    let mut h = HeaderMap::new();
    assert_eq!(config.tenant(&h), None);
    config.allow_anonymous = true;
    assert_eq!(config.tenant(&h), Some(0));
    h.insert("authorization", "Bearer a".parse().unwrap());
    let tenant = config.tenant(&h).unwrap();
    assert_ne!(tenant, 0);
    assert_eq!(
        tenant.to_be_bytes(),
        *blake3::hash(b"Bearer a")
            .as_bytes()
            .first_chunk::<8>()
            .unwrap()
    );
    h.insert("authorization", "Bearer b".parse().unwrap());
    assert_ne!(config.tenant(&h), Some(tenant));
    let custom = parse(
        &EXAMPLE
            .replace("# tenant_header", "tenant_header")
            .replace("# session_header", "session_header"),
    )
    .unwrap();
    assert_eq!(custom.tenant(&h), None);
    h.append("x-tenant-key", "".parse().unwrap());
    assert_eq!(custom.tenant(&h), None);
    h.append("x-tenant-key", "tenant".parse().unwrap());
    let primary = custom.tenant(&h).unwrap();
    assert_eq!(custom.session(&h), None);
    h.insert("x-session-id", "s".parse().unwrap());
    assert!(custom.session(&h).is_some());
    assert_eq!(custom.tenant(&h), Some(primary));
    h.insert("x-api-key", "one".parse().unwrap());
    let both = custom.tenant(&h).unwrap();
    assert_ne!(both, primary);
    h.insert("x-api-key", "two".parse().unwrap());
    assert_ne!(custom.tenant(&h), Some(both));
    h.append("x-api-key", "one".parse().unwrap());
    assert_ne!(custom.tenant(&h), Some(both));
}

#[test]
fn timeouts_logging_and_admin_defaults() {
    let text = EXAMPLE
        .replace("body_idle_timeout_seconds = 30", "")
        .replace("[log]\nlevel = \"info\"\naccess = false", "");
    let config = parse(&text).unwrap();
    assert_eq!(config.body_idle_timeout_seconds.get(), 30);
    assert!(config.admin.is_none() && !config.log.access);
    for invalid in [
        EXAMPLE.replace("seconds = 30", "seconds = 0"),
        EXAMPLE.replace("info", "trace"),
        format!("{EXAMPLE}\n[admin]\nlisten='bogus'"),
    ] {
        assert!(parse(&invalid).is_err());
    }
}
