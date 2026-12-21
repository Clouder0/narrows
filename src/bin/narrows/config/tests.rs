//! Check shipped role examples and reject ambiguous or unsafe settings before serving.
use super::*;
use std::fs;
#[path = "../../../../tests/support/temp.rs"]
pub(crate) mod temp;

const INNER: &str = include_str!("../../../../examples/inner.toml");
const OUTER: &str = include_str!("../../../../examples/outer.toml");
const MIB: usize = 1 << 20;
/// A unit limit of 2 GiB, as a host's cgroup would give.
const LIMIT: Option<usize> = Some(2048 * MIB);

mod outer {
    pub(super) use super::super::outer::File;
    pub fn parse(
        text: &str,
    ) -> Result<super::super::Loaded<super::super::outer::Config>, crate::Error> {
        super::super::outer::parse_with(text, super::LIMIT)
    }
}
mod inner {
    pub(super) use super::super::inner::File;
    pub fn parse(text: &str) -> Result<super::super::Loaded<narrows::InnerConfig>, crate::Error> {
        super::super::inner::parse_with(text, super::LIMIT)
    }
}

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

    // Derived from the limit; the TOML's memory_bytes overrides it.
    assert_eq!(outer::parse(&example).unwrap().memory.bytes, 1920 * MIB);
    let set = format!("memory_bytes = {}\n{example}", 512 * MIB);
    let loaded = super::outer::parse_with(&set, None).unwrap();
    assert_eq!(
        (loaded.memory.bytes, loaded.memory.limit),
        (512 * MIB, None)
    );
    // No limit and no override: refuse, naming both.
    let none = super::outer::parse_with(&example, None)
        .err()
        .unwrap()
        .to_string();
    assert!(
        none.contains("MemoryHigh") && none.contains("memory_bytes"),
        "{none}"
    );
    // Below the computed minimum: refuse with the number and the limit.
    let error = super::outer::parse_with(&example, Some(160 * MIB))
        .err()
        .unwrap()
        .to_string();
    assert!(
        error.contains("outer memory_bytes must be at least")
            && error.contains("limit 160 MiB less 128 MiB"),
        "{error}"
    );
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
    // Half for each of the two worker generations of a handover.
    assert_eq!(inner::parse(INNER).unwrap().memory.bytes, 960 * MIB);
    let error = super::inner::parse_with(INNER, Some(201 * MIB))
        .err()
        .unwrap()
        .to_string();
    assert!(
        error.contains("inner memory_bytes must be at least 38797312 (37 MiB)")
            && error.contains("raise the limit"),
        "{error}"
    );
    super::inner::parse_with(INNER, Some(202 * MIB)).unwrap();
    assert!(super::inner::parse_with(INNER, None).is_err());
    for (key, invalid) in [
        ("outer = ", "memory_bytes = 38797311\nouter = "),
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

/// Keys a schema accepts, read from serde's unknown-field error, so the
/// list cannot drift from the parser.
fn accepted<T: serde::de::DeserializeOwned>(input: &str) -> std::collections::BTreeSet<String> {
    let error = toml::from_str::<T>(input).err().unwrap().to_string();
    let (_, expected) = error.split_once("expected").unwrap();
    let names = expected.split('`').skip(1).step_by(2);
    names.map(String::from).collect()
}

/// docs/configuration.md documents every key of every role and nothing else.
/// A key is a table row whose first cell is a code span, under a `###` heading.
#[test]
fn configuration_reference_matches_the_parser() {
    use std::collections::{BTreeMap, BTreeSet};
    let doc = include_str!("../../../../docs/configuration.md");
    let mut sections: BTreeMap<&str, (BTreeSet<String>, String)> = BTreeMap::new();
    let (mut current, mut fence) = (None, false);
    for line in doc.lines() {
        if line.starts_with("```") {
            fence = !fence;
        } else if !fence && line.starts_with('#') {
            current = line.strip_prefix("### ");
            if let Some(heading) = current {
                let fresh = sections.insert(heading, Default::default()).is_none();
                assert!(fresh, "duplicate heading {heading}");
            }
            continue;
        }
        let Some(section) = current.and_then(|h| sections.get_mut(h)) else {
            continue;
        };
        if let Some(cell) = line.strip_prefix("| `").filter(|_| !fence) {
            let key = cell.split('`').next().unwrap();
            section.0.insert(key.trim_matches(['[', ']']).into());
        }
        section.1 += line;
    }
    let key = "zz_undocumented = 0";
    let compression = accepted::<narrows::Compression>(key);
    let schemas = [
        ("Relay top level", accepted::<relay::Config>(key)),
        ("Relay `[[routes]]`", accepted::<relay::Route>(key)),
        ("Outer top level", accepted::<outer::File>(key)),
        ("Outer `[limits]`", accepted::<narrows::OuterLimits>(key)),
        ("Outer `[compression]`", compression.clone()),
        ("Inner top level", accepted::<inner::File>(key)),
        ("Inner `[worker]`", accepted::<narrows::WorkerConfig>(key)),
        ("Inner `[compression]`", compression),
        ("`[tls]` and `[wan_tls]`", accepted::<Identity>(key)),
        ("`[admin]`", accepted::<Admin>(key)),
        ("`[log]`", accepted::<Log>(key)),
    ];
    for (heading, keys) in &schemas {
        assert!(!keys.is_empty(), "{heading}");
        assert_eq!(
            sections.get(heading).map(|s| &s.0),
            Some(keys),
            "docs/configuration.md `### {heading}` must list exactly these keys"
        );
    }
    for (heading, (keys, _)) in &sections {
        assert!(
            keys.is_empty() || schemas.iter().any(|(h, _)| h == heading),
            "docs/configuration.md `### {heading}` lists keys that no schema checks"
        );
    }
    let log = &sections["`[log]`"].1;
    for level in accepted::<Log>("level = 'zz'") {
        assert!(log.contains(&format!("`{level}`")), "[log] level {level}");
    }
}

// T-430 review N5: an empty allowlist does not start; any target takes an
// explicit "*", alone.
#[test]
fn an_empty_allowlist_is_refused_and_any_target_needs_a_wildcard() {
    let with = |list: &str| {
        inner::parse(&INNER.replace(
            r#"allowlist = ["127.0.0.1:9000"]"#,
            &format!("allowlist = {list}"),
        ))
    };
    let error = with("[]").err().unwrap().to_string();
    assert!(
        error.contains("empty allowlist") && error.contains(r#"["*"]"#),
        "{error}"
    );
    assert!(inner::parse(&INNER.replace(r#"allowlist = ["127.0.0.1:9000"]"#, "")).is_err());
    assert!(with(r#"["*", "127.0.0.1:9000"]"#).is_err());
    assert!(with(r#"["example.com:80"]"#).is_err());
    assert!(with(r#"["*"]"#).is_ok());
    let worker = |list: &str| {
        toml::from_str::<narrows::WorkerConfig>(&format!("store = 's'\nallowlist = {list}"))
            .unwrap()
            .allowlist
    };
    assert!(worker(r#"["*"]"#).is_empty());
    assert_eq!(
        worker(r#"["127.0.0.1:9000"]"#),
        ["127.0.0.1:9000".parse().unwrap()]
    );
}
