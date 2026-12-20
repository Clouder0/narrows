#![no_main]
//! The request fields the relay reads: route, tenant and session selection,
//! hop-by-hop removal and the target authority. hyper owns HTTP framing.
include!("common.rs");

const CONFIG: &str = r#"
listen = "127.0.0.1:8080"
outer = "127.0.0.1:7443"
memory_bytes = 1073741824
max_body_bytes = 67108864
tenant_header = "x-tenant-key"
session_header = "x-session-id"
[tls]
ca = "ca.pem"
cert = "relay.pem"
key = "relay.key"
[[routes]]
host = "api.example.org"
prefix = "/v1/"
target = "https://upstream.example.org:443"
[[routes]]
prefix = "/"
target = "http://127.0.0.1:9000"
"#;

libfuzzer_sys::fuzz_target!(|data: &[u8]| {
    static RELAY: std::sync::OnceLock<config::relay::Config> = std::sync::OnceLock::new();
    let relay = RELAY.get_or_init(|| config::relay::Config::parse(CONFIG).unwrap());
    // First line: method and URI. Then one "name: value" header per line.
    let mut lines = data.split(|&b| b == b'\n');
    let Some(head) = lines.next() else { return };
    let mut head = head.splitn(2, |&b| b == b' ');
    let (Some(method), Some(uri)) = (head.next(), head.next()) else {
        return;
    };
    let mut request = http::Request::builder()
        .method(method)
        .uri(uri);
    for line in lines {
        if let Some(colon) = line.iter().position(|&b| b == b':') {
            request = request.header(&line[..colon], line[colon + 1..].trim_ascii());
        }
    }
    let Ok(request) = request.body(()) else { return };
    let (mut parts, ()) = request.into_parts();
    let _ = relay.route(&parts.uri, &parts.headers);
    narrows::relay::strip_hop_headers(&mut parts.headers);
    let _ = relay.tenant(&parts.headers);
    let _ = relay.session(&parts.headers);
    if let Ok(text) = std::str::from_utf8(uri) {
        let _ = text.parse::<narrows::relay::Target>();
    }
});
