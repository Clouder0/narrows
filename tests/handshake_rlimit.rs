//! The handshake pool keeps the size its configuration was validated at,
//! even if the open file limit is raised before the service starts. Alone
//! in its binary: it changes the process's open file limit.
pub mod support;
use rustix::process::{Resource, Rlimit, getrlimit, setrlimit};

// A relay connection's decoders at the largest window_log: 6 MiB + 8 MiB.
const RELAY_CONNECTION: u64 = 14 << 20;

#[tokio::test]
async fn raising_nofile_after_validation_keeps_the_validated_pool() {
    let tls = support::localhost_tls();
    let hard = getrlimit(Resource::Nofile);
    assert!(hard.maximum.is_none_or(|max| max >= 1024), "{hard:?}");
    setrlimit(
        Resource::Nofile,
        Rlimit {
            current: Some(32),
            ..hard
        },
    )
    .unwrap();
    let mut limits = narrows::OuterLimits::default();
    limits.memory_bytes = 55 << 20;
    // 16 places (half of 32 files) leave 54 MiB for transfers.
    let config = narrows::OuterConfig::new(tls(), None, limits, narrows::Compression::for_relay())
        .expect("valid at 32 open files");
    // An embedder raising the limit before starting the service.
    setrlimit(
        Resource::Nofile,
        Rlimit {
            current: hard.maximum,
            ..hard
        },
    )
    .unwrap();
    let report = narrows::OuterService::new(config).report();
    assert_eq!(report.status["handshakes"]["limit"], 16);
    // The transfer budget validated (OuterMemory::MIN) holds one relay
    // connection at window_log 23 in `connections`.
    let connections = &report.status["budgets"]["connections"]["limit_bytes"];
    assert!(
        connections.as_u64().unwrap() >= RELAY_CONNECTION,
        "{connections}"
    );
}
