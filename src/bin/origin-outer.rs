mod common;
const USAGE: &str = "usage: origin-outer PUBLIC_IP:PORT RELAY_CA.pem OUTER.pem OUTER.key WAN_TUNNEL_IP:PORT --tunnel
       origin-outer PUBLIC_IP:PORT RELAY_CA.pem OUTER.pem OUTER.key WAN_IP:PORT WAN_CA.pem WAN.pem WAN.key
Relays (gateway nodes) connect to PUBLIC_IP:PORT with TLS 1.3 client certificates issued by RELAY_CA.
--tunnel: accept plaintext h2 on the local tunnel address only. Otherwise the inner must present a WAN_CA client certificate.
Environment: ORIGIN_MBPS (cross-border cap, default 30), ORIGIN_WAIT_MS (FULL threshold, default 100),
ORIGIN_BIG_PERCENT (minimum upload share, default 30), ORIGIN_CANCEL_MIB and ORIGIN_CANCEL_MS
(finish cancelled uploads within either limit, defaults 1 and 1000), ORIGIN_ZSTD=LEVEL/WINDOW_LOG (default 5/20).
Runbook: deploy/origin-link/outer.md";
use narrows::{Settings, Tls, serve_outer};
#[tokio::main(flavor = "current_thread")]
async fn main() -> Result<(), common::Error> {
    narrows::cli::answer(USAGE);
    let compression = common::setup(Settings::default().compression)?;
    let args: Vec<_> = std::env::args().skip(1).collect();
    let [bind, ca, cert, key, wan, rest @ ..] = args.as_slice() else {
        return Err(USAGE.into());
    };
    let relay = Tls::load(ca, cert, key)?;
    let tls = match rest {
        [mode] if mode == "--tunnel" => None,
        [ca, cert, key] => Some(Tls::load(ca, cert, key)?),
        _ => return Err(USAGE.into()),
    };
    let listener = tokio::net::TcpListener::bind(bind.parse::<std::net::SocketAddr>()?).await?;
    let wan = tokio::net::TcpListener::bind(wan.parse::<std::net::SocketAddr>()?).await?;
    println!("{}\n{}", listener.local_addr()?, wan.local_addr()?);
    let mut settings = Settings {
        compression,
        ..Default::default()
    };
    if let Ok(rate) = std::env::var("ORIGIN_MBPS") {
        settings.rate = rate.parse::<u32>()? as usize * 125000;
    }
    if let Ok(ms) = std::env::var("ORIGIN_WAIT_MS") {
        settings.max_wait = std::time::Duration::from_millis(ms.parse()?);
    }
    if let Ok(percent) = std::env::var("ORIGIN_BIG_PERCENT") {
        settings.big_percent = percent.parse()?;
    }
    if let Ok(mib) = std::env::var("ORIGIN_CANCEL_MIB") {
        settings.cancel_bytes = (mib.parse::<u32>()? as usize) << 20;
    }
    if let Ok(ms) = std::env::var("ORIGIN_CANCEL_MS") {
        settings.cancel_time = std::time::Duration::from_millis(ms.parse()?);
    }
    Ok(serve_outer(listener, relay, wan, tls, settings).await?)
}
