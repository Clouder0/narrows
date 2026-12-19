mod common;
const USAGE: &str = "usage: origin-inner OUTER_TUNNEL_IP:PORT --tunnel STORE_DIR [GPU_IP:PORT ...]
       origin-inner OUTER_IP:PORT WAN_CA.pem INNER.pem INNER.key OUTER_NAME STORE_DIR [GPU_IP:PORT ...]
--tunnel: dial two lanes to the outer inside an authenticated encrypted tunnel (plaintext h2).
Otherwise mTLS: present the inner client certificate and verify OUTER_NAME (DNS or IP) with WAN_CA.
STORE_DIR: a 0700 directory on the dedicated volume. Optional exact IP:port allowlist.
Without it, the authenticated relay may choose any HTTP or HTTPS upstream.
SIGHUP to the main process hands the store over to a new worker started from the same path.
Environment: ORIGIN_ZSTD=LEVEL/WINDOW_LOG (default 3/20).
ORIGIN_UPSTREAM_WRITE_MS: writer stall limit for HTTPS or public peers (default 1000 ms).
Handbook: deploy/origin-link/README.md";
#[tokio::main(flavor = "current_thread")]
async fn main() -> Result<(), common::Error> {
    narrows::cli::answer(USAGE);
    if std::env::args().nth(1).as_deref() == Some("--worker") {
        rustix::process::set_dumpable_behavior(rustix::process::DumpableBehavior::NotDumpable)?;
        let mut args = std::env::args().skip(2);
        let root = args.next().ok_or("expected STORE_DIR [GPU_ADDR ...]")?;
        let targets = args.map(|s| s.parse()).collect::<Result<_, _>>()?;
        return Ok(narrows::inner_worker(root.into(), targets).await?);
    }
    let compression = common::setup(Default::default())?;
    let args: Vec<_> = std::env::args().skip(1).collect();
    let (addr, tls, args) = match args.as_slice() {
        [addr, mode, rest @ ..] if mode == "--tunnel" => (addr, None, rest),
        [addr, ca, cert, key, name, rest @ ..] => (
            addr,
            Some((narrows::Tls::load(ca, cert, key)?, name.clone())),
            rest,
        ),
        _ => return Err(USAGE.into()),
    };
    let (root, args) = args
        .split_first()
        .ok_or("expected STORE_DIR [GPU_ADDR ...]")?;
    let targets = args.iter().map(|s| s.parse()).collect::<Result<_, _>>()?;
    Ok(narrows::run_inner(addr.parse()?, targets, tls, compression, root.into()).await?)
}
