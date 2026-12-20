//! Select a command before starting a runtime or touching any files or sockets.
//! Each role owns its runtime and service lifetime.
#![warn(missing_docs)]
mod admin;
mod check;
mod config;
mod relay;

#[cfg(all(feature = "mimalloc", feature = "jemalloc"))]
compile_error!("choose only one allocator: mimalloc or jemalloc");

#[cfg(feature = "mimalloc")]
#[global_allocator]
static ALLOCATOR: mimalloc::MiMalloc = mimalloc::MiMalloc;

#[cfg(all(feature = "jemalloc", not(feature = "mimalloc")))]
#[global_allocator]
static ALLOCATOR: tikv_jemallocator::Jemalloc = tikv_jemallocator::Jemalloc;

type Error = Box<dyn std::error::Error>;
const VERSION: &str = match option_env!("NARROWS_VERSION") {
    Some(version) => version,
    None => env!("CARGO_PKG_VERSION"),
};
const HELP: &str = "usage: narrows <relay|outer|inner|dump|check|status> [arguments]
Run narrows <command> --help for command details.";
const DUMP: &str = "usage: narrows dump < FRAMES
Reads decrypted and decompressed frames in one direction from stdin.
Prints type, stream ID and length, never payloads.";
fn main() -> Result<(), Error> {
    let args: Vec<_> = std::env::args().skip(1).collect();
    let (command, rest) = args.split_first().ok_or(HELP)?;
    let help = match command.as_str() {
        "--help" | "-h" if rest.is_empty() => HELP,
        "--version" if rest.is_empty() => VERSION,
        "dump" => DUMP,
        "status" => "usage: narrows status HOST:PORT",
        "check" => check::USAGE,
        "relay" => "usage: narrows relay FILE\nSee examples/relay.toml",
        "outer" => "usage: narrows outer FILE\nSee examples/outer.toml",
        "inner" => "usage: narrows inner FILE\nSee examples/inner.toml",
        _ => return Err(HELP.into()),
    };
    match (command.as_str(), rest) {
        (_, [flag]) if flag == "--version" => println!("{VERSION}"),
        (_, [flag]) if matches!(flag.as_str(), "--help" | "-h") => println!("{help}"),
        ("--help" | "-h" | "--version", []) => println!("{help}"),
        ("dump", []) => narrows::dump(std::io::stdin().lock(), std::io::stdout().lock())?,
        ("status", [addr]) => return admin::status(addr),
        ("check", args) => return check::run(args),
        ("inner", [flag, store, ms, memory, addrs @ ..]) if flag == "--worker" => {
            let (memory_bytes, upstream_write_ms) = (memory.parse()?, ms.parse()?);
            let allowlist = addrs.iter().map(|s| s.parse()).collect::<Result<_, _>>()?;
            let mut config = narrows::WorkerConfig::new(store.into(), allowlist);
            config.memory_bytes = memory_bytes;
            config.upstream_write_ms = upstream_write_ms;
            return worker(config);
        }
        (role @ ("inner" | "outer" | "relay"), [path]) if !path.starts_with('-') => match role {
            "relay" => return relay::run(path),
            "outer" => return outer(path),
            _ => return inner(path),
        },
        _ => return Err(help.into()),
    }
    Ok(())
}

#[tokio::main(flavor = "current_thread")]
async fn outer(path: &str) -> Result<(), Error> {
    use tokio::net::TcpListener;
    // The handshake pool is half the soft open file limit: use the hard one.
    use rustix::process::{Resource, getrlimit, setrlimit};
    let files = getrlimit(Resource::Nofile);
    setrlimit(
        Resource::Nofile,
        rustix::process::Rlimit {
            current: files.maximum,
            ..files
        },
    )?;
    let (control, config) = admin::Control::open("outer", path, config::outer::parse).await?;
    let relay = TcpListener::bind(config.listen).await?;
    let wan = TcpListener::bind(config.wan_listen).await?;
    println!("{}\n{}", relay.local_addr()?, wan.local_addr()?);
    control.started()?;
    let server = narrows::OuterService::new(config.service);
    let current = server.clone();
    tokio::select! {
        result=server.serve(relay,wan)=>result?,
        _=control.run(move||current.report(),|next,_|{
            narrows::require_unchanged(&[("listen",config.listen!=next.listen),("wan_listen",config.wan_listen!=next.wan_listen)])?;
            Ok(server.reload(next.service)?)
        })=>{}
    }
    Ok(())
}

#[tokio::main(flavor = "current_thread")]
async fn inner(path: &str) -> Result<(), Error> {
    rustix::process::set_dumpable_behavior(rustix::process::DumpableBehavior::NotDumpable)?;
    let (control, config) = admin::Control::open("inner", path, config::inner::parse).await?;
    control.started()?;
    let server = narrows::InnerService::new(config);
    let current = server.clone();
    tokio::select! {
        result=server.serve(narrows::WorkerMode::Process)=>result?,
        _=control.run(move||current.report(),|next,same|Ok(server.reload(next,same)?))=>{}
    }
    Ok(())
}

#[tokio::main(flavor = "current_thread")]
async fn worker(config: narrows::WorkerConfig) -> Result<(), Error> {
    rustix::process::set_dumpable_behavior(rustix::process::DumpableBehavior::NotDumpable)?;
    Ok(narrows::inner_worker(config).await?)
}
