//! Select a command before starting a runtime or touching any files or sockets.
//! Each role owns its runtime and service lifetime.
#![warn(missing_docs)]
#[macro_use]
#[path = "../../logging.rs"]
mod logging;
mod check;
mod config;
mod listener;
mod relay;

type Error = Box<dyn std::error::Error>;
const VERSION: &str = match option_env!("NARROWS_VERSION") {
    Some(version) => version,
    None => env!("CARGO_PKG_VERSION"),
};
const HELP: &str = "usage: narrows <relay|outer|inner|dump|check> [arguments]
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
        ("check", args) => return check::run(args),
        ("inner", [flag, store, ms, addrs @ ..]) if flag == "--worker" => {
            return worker(narrows::WorkerConfig {
                store: store.into(),
                upstream_write_ms: ms.parse()?,
                allowlist: addrs.iter().map(|s| s.parse()).collect::<Result<_, _>>()?,
            });
        }
        (role @ ("inner" | "outer" | "relay"), [path]) if !path.starts_with('-') => {
            let text = std::fs::read_to_string(path)?;
            match role {
                "relay" => return relay::run(&text),
                "outer" => return outer(config::outer::parse(&text)?),
                _ => return inner(config::inner::parse(&text)?),
            }
        }
        _ => return Err(help.into()),
    }
    Ok(())
}

#[tokio::main(flavor = "current_thread")]
async fn outer(config: config::outer::Config) -> Result<(), Error> {
    use tokio::net::TcpListener;
    let relay = TcpListener::bind(config.listen).await?;
    let wan = TcpListener::bind(config.wan_listen).await?;
    println!("{}\n{}", relay.local_addr()?, wan.local_addr()?);
    Ok(narrows::serve_outer(relay, wan, config.service).await?)
}

#[tokio::main(flavor = "current_thread")]
async fn inner(config: narrows::InnerConfig) -> Result<(), Error> {
    rustix::process::set_dumpable_behavior(rustix::process::DumpableBehavior::NotDumpable)?;
    Ok(narrows::serve_inner(config, narrows::WorkerMode::Process).await?)
}

#[tokio::main(flavor = "current_thread")]
async fn worker(config: narrows::WorkerConfig) -> Result<(), Error> {
    rustix::process::set_dumpable_behavior(rustix::process::DumpableBehavior::NotDumpable)?;
    Ok(narrows::inner_worker(config).await?)
}
