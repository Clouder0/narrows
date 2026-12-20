# Narrows

Narrows carries LLM API requests and streaming responses over a bandwidth-limited
WAN. The relay reuses parts of previous requests for the same tenant. The inner
checks the entire reconstructed body before releasing the last byte to the
upstream. SSE responses travel back in a lossless compressed representation.

```text
HTTP client → relay ── mTLS ── outer ── two WAN lanes ── inner → HTTP upstream
```

Arrows show request direction. The inner dials both WAN lanes to the outer.
See the [glossary](docs/glossary.md) for wire and storage terms.

## Run the three roles

Use the same `narrows` executable everywhere. Build it with
`cargo build --locked --release --bin narrows` or use the release archive.
Copy the three files in `examples/` and edit them for your deployment.
Each service accepts one TOML path. Relative paths in TOML use the process
working directory. Unknown fields are rejected.

1. In [outer.toml](examples/outer.toml), set the relay and WAN listeners.
   Configure the relay-facing server certificate and the CA for relay clients.
2. In [inner.toml](examples/inner.toml), set the WAN address of the outer.
   Use WAN mTLS on both ends unless you already have an authenticated,
   encrypted tunnel. The examples use loopback addresses with tunnel mode.
   Create the store directory with mode 0700 on a dedicated volume. The store
   temporarily holds request content. Restrict upstream targets with the
   IP and port allowlist. An empty list permits any upstream.
3. In [relay.toml](examples/relay.toml), supply the client certificate, key
   and CA for the outer. The configured host must match its certificate.
   Point every route to a target permitted by the inner. The example allowlist
   permits the loopback route only. Keep the HTTP listener on a trusted network.

Run each command as a separate service, starting with the outer.

```sh
narrows outer outer.toml
narrows inner inner.toml
narrows relay relay.toml
```

The relay accepts HTTP/1.1 and h2c with prior knowledge. It forwards credentials
and streams responses. A full or disconnected link returns 503 with Retry-After.
WebSocket upgrades receive 426. The relay can also be embedded with
`narrows::relay::Relay`.

Use `narrows check --help` for a synthetic upstream and relay probe.
`narrows dump` reads decrypted, decompressed frames from stdin after h2
removal and prints frame metadata only. Every command accepts `--help`
and `--version`.

## Linux release builds

The executable uses the system allocator by default. Select one Rust
global allocator with Cargo feature `mimalloc` or `jemalloc`. The library
leaves allocator selection to the embedding application.

For cross builds install Zig, cargo-zigbuild and the Rust target. The
`just release <target> [system|mimalloc|jemalloc]` recipe builds the locked
release binary for x86_64 or aarch64. Use `linux-gnu` for dynamic glibc
or `linux-musl` for static musl. For example, from the repository root

```sh
rustup target add aarch64-unknown-linux-musl
just release aarch64-unknown-linux-musl mimalloc
file target/aarch64-unknown-linux-musl/release/narrows
```

## Formats

Wire version 1 includes the optional OPEN session field. Start with a fresh
inner volume and relay hint path. All peers must use matching formats: HELLO
carries a fingerprint of the golden wire vectors, and a peer built with any
other wire bytes is refused at HELLO with one logged error.
The relay can recover from a missing hint snapshot without losing correctness.
The inner parent handles SIGHUP by handing the store to a new worker with the
same settings. Restart services to apply changes to TOML.

## Development

Use x86_64 Linux with rustup, a C/C++ toolchain, CMake, pkg-config, just and cargo-deny.
Run `rustup toolchain install` in the checkout to install the pinned Rust toolchain.
Tests need loopback, signals, `/proc` and a filesystem supporting `fallocate`.

- The source tree’s `bench/README.md` covers `just bench quick` and core placement.
- `just check` runs rustfmt, Clippy and the default test suite.
- `just vectors` runs only the protocol and disk byte checks from that suite.
  `just vectors-tuned` repeats them with smaller queues and batches.
- `just vectors-update` rewrites the fixtures for an intentional format change.
  Review `git diff -- tests/vectors` and rerun `just vectors` before committing.
- `just audit` checks sources, licenses, bans and RustSec advisories.
  CI checks the first three on each PR and main push, and advisories weekly.

To cut a release, tag the tested commit `vX.Y.Z` and push the tag. Download
the GNU x86_64 archive (one binary, three examples, glossary and licenses) and `SHA256SUMS` from the Release workflow artifact.
To reproduce it locally, run `scripts/package.sh X.Y.Z` at that commit with
Bash, Git, jq, GNU coreutils, GNU tar and gzip. Verify the archive with
`(cd dist && sha256sum -c SHA256SUMS)`.
