# Narrows

Narrows carries LLM API requests and streaming responses over bandwidth-limited links. A Rust relay library, an outer server and an inner server work together to reuse repeated request data and compress SSE responses while preserving the original bytes.

Docs coming.

## Run a relay

Start `origin-outer` and `origin-inner` from this checkout. See their `--help` for mTLS and store arguments.
Use a matching inner for non-POST methods and empty bodies. Older inners only accept nonempty POST requests.
Copy [examples/relay.toml](examples/relay.toml) and set your outer address, client identity and routes.

```sh
cargo run --release --bin narrows -- relay --config relay.toml
```

The listener accepts HTTP/1.1 and cleartext HTTP/2 with prior knowledge.
The relay forwards credentials and streams upstream responses unchanged. A full or disconnected link returns 503 with Retry-After.
WebSocket upgrades receive 426. Codex CLI 0.179.0 then switches to HTTP immediately.

## Development

Use x86_64 Linux with rustup, a C/C++ toolchain, CMake, pkg-config, just and cargo-deny.
Run `rustup toolchain install` in the checkout to install the pinned Rust toolchain.
Tests need loopback, signals, `/proc` and a filesystem supporting `fallocate`.

- `just check` runs rustfmt, Clippy and the default test suite.
- `just vectors` runs only the protocol and disk byte checks from that suite.
  `just vectors-tuned` repeats them with smaller queues and batches.
- `just vectors-update` rewrites the fixtures for an intentional format change.
  Review `git diff -- tests/vectors` and rerun `just vectors` before committing.
- `just audit` checks sources, licenses, bans and RustSec advisories.
  CI checks the first three on each PR and main push, and advisories weekly.

To cut a release, tag the tested commit `vX.Y.Z` and push the tag. Download
the GNU x86_64 archive and `SHA256SUMS` from the Release workflow artifact.
To reproduce it locally, run `scripts/package.sh X.Y.Z` at that commit with
Bash, Git, jq, GNU coreutils, GNU tar and gzip. Verify the archive with
`(cd dist && sha256sum -c SHA256SUMS)`.
