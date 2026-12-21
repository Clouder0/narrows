#!/usr/bin/env bash
# Usage: fuzz/build.sh. Build every fuzz target (unoptimised) so a target
# that stops compiling fails `just check`. Skips, and says so, when the
# pinned nightly or cargo-fuzz is missing: CI has neither.
set -euo pipefail
cd "$(dirname "$0")"
channel=$(sed -n 's/^channel = "\(.*\)"$/\1/p' rust-toolchain.toml)
if ! RUSTUP_AUTO_INSTALL=0 rustup toolchain list | grep -q "^$channel"; then
    echo "SKIPPED fuzz build: toolchain $channel is not installed (rustup toolchain install $channel)" >&2
    exit 0
fi
if ! cargo fuzz --version >/dev/null 2>&1; then
    echo "SKIPPED fuzz build: cargo-fuzz is not installed (cargo install cargo-fuzz)" >&2
    exit 0
fi
cargo fuzz build --dev
echo "fuzz build: all targets compiled with $channel"
