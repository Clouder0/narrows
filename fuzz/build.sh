#!/usr/bin/env bash
# Usage: fuzz/build.sh. Build every fuzz target (unoptimised) so a target
# that stops compiling fails `just check`. Only local builds may skip
# when the pinned nightly or cargo-fuzz is missing.
set -euo pipefail
cd "$(dirname "$0")"
channel=$(sed -n 's/^channel = "\(.*\)"$/\1/p' rust-toolchain.toml)
missing() {
    if [[ ${GITHUB_ACTIONS:-} == true ]]; then
        echo "Cannot build fuzz targets: $1" >&2
        exit 1
    fi
    echo "SKIPPED fuzz build: $1" >&2
    exit 0
}
if ! RUSTUP_AUTO_INSTALL=0 rustup toolchain list | grep -q "^$channel"; then
    missing "toolchain $channel is not installed (rustup toolchain install $channel)"
fi
if ! cargo fuzz --version >/dev/null 2>&1; then
    missing "cargo-fuzz is not installed (cargo install cargo-fuzz)"
fi
cargo fuzz build --dev
echo "fuzz build: all targets compiled with $channel"
