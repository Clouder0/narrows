check:
    scripts/check-public.sh
    cargo fmt --all --check
    cargo clippy --all-targets --locked -- -D warnings
    cargo test --locked
    python3 -B scripts/test-skew.py
    cargo build --locked --bin narrows
    python3 -B bench/check.py
    fuzz/build.sh

audit:
    cargo deny --locked check

vectors:
    cargo test --locked --lib vectors

vectors-tuned:
    NARROWS_TEST_SMALL_QUEUES=1 cargo test --locked --lib vectors

vectors-update:
    NARROWS_UPDATE_VECTORS=1 cargo test --locked --lib vectors

[positional-arguments]
bench scenario='quick' *options:
    cargo build --locked --release --bin narrows
    python3 -B bench/run.py "$@"

# Requires cargo-zigbuild, Zig and rustup target add <target>.
[positional-arguments]
release target='x86_64-unknown-linux-gnu' allocator='system':
    #!/usr/bin/env bash
    set -eu
    case "$2" in
        system) features=() ;;
        mimalloc|jemalloc) features=(--features "$2") ;;
        *) echo "expected system, mimalloc or jemalloc" >&2; exit 2 ;;
    esac
    cargo zigbuild --locked --release --bin narrows --target "$1" "${features[@]}"

# Fuzz one parser target for SECONDS (wire, inner, outer, relay, store, hints,
# config, http, upstream). Needs cargo-fuzz. `just check` only builds them
# (fuzz/build.sh).
fuzz target seconds:
    fuzz/run.sh {{target}} {{seconds}}
