#!/usr/bin/env bash
# Build the pinned benchmark peers in fresh directories on Linux x86-64.
# Network access is for cloning and dependency fetches. Compile offline.
set -euo pipefail
cd "$(dirname "$0")"
: "${RELAY_SOURCES:?Set RELAY_SOURCES to a fresh absolute directory}"
[[ $RELAY_SOURCES = /* ]]
umask 077
mkdir "$RELAY_SOURCES"
rust=$(dirname "$(dirname "$(rustup which cargo --toolchain 1.100.1)")")
export TMPDIR="$RELAY_SOURCES"
while read -r repo; do
    name=${repo##*/}
    rev=$(python3 -B -c 'import projects, sys; print(projects.PINS[sys.argv[1]])' "$name")
    dest="$RELAY_SOURCES/$name"
    env -i PATH=/usr/bin HOME="$RELAY_SOURCES" GIT_TERMINAL_PROMPT=0 \
        git clone --revision="$rev" --depth 1 "https://github.com/$repo.git" "$dest"
    (
        cd "$dest"
        mkdir .build bin
        if [[ $name = llm-dedup-relay ]]; then
            env -i PATH=/usr/bin HOME="$RELAY_SOURCES" TMPDIR="$RELAY_SOURCES" \
                uv pip install --only-binary=:all: --no-cache --target .build zstandard==0.26.0
            exit
        fi
        box=(bwrap --unshare-all --die-with-parent --new-session
             --ro-bind /usr /usr --symlink usr/lib /lib --symlink usr/lib /lib64
             --symlink usr/bin /bin --proc /proc --dev /dev --tmpfs /tmp
             --ro-bind "$rust" /rust --ro-bind "$PWD" /src --bind "$PWD/.build" /out
             --chdir /src --clearenv --setenv PATH /rust/bin:/usr/bin
             --setenv HOME /out --setenv CARGO_TARGET_DIR /out/target
             --setenv CGO_ENABLED 0 --setenv GOTOOLCHAIN local --setenv GOMAXPROCS 3)
        fetch=(--share-net --ro-bind /etc/ssl /etc/ssl
               --ro-bind /etc/ca-certificates /etc/ca-certificates
               --ro-bind /etc/resolv.conf /etc/resolv.conf)
        case "$name" in
            reply9842|magpie|tokzip)
                if [[ $name != tokzip ]]; then
                    "${box[@]}" "${fetch[@]}" go mod download
                fi
                case "$name" in
                    reply9842) pkg=(./cmd/cli ./cmd/server) ;;
                    tokzip) pkg=(./cmd/tokzip-client ./cmd/tokzip-server) ;;
                    magpie) pkg=("-tags=nogui,grpcnotrace" -trimpath .) ;;
                esac
                "${box[@]}" go build -o /out/ "${pkg[@]}"
                for package in "${pkg[@]}"; do
                    case "$package" in
                        .) cp .build/magpie bin/ ;;
                        ./cmd/*) cp ".build/${package##*/}" bin/ ;;
                    esac
                done
                ;;
            *)
                "${box[@]}" "${fetch[@]}" cargo fetch --locked --target x86_64-unknown-linux-gnu
                "${box[@]}" cargo build -j3 --locked --release --offline
                cp ".build/target/release/$name" bin/
                ;;
        esac
    ) </dev/null
done <<'REPOS'
jixoai/reply9842
rath/portway
wangwingzero/tokzip
mohsenyz/claude-tx-saver
AzurCrystal/ctx-delta-relay
dyhhhhhh/llm-dedup-relay
yetone/magpie
REPOS
