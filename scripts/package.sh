#!/usr/bin/env bash
# Build the release archive and its checksum from the tagged checkout.
set -euo pipefail
umask 022
cd "$(dirname "$0")/.."

if [[ $# -lt 1 || $# -gt 2 || ! $1 =~ ^[0-9][a-zA-Z0-9.+-]*$ ]]; then
    echo "usage: scripts/package.sh <version> [target]" >&2
    exit 2
fi
version=$1
target=${2:-x86_64-unknown-linux-gnu}
case "$target" in
    x86_64-unknown-linux-gnu|x86_64-unknown-linux-musl|aarch64-unknown-linux-gnu|aarch64-unknown-linux-musl) ;;
    *) echo "unsupported target: $target" >&2; exit 2 ;;
esac
name="narrows-$version-$target"
mkdir -p dist
stage=$(mktemp -d dist/.package.XXXXXXXX)
trap 'rm -r -- "$stage"' EXIT
root="$stage/$name"
mkdir -p "$root/bin" "$root/examples" "$root/docs"

export NARROWS_VERSION="$version"
SOURCE_DATE_EPOCH=$(git log -1 --format=%ct)
export SOURCE_DATE_EPOCH
# Keep checkout, registry and Rust source paths out of panic locations.
sysroot=$(rustc --print sysroot)
printf -v CARGO_ENCODED_RUSTFLAGS '%s\037%s\037%s' \
    "--remap-path-prefix=$PWD=/narrows" \
    "--remap-path-prefix=${CARGO_HOME:-$HOME/.cargo}=/cargo" \
    "--remap-path-prefix=$sysroot=/rust"
export CARGO_ENCODED_RUSTFLAGS

# Select the fresh executable from Cargo, even with a custom target directory.
bin=$(cargo build --locked --release --bin narrows --target "$target" --message-format=json-render-diagnostics |
    jq -er 'select(.reason == "compiler-artifact" and .target.name == "narrows" and .target.kind == ["bin"]) | .executable')
install -m 0755 "$bin" "$root/bin/narrows"
if [[ $("$bin" --version) != "$version" ]]; then
    echo "wrong version in $bin" >&2
    exit 1
fi
"$bin" --help >/dev/null
for command in relay outer inner dump check; do
    "$bin" "$command" --help >/dev/null
done
install -m 0644 LICENSE-APACHE LICENSE-MIT README.md README.zh-CN.md "$root/"
install -m 0644 docs/{glossary,configuration,metrics,operations}.md "$root/docs/"
mkdir -p "$root/docs/zh-CN"
install -m 0644 docs/zh-CN/{glossary,configuration,metrics,operations}.md "$root/docs/zh-CN/"
mkdir -p "$root/docs/design"
install -m 0644 docs/design/{observability,uplink}.md "$root/docs/design/"
install -m 0644 examples/{relay,outer,inner}.toml examples/{grafana.json,prometheus-rules.yml} "$root/examples/"

tar --sort=name --owner=0 --group=0 --numeric-owner --mtime="@$SOURCE_DATE_EPOCH" \
    -C "$stage" -cf - "$name" | gzip -n > "$stage/$name.tar.gz"
mv "$stage/$name.tar.gz" dist/
(cd dist && sha256sum "$name.tar.gz" > SHA256SUMS)
echo "dist/$name.tar.gz"
