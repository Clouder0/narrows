#!/usr/bin/env bash
# Usage: fuzz/run.sh TARGET SECONDS. Run one target on its committed corpus
# plus the golden-vector seeds, then minimise the corpus in place. Run it
# under the host's load lock on a shared machine. Crashes go to artifacts/.
set -euo pipefail
target=$1
seconds=$2
cd "$(dirname "$0")"
scratch=$(mktemp -d "${TMPDIR:-/var/tmp}/narrows-fuzz.XXXXXX")
trap 'rm -r "$scratch"' EXIT
mkdir -p "corpus/$target" "$scratch/seeds" "$scratch/files"
python3 -B seed.py "$target" "$scratch/seeds"
export NARROWS_FUZZ_DIR="$scratch/files"
cargo fuzz run "$target" "corpus/$target" "$scratch/seeds" -- \
    -max_total_time="$seconds" -max_len=8192 -timeout=10 -rss_limit_mb=4096 -malloc_limit_mb=1024 -print_final_stats=1
cargo fuzz cmin "$target" "corpus/$target"
