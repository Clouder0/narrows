#!/bin/sh
# Narrows is a standalone public project. Fail on tracked files that name a
# private repository, cite an outside task tracker (T-123) or carry a path
# from a developer's machine.
set -eu
cd "$(dirname "$0")/.."
if git grep -n -E '[Bb]adjack|BADJACK|\bT-[0-9]{3}|/home/|/var/tmp/badjack' -- . ':!scripts/check-public.sh'; then
    echo "check-public: state the reason in place instead of the references above" >&2
    exit 1
fi
