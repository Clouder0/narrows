#!/bin/sh
# Narrows is a standalone public project. Fail on tracked files that name a
# private repository, cite an outside task tracker's ids or carry a path
# from a developer's machine. The character classes keep the patterns from
# matching this file.
set -eu
cd "$(dirname "$0")/.."
status=0
git grep -n -E '[Bb]ad[j]ack|BAD[J]ACK|T-[0-9]{3}|/h[o]me/|/var/tmp/bad[j]ack' || status=$?
case $status in
0)
    echo "check-public: state the reason in place instead of the references above" >&2
    exit 1
    ;;
1) ;;
*) exit "$status" ;;
esac
