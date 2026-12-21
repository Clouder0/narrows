# Reproducing the relay measurements

See the [tables and scope](comparison.md#comparing-complete-relays).
The [driver](projects.py) records the revision and executable hashes.
The [adapters](peers.py) are the exact commands and configurations used.
All local keys, certificates and tokens are synthetic. The programs have no
route to the public Internet. Each program sees its own empty state directory,
a private PID namespace and the lab network for its side. Caddy runs in the
far network namespace. No host CA or DNS settings change.

## Run

Use Linux x86-64 with Python 3.14 including compression.zstd, a release build
of Narrows, the [usual netlab tools](README.md), bubblewrap, OpenSSL and Caddy.
The recorded runs used Rust 1.100.1, Go 1.27.5, Git 2.56.1, Caddy 2.11.7,
Python 3.14.10 and zstandard 0.26.0. The build helper assumes the Arch Linux
layout with Go and uv on /usr/bin, rustup, system CA certificates and a Git
version supporting clone --revision. Review third-party sources and use a
disposable build host. Allow several GiB for clones and build caches.

```bash
cargo build --release --locked --bin narrows
export RELAY_SOURCES="$PWD/../relay-sources"  # fresh directory outside this checkout
bench/build-projects.sh
python3 -B bench/test_projects.py
# Under the host load lock on five physical cores, with NARROWS_LOAD_FD if applicable
python3 -B bench/projects.py linear link
python3 -B bench/projects.py linear loss
python3 -B bench/projects.py branches link
python3 -B bench/projects.py branches loss
```

Every command appends to the printed path in bench/results. A failed
delivery prints FAILED, records the failure and lets the other arms finish.
The command exits 2 if any delivery failed. A harness or network verification
error stops the command. Keep one complete set of 24 rows per report input.
To regenerate the published tables from the recorded runs, use Bash.

```bash
python3 -B bench/project_report.py \
  bench/results/2026-12-21-92fcad6f1e08-linear-{link,loss}.jsonl \
  bench/results/2026-12-21-9f4116389c35-branches-link.jsonl bench/results/2026-12-21-eda05dbb5ebd-branches-loss.jsonl
```

The linear runs used harness `92fcad6f1e08`. The 50 ms branch runs and extra
vision checks used `9f4116389c35`, and the 150 ms branch runs used
`eda05dbb5ebd`. The Narrows executable was unchanged.
In the first branch series a late burst crossed netlab's sequential
verification reads (514 ingress packets vs 520 handled). We discarded
the series and added a wait for empty queues and stable sender counts
before verification. In the first lossy branch pass the counters still
moved between reads (583 vs 586). We discarded that pass and now close
the peers before waiting for a quiet link. Both changes are outside the
timed snapshots. No network check was relaxed. For the extra vision check only, use
`NARROWS_BINS=target/release python3 -B bench/projects.py linear link magpie`
and repeat with loss. The single-arm invocation emits the raw result to
stdout. Its `passed` field records the verdict.

## Builds and options

The [build script](build-projects.sh) uses [fixed revisions](projects.py).
The three Rust builds use `cargo build -j3 --locked --release --offline`
after fetching dependencies. Go builds disable CGO and run offline after
module download. Runtime settings use the defaults except for addresses,
temporary storage, fixture identity and the settings below.

* [reply9842](https://github.com/jixoai/reply9842/tree/fd7ebaa323bb26c53e1f120d017919b4e74d4564)
  uses `go build -o /out/ ./cmd/cli ./cmd/server`. One direct route,
  stock dcz2 and stream compression. Set `-transport tcp` for BBR and TLS.
  In a preliminary run, auto selected QUIC and failed netlab's single-packet
  check (337 delayed skbs vs 618 packets). We discarded that network profile.
* [Portway](https://github.com/rath/portway/tree/2490a97ae36f8b60c85e60ada9bfa86352895fd1)
  uses one sender and `portway receive` with single-upstream TOML. Built
  from the December 18 main revision. Automatic negotiation, DCZ and
  response coding are on. Origin compression stays off for the plain
  checking server. The private WAN models its tunnel without encryption.
* [TokZip](https://github.com/wangwingzero/tokzip/tree/7111119e77870d9a4ab89d9c978f6e7d95cd12e7)
  uses `go build -o /out/ ./cmd/tokzip-client ./cmd/tokzip-server`,
  the direct configuration with one default relay and `satellite-lossless`
  mode, no image changes. The test client uses CONNECT for fixture.test.
  Only this synthetic name is configured. The origin also uses TLS.
  We require every request to have used the relay.
* [Claude TX Saver](https://github.com/mohsenyz/claude-tx-saver/tree/a705c184aad3cc46e8b90013b0ad2868fb821c65)
  uses client and server modes with relay HTTPS, the supplied CA and
  `--upstream` pointing at the fixture.
* [ctx-delta-relay](https://github.com/AzurCrystal/ctx-delta-relay/tree/a3390afe7c5536a6b0f1b1e98e8b5eb212bdd041)
  uses sender and receiver, DELTA_SECRET and plain HTTP on the isolated
  link. Every project gets the same explicit x-session-id, x-session,
  x-tenant and synthetic Authorization. Giving the session ID avoids
  penalising a sender that would otherwise have to infer it.
* [llm-dedup-relay](https://github.com/dyhhhhhh/llm-dedup-relay/tree/410b70ceafb5a8a0cda0d8c9b564b014ba96a9a0)
  uses the stock Python scripts, `uv pip install --only-binary=:all:
  --target .build zstandard==0.26.0` and the documented Caddy routing on
  port 443. The client uses local TLS and direct upstream TLS. The proxy
  setting and optional service-tier injection are null. Default level 19.
  The relay itself opens a new connection for each upload.
* [Remote magpie](https://github.com/yetone/magpie/tree/f6d5f6f0cf9f27937165b0674e0c38ff4d387947)
  uses `go build -o /out/ -tags=nogui,grpcnotrace -trimpath .`.
  Two instances of `magpie serve` share the fixture provider over HTTP.
  We enabled `codex=as-sent` and routed the unchanged model name `bench`
  through a one-member group to `office/fixture/bench`. The fixture serves
  model discovery. The provider supports both Messages and Responses.
  The later harness also enables vision and a 1024k context on the model.
  The gateway can intentionally transform requests, so a byte mismatch
  here does not establish a broken dictionary codec.
* Narrows uses the [link stack](stack.py) at `231b92cacf43`, with the outer
  rate set to the profile and the usual two h2c WAN lanes. The local hop
  uses mTLS. This is a later build than the four-path codec comparison.

## Counters

We check POST method, path and SHA-256, looking up the expected body by
digest if a gateway drops x-bench. Every body is unique. The upstream
records only the synthetic case ID or a rejection with length and digest.
It returns 422 for a mismatch. We also require exactly one matching upstream
delivery per key. The client compares every SSE byte after HTTP framing.
Failed initial calls stop new offers. After the restart the driver continues
through all remaining offers to observe recovery. It never retries a call.

Both hosts use netlab's WAN TCP settings. We read the sender TX counters
just before the drive and on completion, as in the codec comparison.
Connections made during setup are excluded, including Portway discovery.
Handshakes made on demand are included. The branch run includes WAN traffic
during restart, measured between the two drive windows. The wider netlab
verification window also covers setup. Each pass uses fresh namespaces.

* Narrows counts successful COPY requests and MISS resends in relay logs.
* reply9842 counts server `base_hit` and `delta-miss` entries.
* Portway counts `dict_hits` and `dict_misses` on its sender.
* TokZip counts requests with positive `reused_chunks` after repair.
  A 428 triggers recipe or chunk repair. We count these separately from
  whole-body retries. One repair can transfer much of the original body.
* Claude TX Saver exposes the full chunk-set retry warning but no per-call
  hit counter. We give a conservative inferred rate (≥) for this small
  corpus. A shared first 32 KiB guarantees a shared first chunk given
  the 32 KiB cut limit. We count only prior successful batches in the same
  phase, with a cold start on each side of the reset. This assumes the
  acknowledged set fits the 65,536 IDs and the server's 256 MiB cache.
  The entire largest pass has 100,002,501 bytes, with a minimum cut of
  2 KiB except the final fragment of each call.
* ctx-delta-relay exposes `mode_delta_total` and `miss_retries_total`.
* llm-dedup-relay reports decoded dictionaries and 409 fallbacks in the
  service log. Its client chooses one previous body by authorization and path.
* No successful byte-exact measurement means no reported reuse rate.
