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

Each command saves rows to the printed path in bench/results and resumes a
partial file for that date and commit. A failed
delivery prints FAILED, records the failure and lets the other arms finish.
The command exits 2 if any delivery failed. A harness or network verification
error stops the command. Keep one complete set of 24 rows per report input.
To regenerate the published tables from the recorded runs, use Bash.

```bash
python3 -B bench/project_report.py \
  bench/results/2026-12-21-9c9f3ead1d2c-linear-{link,loss}.jsonl \
  bench/results/2026-12-21-9c9f3ead1d2c-branches-link.jsonl bench/results/2026-12-21-9c9f3ead1d2c-branches-loss.jsonl
```

Both corpora use harness `9c9f3ead1d2c`. During development, late
control packets could cross netlab's sequential interface and qdisc
reads in a short run. We discarded those trials. The driver now closes
both peers and waits for empty queues and stable sender counts before
netlab verification. The measured TX snapshots precede this cleanup.
No network check was relaxed.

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
  The harness also enables vision and a 1024k context on the model.
  The gateway can intentionally transform requests, so a byte mismatch
  here does not establish a broken dictionary codec.
* Narrows uses the [link stack](stack.py) at `231b92cacf43`, with the outer
  rate set to the profile and two HTTP/2 WAN lanes using mTLS. The local
  relay hop also uses mTLS. The earlier codec experiment used h2c in
  tunnel mode on the isolated link. This is a later build than the four-path codec comparison.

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
Connections made before the drive are excluded. This can include
Portway discovery, which runs in the background.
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
  The largest pass in the reuse comparison has 100,002,501 bytes, with a minimum cut of
  2 KiB except the final fragment of each call.
* ctx-delta-relay exposes `mode_delta_total` and `miss_retries_total`.
* llm-dedup-relay reports decoded dictionaries and 409 fallbacks in the
  service log. Its client chooses one previous body by authorization and path.
* No successful byte-exact measurement means no reported reuse rate.

## Load ladder

Build and export the same paths as for the project runs. Under the load
lock run `python3 -B bench/load.py`. It runs the 20 MB case first,
then the concurrency ladder and the fast-link saturation sweep. It
appends each complete point and can resume a partial same-day file with
the same commit and binaries. Exit 2 means at least one delivery failed.
Use a new file for a fresh run. The ctx-delta-relay default cap is
16 MiB. The [default-cap probes](results/2026-12-21-47c2f669a989-default-cap.jsonl)
failed on upload, before reaching the fixture. The 20 MB table uses
`--max-body-mb 20` at both ends for this one case. See its [deployment guide](https://github.com/AzurCrystal/ctx-delta-relay/blob/a3390afe7c5536a6b0f1b1e98e8b5eb212bdd041/docs/DEPLOYMENT.md).

```bash
python3 -B bench/load_report.py bench/results/2026-12-21-9c9f3ead1d2c-load.jsonl
python3 -B bench/load_report.py bench/results/2026-12-21-9c9f3ead1d2c-load.jsonl --detail
python3 -B bench/test_load.py
```

We offer eight growing calls per session, the first eight turns of the
existing seed-335 generator. Shape cycles through CC, Codex and image,
starting with CC. One session is CC only. Different session counts thus
also have slightly different request mixes. The large test uses a single
fresh Messages body filled with generated code to exactly 20,000,000
bytes, sent on the fast link. The CPU clocks and wire counters bracket
the drive. Cache queries are outside both windows.

The schedule is open-loop. Every arrival has a preassigned time, evenly
spaced across sessions. Each session has a FIFO and one HTTP client at a
time so a dependent turn never passes its predecessor. No arrivals are
dropped to catch up. We drain all queued calls. The raw tuple per request
is [due from start, queue delay, first from due, end from due] in seconds.
On error queue is null and first contains the reason. Achieved RPM counts
successful responses divided by the greater of the scheduled window and
elapsed time through final completion. The HTTP client has a 20 s socket
timeout. No extra client retries are added.

Each session has a distinct synthetic Authorization, x-tenant, x-session
and x-session-id. Narrows uses one relay and outer, with x-tenant for
isolation. Portway, ctx-delta-relay and llm-dedup-relay see distinct
authorization scopes where supported. reply9842, Claude TX Saver and
TokZip retain their ordinary shared instances. The codec baselines have
one pre-opened WAN connection per session in a pool. Each conversation
has its own previous body in the dictionary baseline. The split service
architectures use different numbers of processes. Each service pair has
the same core budget. A single edge process can
use two cores. Narrows splits them between relay and outer. All receivers
have one core, shared by inner and worker for Narrows and by Caddy and
the receiver for llm-dedup-relay. The generator and origin each have their
own core.

The saturation probe starts at 960 RPM, halving down to 120 if needed to
find a sustainable reference. It then doubles up to seven times. Both
passes must sustain a point and its mean p99 must stay below twice the
reference. The report uses rates from the same 16-session ladder where
they coincide. These short bursts include cold first turns, and the
reference p99 can itself include queuing. Compare the raw p99 values
before using the rate as a planning number.

The published load rows were taken with the single-point driver at
`9c9f3ead1d2c`. When a throughput shortfall came first, we collected
additional rate pairs with that same driver through the p99 threshold.
The current sweep does that automatically. To reproduce an individual
pass, set `NARROWS_BINS` to the absolute directory with the release
binary and run e.g. `python3 -B bench/load.py narrows link 64 3840`.
A width of 0 selects the 20 MB case. The sender and receiver clocks
exclude the readout of cache statistics. For the load tests only, direct,
zstd and dictionary use plain HTTP on the isolated link. All clients
advertise gzip, as in the other project comparisons.
