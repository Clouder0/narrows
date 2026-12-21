## Benchmarks

Run `just bench [quick|scale|protocols|link]` on Linux with Python 3.14 (including compression.zstd), taskset, OpenSSL, /proc and fallocate.
Each run prints JSON and a table, appending the JSON to `bench/results/<UTC-date>-<HEAD>.jsonl`. Binary SHA-256s identify the actual builds.
Use `--seed 335`, `--rpm N` per relay or repeated `--cores driver=8,10 --cores inner=12 --cores relay0=14`. Other roles are upstream, outer and relay1–3.
Allow five physical cores (eight for scale). On shared hosts run the entire command under the host load lock. The driver checks physical cores within its inherited CPU affinity. Set `NARROWS_LOAD_FD` to an inherited lock descriptor to pass it to child services. Set `NARROWS_TEST_DIR` to choose scratch space (default `/var/tmp`). Busy rows give Unix time and CPU % in busy_cpus order including siblings.

* **quick** runs three timed rounds on fresh stacks. Add `--baseline DIR` for ABABAB with a compatible `narrows` executable in DIR as A and this build as B. Compare paired timings against within-build spread. The [counter check](#baseline-counters) runs after the timed rounds.
* **scale** offers 3,600 RPM each to 1/2/4 independent relays on one tenant and one outer/inner. Sessions stay on one relay. The shared tenant routes all requests to one WAN lane.
* **link** runs inner and its upstream in a separate [netlab](netlab.py) host, across a 50 ms RTT, 30 Mbps link shaped by kernel netem on a router namespace, with BBR and the production TCP settings on both ends. Rows list netlab's link checks per pass; a failed check is a `profile_mismatch` and the run exits 1. Without unprivileged user namespaces it says which sysctl to change and falls back to an asyncio byte pacer (`shaping=pacer`), which shows behaviour but cannot judge link targets. Other scenarios use loopback with a 1 Gbps outer cap.
* **protocols** compares Chat, Messages and Responses with identical generated text, each against plain zstd on its own SSE. Responses uses the larger Codex requests, so compare only response bytes across protocols.

See [load and working set](comparison.md#load-and-working-set) for throughput, latency, service memory and delivery under load.

See the [project comparison](comparison.md#comparing-complete-relays) for real relay programs on two workloads and the [four-way WAN comparison](comparison.md) for direct HTTP, plain zstd, a previous-body dictionary and Narrows over two netlab profiles.

### Baseline counters

With `--baseline`, any unexpected change in the serial replay exits 1 after the report is saved.
For example, `just bench quick --baseline /path/to/base --expect-change relay.up_bytes,wan.up_bytes`
allows the two uplink totals to change. A lost hit or a different disk total still fails.
The table lists each changed field with both values and whether it was expected.
JSON records the same differences in `counter_changes` and keeps `equal_counters` false even for expected changes.

Use exact field names. Byte counts use integer totals before division by requests or tokens.

* `relay.up_bytes`, `relay.ir_bytes`, `relay.plain_bytes`, `wan.up_bytes`, `wan.ir_bytes`, `wan.plain_bytes`
* `hits`, `base`, `miss`, `full_resends`, `delta_tokens` (shared across hops), `disk_bytes`

The workload must match. Each arm must independently pass the hop, log and content checks.
Live downlink and disk measurements, timings and process samples can vary.

### Workload and measurements

The [generator](corpus/__init__.py) uses no captures. Target means are 471/1437/1103 KiB per request and 7/27.6/43 KiB growth for CC, Codex and CC with images.
Each session starts mid-context, grows for 32 calls with read tools, generated code and optional base64 PNGs. One synthetic token is four characters. Each SSE has 512 text deltas in four bursts spaced 4 ms apart.
RPM includes cold calls and drain. A turn waits for its predecessor. Rebuild MiB/s is verified request body bytes delivered over the full path window, including pacing.
First/end are client milliseconds to first body byte/completion over fresh HTTP/1.1. Added p50/p99 are nearest ranks of paired differences against direct replay at observed starts. JSON includes replay start skew relative to the first request.
CPU is Linux process core-seconds per 1k calls on that role. Inner listener and worker share cores and appear separately. RSS is a 50 ms sample mean/peak.
A separate mTLS tap replay counts wire v1 frames, issuing one request at a time in offer order. The relay hop is relay–outer, WAN is outer–inner (two h2c lanes). Up B/req includes control and retries, excluding setup and transport headers.
Hits count successful COPY requests. BASE and MISS count replies. Full resends count complete literal retries after MISS. The upstream checks request SHA-256 and the driver compares every SSE byte.
Live down B/token counts compressed h2 DATA including controls during replay. LOAD and the number of frames ready per batch vary with scheduling.
Strict IR B/token reorders captured responses by key per connection, renumbers streams, rejoins DELTAS and flushes zstd once per response, excluding controls. Plain uses identical order, flushes, 1 MiB window and level (relay 5, WAN 3).
Disk B/req counts replay DATA and VERSION journal appends with headers. Live disk measures concurrent rounds, including layout-dependent compaction and time-dependent TOUCH records. Both exclude preallocation, snapshots and filesystem overhead.
`just check` ends with [check.py](check.py): two tenants, twelve concurrent 1 MiB uploads, a 100 MB request, a slow upload and small requests over a netlab link, in about 15 s. It fails on 3c3c48a's uplink stall and without the equal-share admission rule.
Run `python3 -B bench/test_bench.py` for accounting checks and `python3 -B bench/test_netlab.py` for netlab's checks and counter-examples (needs iperf3).
`python3 -B bench/netlab.py calibrate 150/1/200` measures one link's cubic and BBR receiver throughput (RTT ms/loss %/Mbit/s, or a profile name). Short runs on shared cores measure regressions. Capacity planning needs separate sustained runs.

History for `1a5e8a3` used concurrent counter replay. New rows mark serial replay in `counter_replay` to stabilize compaction and stream IDs.

Historical binary hashes are keyed by role (relay, outer, inner). New runs record the single narrows executable. Both use relay and wan for hop counters.

### Per-role profile

[profile/profile.py](profile/profile.py) runs one shape on a fresh loopback stack and prints each role's core-ms per MB of request body, per event and per request, with faults and context switches (the inner and its worker share one core and are counted per process): `upload` (cold 32 MiB bodies), `hits` (corpus sessions, mostly COPY), `small` (32 KiB), `long` (31 replies of 2,052 SSE events at once) and `sparse` (events mostly alone). Run it under the host load lock; compare builds by alternating `--bins` ABABAB. `--perf` reruns it under one `perf record` that samples only the measured window; build a frame-pointer copy for stacks (see the script's header). [profile/stacks.py](profile/stacks.py) then splits each role's samples into stages (kernel net, runtime, zstd, TLS, h2, hashing, copies and allocation). `--strace` counts syscalls over each process's lifetime. narrows makes itself non-dumpable, so both start the process rather than attach to it.
