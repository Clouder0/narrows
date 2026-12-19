## Benchmarks

Run `just bench [quick|scale|protocols|link]` on Linux with Python 3.14 (including compression.zstd), taskset, OpenSSL, /proc and fallocate.
Each run prints JSON and a table, appending the JSON to `bench/results/<UTC-date>-<HEAD>.jsonl`. Binary SHA-256s identify the actual builds.
Use `--seed 335`, `--rpm N` per relay or repeated `--cores driver=8,10 --cores inner=12 --cores relay0=14`. Other roles are upstream, outer and relay1–3.
Allow five physical cores (eight for scale). The shared lab automatically takes its load lock and checks physical cores. Busy rows give Unix time and CPU % in busy_cpus order including siblings.

* **quick** runs three timed rounds on fresh stacks. Add `--baseline DIR` for ABABAB with compatible release binaries in DIR as A and this build as B. Compare counters exactly and paired timings against within-build spread.
* **scale** offers 3,600 RPM each to 1/2/4 independent relays on one tenant and one outer/inner. Sessions stay on one relay. The shared tenant routes all requests to one WAN lane.
* **link** shapes WAN only at 30 Mbps each way and 50 ms RTT with tc netem in a private user/network namespace, falling back to an asyncio byte pacer. Other scenarios use loopback with a 1 Gbps outer cap.
* **protocols** compares Chat, Messages and Responses with identical generated text, each against plain zstd on its own SSE. Responses uses the larger Codex requests, so compare only response bytes across protocols.

The [generator](corpus/__init__.py) uses no captures. Targets from badjack origin-link-2 §§0–1 (historical aggregate means) are 471/1437/1103 KiB per request and 7/27.6/43 KiB growth for CC, Codex and CC with images.
Each session starts mid-context, grows for 32 calls with read tools, generated code and optional base64 PNGs. One synthetic token is four characters. Each SSE has 512 text deltas in four bursts spaced 4 ms apart.
RPM includes cold calls and drain. A turn waits for its predecessor. Rebuild MiB/s is verified request body bytes delivered over the full path window, including pacing.
First/end are client milliseconds to first body byte/completion over fresh HTTP/1.1. Added p50/p99 are nearest ranks of paired differences against direct replay at observed starts. JSON includes replay start skew relative to the first request.
CPU is Linux process core-seconds per 1k calls on that role. Inner listener and worker share cores and appear separately. RSS is a 50 ms sample mean/peak.
A separate mTLS tap replay counts v7 frames, issuing one request at a time in offer order. Edge is relay–outer, WAN is outer–inner (two h2c lanes). Up B/req includes control and retries, excluding setup and transport headers.
Hits count successful COPY requests. BASE and MISS count replies. Full resends count complete literal retries after MISS. The fake checks request SHA-256 and the driver compares every SSE byte.
Live down B/token counts compressed h2 DATA including controls during replay. LOAD and 2 ms batching vary with scheduling.
Strict IR B/token reorders captured responses by key per connection, renumbers streams, rejoins DELTAS and flushes zstd once per response, excluding controls. Plain uses identical order, flushes, 1 MiB window and level (edge 5, WAN 3).
Disk B/req counts replay DATA and VERSION journal appends with headers. Live disk measures concurrent rounds, including layout-dependent compaction and time-dependent TOUCH records. Both exclude preallocation, snapshots and filesystem overhead.
Run `python3 -B bench/test_bench.py` for accounting checks. Short runs on shared cores measure regressions. Capacity planning needs separate sustained runs.

History for `1a5e8a3` used concurrent counter replay. New rows mark serial replay in `counter_replay` to stabilize compaction and stream IDs.
