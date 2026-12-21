# Four paths across a shaped WAN

On these growing conversations, Narrows at `63f635e50b68` (N1) sent about
98% fewer uplink bytes
than direct HTTP and 95% fewer than plain zstd. The closer comparison is
the previous-body dictionary. Both reused data on **93 of 96** requests
(96.9%). Narrows sent about **6% fewer bytes up and 23–24% fewer down**
than the dictionary, comparing medians. Downlink savings were just **803 and
777 bytes per request** respectively, including changes in framing and ACKs.
The dictionary had slightly lower
median completion times on both links. On the lossy link its slowest
request also finished sooner in all three rounds.

Latency and start gaps are in ms. CPU is core-ms per request. Parentheses
show the range across three runs. See [method and limits](#what-ran)
before extrapolating, especially from p99 or the direct arm.

## 50 ms RTT, 30 Mbit/s, no loss

[Raw runs](results/2026-12-21-ffba58c480ec-compare-link.jsonl)

| Arm | Up B | Down B | First p50 | p99 | End p50 | p99 |
|---|---:|---:|---:|---:|---:|---:|
| direct | 1092576 (1092575…1092579) | 112985 (112395…112989) | 851 (819…869) | 1371 (1224…2246) | 1014 (953…1030) | 1620 (1404…2604) |
| zstd | 500682 | 13673 (13659…13694) | 192 (189…195) | 445 (444…447) | 204 (203…207) | 457 (456…460) |
| dictionary | 23999 | 3330 (3326…3331) | 59 (58…59) | 320 (319…320) | 71 | 332 (331…332) |
| narrows | 22562 (22521…22632) | 2527 (2509…2528) | 61 | 312 (249…342) | 73 (73…74) | 325 (263…356) |

| Arm | Edge CPU | Far CPU | Edge proxy | Far proxy | RPM | Hits / 96 |
|---|---:|---:|---:|---:|---:|---:|
| direct | 1.50 (1.05…1.95) | 32.48 (29.21…32.86) | 0.00 | 0.00 | 165 (165…166) | — |
| zstd | 5.38 (4.23…5.64) | 18.44 (15.19…19.65) | 4.35 (3.47…4.61) | 17.07 (14.11…18.27) | 297 | — |
| dictionary | 3.10 (2.81…3.62) | 3.04 (2.79…3.51) | 2.22 (2.03…2.54) | 1.87 (1.71…2.14) | 302 | 93 |
| narrows | 3.82 (3.23…3.99) | 4.49 (4.13…4.80) | 2.81 (2.43…2.95) | 3.02 (2.79…3.21) | 302 | 93 |

| Arm | Δ first p50 | p99 | Δ end p50 | p99 | Start gap p50 | p99 |
|---|---:|---:|---:|---:|---:|---:|
| direct | 0 | 0 | 0 | 0 | 0 | 0 |
| zstd | -673 (-683…-653) | -134 | -806 (-809…-789) | -241 | 4082 (3643…4110) | 14532 (14313…14642) |
| dictionary | -799 (-816…-770) | -134 (-135…-134) | -948 (-965…-911) | -241 (-242…-241) | 4080 (3642…4109) | 14532 (14314…14643) |
| narrows | -799 (-812…-761) | -111 (-116…-110) | -948 (-957…-897) | -218 (-221…-210) | 4081 (3642…4110) | 14531 (14314…14643) |

## 150 ms RTT, 10 Mbit/s, 1% loss each way

[Raw runs](results/2026-12-21-ffba58c480ec-compare-loss.jsonl)

| Arm | Up B | Down B | First p50 | p99 | End p50 | p99 |
|---|---:|---:|---:|---:|---:|---:|
| direct | 1104098 (1103409…1104110) | 129296 (128880…129505) | 2488 (2476…2552) | 5797 (4128…6442) | 3008 (2892…3027) | 6153 (4902…6799) |
| zstd | 505926 (505917…506022) | 23115 (22999…23740) | 1025 (990…1074) | 2499 (1828…2678) | 1046 (1004…1087) | 2511 (1841…2691) |
| dictionary | 24249 (24220…24282) | 3447 (3432…3464) | 171 (168…185) | 1291 (1134…1367) | 193 (182…207) | 1302 (1145…1380) |
| narrows | 22816 (22785…22826) | 2670 (2611…2734) | 176 (165…198) | 1815 (1691…2224) | 206 (195…210) | 1826 (1703…2237) |

| Arm | Edge CPU | Far CPU | Edge proxy | Far proxy | RPM | Hits / 96 |
|---|---:|---:|---:|---:|---:|---:|
| direct | 2.19 (1.82…2.23) | 16.30 (14.67…18.24) | 0.00 | 0.00 | 53 (52…53) | — |
| zstd | 4.26 (4.14…5.80) | 8.99 (8.41…15.35) | 3.44 (3.36…4.66) | 7.85 (7.29…13.80) | 128 (126…129) | — |
| dictionary | 4.04 (3.26…4.61) | 4.26 (3.23…4.77) | 2.89 (2.33…3.30) | 2.80 (1.99…3.01) | 298 (292…298) | 93 |
| narrows | 3.84 (3.06…3.85) | 4.93 (4.10…5.09) | 2.81 (2.21…2.84) | 3.27 (2.76…3.49) | 298 (298…300) | 93 |

| Arm | Δ first p50 | p99 | Δ end p50 | p99 | Start gap p50 | p99 |
|---|---:|---:|---:|---:|---:|---:|
| direct | 0 | 0 | 0 | 0 | 0 | 0 |
| zstd | -1485 (-1487…-1437) | 77 (-362…275) | -1889 (-1943…-1876) | -266 (-930…-157) | 25975 (25305…25987) | 68291 (67868…68379) |
| dictionary | -2265 (-2399…-2251) | -458 (-469…-367) | -2705 (-2837…-2683) | -867 (-922…-819) | 31252 (30170…31605) | 87152 (86192…89108) |
| narrows | -2318 (-2355…-2287) | 29 (-381…112) | -2751 (-2780…-2723) | -434 (-843…-300) | 31252 (30169…31604) | 87152 (86193…89108) |

## What ran

[compare.py](compare.py) repeats direct → zstd → dictionary → narrows three times per
profile. Narrows always runs last, so changes in host load may bias these
comparisons. Each pass has fresh netlab hosts, symmetric netem, BBR on both ends,
a ping check and [link verification](netlab.py). Loss is independent in each
direction. Every pass uses the same [link corpus](README.md#workload-and-measurements)
(seed 335, 100,002,501 request bytes). The upstream checks the path and SHA-256
before replying, and the client checks the complete SSE byte string. A failure
aborts the pass. The [loopback tests](test_compare.py) exercise both failures.

* **Direct** uses the existing client with a fresh HTTP/1.1 connection per call
  to the far upstream. The ordinary link benchmark's reference replay stays
  local, so this comparison moves it across the WAN. A pooled direct client
  could avoid TCP handshakes and repeated slow starts.
* **Zstd** uses two [Python proxies](baseline.py) with native compression.zstd.
  Three persistent HTTP/1.1 WAN connections cover all three concurrent sessions.
  Each POST is buffered and sent with Content-Encoding zstd at level 3. Each
  response gets one level-3 stream with a block flush per upstream SSE burst.
  Python handles framing, with ample CPU at five offers per second. Buffering,
  copies and asyncio packet handling still cost CPU.
* **Dictionary** adds the preceding body of the same session as a raw zstd
  prefix, with a 4 MiB window and long-distance matching to catch repeated
  megabyte prefixes. A hit means both proxies used that base. The first POST
  uses ordinary zstd. The dcz marker is private to this experiment. It borrows
  the RFC 9842 idea but omits negotiation, dictionary identifiers and integrity
  checks. Both ends keep bodies in RAM and assume serial turns, perfect state
  and stable session IDs. There is no cross-session reuse or recovery.
* **Narrows** uses the release binary from main `63f635e50b68` (N1), one relay,
  local mTLS to the outer, two persistent h2c WAN lanes, the outer configured
  for the profile rate and a fresh inner store. A hit means successful COPY.
  This path also pays for scheduling, digest verification and disk storage.
  No arm runs TLS or a real tunnel on the simulated WAN.

### How to read the numbers

* Cells show the median of three per-pass values and the range (minimum…maximum)
  when it differs after rounding. Each pass includes three cold turns among
  96 requests. These synthetic code and image histories grow by appending to
  long, stable prefixes. Both reuse schemes benefit. Repeated SSE structures
  also suit Narrows' delta packing and shared downlink compression history.
  This workload says little about edits, concurrent branches, eviction or
  cold-only traffic.
* Up and down are **bytes per request** at each sender's WAN veth TX,
  before netem loss, including Ethernet headers, IP/TCP, ACKs, retries,
  HTTP or h2 framing and control traffic. Down includes ACKs for uploads.
  The snapshots bracket the timed drive, excluding setup of persistent
  connections and late teardown traffic. Each pass uses its own namespaces.
* First body byte and completion are **client milliseconds** from request start.
  Nearest-rank p99 is the slowest of just 96 calls. The driver offers 300 RPM,
  waiting for each session's previous response. Δ is the percentile of paired
  differences (arm minus direct by round and request key). On the 50 ms link,
  both Δ p99 values for every proxy in every round came from the same cold
  request, `0-cc-000`. Start gap is the
  absolute difference in actual starts relative to each pass's first call,
  also in ms. Backpressure changes concurrency, so pairs match content but
  can see very different queues. The upstream emits four bursts only 4 ms
  apart, without model inference.
* CPU is **core-ms per request** from Linux process clocks during the drive.
  Edge includes the Python client and sampler, far includes the Python
  verifying upstream. Proxy columns isolate the subset spent in the proxies
  (relay plus outer, inner plus worker for Narrows). Receiving paced WAN packets
  in Python can cost much more than reading the same bodies over loopback.
  These are implementation costs, including networking charged to each process.
  They exclude router work and system CPU outside those processes.

## Reproduce

Use the [bench prerequisites](README.md) and a host load lock with at least
five physical cores. Pass its descriptor as `NARROWS_LOAD_FD` when applicable.
Run from the repository root. The driver appends one JSON line per pass with
raw per-key start, first and end times in seconds, process CPU in ns, link
counters, hashes and CPU samples. Give the report script one complete set
of 12 rows per file. The last command regenerates the published tables.
For a new comparison, substitute the two paths printed by compare.py.

```sh
cargo build --locked --release --bin narrows
python3 -B bench/test_compare.py
python3 -B bench/compare.py link
python3 -B bench/compare.py loss
python3 -B bench/compare_report.py bench/results/2026-12-21-ffba58c480ec-compare-{link,loss}.jsonl
```

The recorded runs used Linux 7.3.5 on a shared Ryzen 9 9950X with Python
3.14.10 and zstd 1.6.0. Driver, upstream, outer, inner (or far proxy)
and relay (or edge proxy) ran on logical CPUs 8, 10, 12, 14 and 16 on
separate physical cores. The unused SMT siblings 9, 11, 13, 15 and 17
averaged 6.4% busy on the first profile and 15.3% on the second, with
individual samples reaching 100% on both. Small CPU and latency differences
can reflect other work on the host. The raw rows include one-second busy
samples and a final partial interval per pass.
