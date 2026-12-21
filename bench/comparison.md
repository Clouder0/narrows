# Relay performance across a shaped WAN

Start with [throughput, latency, CPU, RSS and delivery under load](#load-and-working-set),
or [compare complete projects](#comparing-complete-relays) on growing,
branching and restarted conversations. The [per-pass results](load.md)
show how much each run varied. The codec experiment below used a separate
build and a different WAN security configuration.

## Four paths across a shaped WAN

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

## Comparing complete relays

We ran the same client and verifying upstream through seven other projects
and Narrows. This section uses the project programs themselves. The earlier
[dictionary baseline](#what-ran) is a small benchmark proxy.

### How to read these tables

* Each cell is the median of three runs with the range in parentheses when it
  differs after rounding. Up and Down are sender veth TX **bytes per request**
  before loss, including ACKs, retransmissions, TLS where used, protocol
  headers and control messages. Narrows uses mTLS on the WAN.
  reply9842, TokZip, Claude TX Saver and llm-dedup-relay use TLS there.
  Portway and ctx-delta-relay run plain HTTP on this private link.
  Every client advertises gzip. The fixture sends plain SSE. Caddy
  can compress it for llm-dedup-relay, and we time the first decoded
  byte and check the full decoded body. A small upload can save downlink ACK bytes.
  First and End are client **ms** to first body byte and completion. The
  nearest-rank p99 is a maximum for both of these small workloads.
* CPU is Linux process **core-ms per request**. Edge includes client and
  sampler, far includes the checking upstream. We charge Caddy to the far side
  of llm-dedup-relay, both relay and outer to the edge for Narrows, and inner
  plus worker to its far side. The clocks cover calls, excluding setup and
  restart. They include CPU the kernel charges to those processes.
* Reuse is the percentage of calls using at least one previous chunk, COPY
  or dictionary. A dictionary hit need not save many bytes. See the
  [counter definitions](projects.md#counters). Partial runs are excluded
  from the complete-run comparisons. A delivery requires both the exact
  request at the upstream and the exact SSE at the client.
* We used fresh stacks and independent netem loss draws in the listed order,
  repeating the order three times. The profiles, offer schedule and corpus
  are identical across projects. Traffic-dependent queuing, background load,
  protocol choices and different pooling behaviour can affect timings.

### Growing conversations

The same 96 synthetic Messages, Responses and image requests as the codec
comparison, with 300 RPM offered and each session waiting for its previous
response. Narrows used the fewest bytes in both directions. Portway and
reply9842 sent about 5–6% more uplink bytes. On the lossy link, Portway,
reply9842 and TokZip had lower median completion times than Narrows. Projects sending
uncompressed SSE spent much more on the downlink for these repetitive events.

#### 50 ms RTT, 30 Mbit/s, no loss

[Raw runs](results/2026-12-21-9c9f3ead1d2c-linear-link.jsonl)

| Project | Up B | Down B | First p50 | p99 | End p50 | p99 | Edge CPU | Far CPU | Reuse % |
|---|---:|---:|---:|---:|---:|---:|---:|---:|---:|
| narrows | 22690 (22686…22702) | 2769 (2765…2787) | 61 (60…61) | 240 (239…243) | 73 (73…74) | 256 (255…265) | 3.66 (3.17…4.21) | 4.69 (4.27…5.44) | 96.9 |
| reply9842 | 23993 (23990…23999) | 3564 (3562…3600) | 69 (68…71) | 487 (483…488) | 80 (80…81) | 492 (489…493) | 13.79 (13.77…14.98) | 6.39 (5.90…6.72) | 96.9 |
| portway | 23975 (23974…23976) | 3576 (3574…3578) | 67 (66…68) | 420 (419…420) | 79 (79…81) | 433 (431…433) | 9.47 (9.29…10.99) | 3.02 (3.00…3.30) | 97.9 |
| tokzip | 28088 (28067…28114) | 5066 (5061…5078) | 67 | 339 (338…339) | 80 | 351 (351…352) | 6.68 (6.68…7.02) | 4.93 (4.84…5.13) | 96.9 |
| claude-tx-saver | 34012 (33799…34128) | 75426 (75415…75426) | 64 | 455 (455…456) | 112 (112…113) | 591 | 4.30 (4.24…4.38) | 2.44 (2.43…2.48) | ≥96.9 |
| ctx-delta-relay | 26116 (26102…26139) | 75044 (75026…75046) | 68 (68…71) | 407 (407…408) | 119 (118…121) | 556 (555…556) | 12.13 (11.99…13.60) | 4.16 (4.02…4.76) | 96.9 |
| llm-dedup-relay | 118838 (118047…118841) | 8316 (8299…8322) | 333 (330…356) | 915 (903…1059) | 334 (330…356) | 915 (903…1060) | 125.22 (123.04…160.13) | 7.34 (6.95…8.09) | 96.9 |
| magpie | incomplete | — | — | — | — | — | — | — | — |

#### 150 ms RTT, 10 Mbit/s, 1% loss each way

[Raw runs](results/2026-12-21-9c9f3ead1d2c-linear-loss.jsonl)

| Project | Up B | Down B | First p50 | p99 | End p50 | p99 | Edge CPU | Far CPU | Reuse % |
|---|---:|---:|---:|---:|---:|---:|---:|---:|---:|
| narrows | 22900 (22895…22959) | 2944 (2874…2991) | 194 (179…195) | 1542 (1473…1629) | 212 (209…213) | 1555 (1485…1641) | 2.87 (2.87…3.93) | 3.94 (3.85…5.03) | 96.9 |
| reply9842 | 24155 (24123…24166) | 3759 (3738…3784) | 188 (184…355) | 1555 (1486…2618) | 202 (196…373) | 1572 (1492…2630) | 14.36 (13.50…16.14) | 6.56 (6.11…7.53) | 96.9 |
| portway | 24018 (24006…24083) | 3736 (3707…3750) | 183 (177…194) | 1376 (1298…1804) | 196 (191…208) | 1389 (1311…1816) | 10.01 (9.92…13.32) | 3.13 (2.96…3.80) | 96.9 |
| tokzip | 28365 (28346…28385) | 5269 (5132…5271) | 188 (187…191) | 1581 (1470…1725) | 204 (200…206) | 1595 (1485…1739) | 6.90 (6.69…7.46) | 5.07 (4.98…5.67) | 96.9 |
| claude-tx-saver | 34460 (34384…34683) | 76362 (76096…76407) | 204 (199…307) | 1356 (1324…1624) | 411 (373…453) | 1876 (1792…2170) | 4.69 (4.62…4.83) | 2.61 (2.59…2.76) | ≥96.9 |
| ctx-delta-relay | 26579 (26576…26663) | 75928 (75749…76080) | 181 (178…181) | 1461 (1264…2111) | 379 (377…423) | 1905 (1788…2262) | 12.26 (11.84…14.80) | 4.12 (4.01…4.93) | 96.9 |
| llm-dedup-relay | 48451 (46897…55720) | 7447 (7246…7816) | 695 (673…697) | 2233 (2201…2322) | 695 (673…697) | 2233 (2201…2322) | 92.61 (88.39…98.09) | 5.64 (5.41…5.66) | 96.9 |
| magpie | incomplete | — | — | — | — | — | — | — | — |

### Shared files, branches and loss of the far cache

The [second corpus](corpus/branches.py) generates 18 Messages calls with
seed 335. Four sessions on one caller key share a 64 KiB system prompt and
four 64 KiB files. One session forks, returns to the longer branch, then
compacts history to the other branch plus a short summary. Two batches each
issue two concurrent turns of one session. All other turns wait for the last
batch to complete. There is no rate target. Stable leading bytes can help
prefix-based systems. The fixture has no changing timestamps, long pauses,
large working set, real model latency or competing tenants.

After ten calls we stop the receiver and start it with empty state. The
sender stays up. This simulates loss of the store too, even on systems that
can normally reload it from disk. Nothing is in flight. Reset ms measures
stop through readiness, including the TCP close check for external programs
and lane reconnection and a readiness request for Narrows. It excludes
the first real upload. First OK names the first successful post-reset call.
Full retries count automatic whole-upload fallbacks after a miss. Repair
frames count TokZip's 428 responses. Neither counts TCP retransmissions.

A dagger marks runs with application failures. In those rows bytes, CPU
and reuse use all 18 offers, latency uses successful calls only. They
cannot be ranked against complete runs. An incomplete arm that stopped
in the first phase has no comparable timings.

Of the six projects completing every call, Narrows used the fewest WAN
bytes, about 14–15% less up than TokZip. Portway had the lowest median
completion time. The reset column uses different readiness conditions.
In particular, the Narrows probe pays for a complete WAN exchange before
the first timed call, while other relays can reconnect on that call.
The two concurrent batches are very small and the comparison says little
about sustained concurrency.

#### 50 ms RTT, 30 Mbit/s, no loss

[Raw runs](results/2026-12-21-9c9f3ead1d2c-branches-link.jsonl)

| Project | Up B | Down B | First p50 | p99 | End p50 | p99 | Edge CPU | Far CPU | Reuse % |
|---|---:|---:|---:|---:|---:|---:|---:|---:|---:|
| narrows | 27615 (27608…27615) | 3073 (3062…3079) | 69 | 255 (255…256) | 82 | 281 (275…285) | 2.57 (2.52…2.75) | 4.99 (4.79…6.01) | 88.9 |
| reply9842 † | 35567 (34424…35586) | 3844 (3823…3847) | 69 (66…70) | 447 (435…448) | 77 (76…78) | 458 (446…459) | 13.95 (13.95…14.27) | 5.71 (5.59…6.05) | 77.8 |
| portway | 40215 | 3894 (3876…3901) | 62 (61…62) | 463 (463…464) | 74 (74…75) | 476 (476…477) | 6.81 (6.77…7.13) | 2.41 (2.34…2.49) | 83.3 |
| tokzip | 32439 (32432…32468) | 6068 (6062…6077) | 77 | 580 (580…582) | 90 | 593 (593…594) | 6.10 (5.98…6.21) | 4.88 (4.65…4.90) | 88.9 |
| claude-tx-saver | 38148 (38137…38148) | 65799 (65789…65804) | 63 (62…63) | 402 (401…403) | 110 (110…111) | 508 (507…509) | 3.80 (3.72…3.88) | 1.98 (1.83…2.01) | ≥88.9 |
| ctx-delta-relay | 84146 (83088…84146) | 66608 (66586…66637) | 86 | 356 (356…357) | 136 (136…137) | 472 (470…472) | 9.24 (9.05…9.29) | 2.85 (2.80…2.97) | 55.6 |
| llm-dedup-relay | 67573 | 6694 (6693…6695) | 264 (263…266) | 740 (738…743) | 264 (263…266) | 740 (738…743) | 46.28 (44.02…46.36) | 5.07 (5.05…5.14) | 88.9 |
| magpie | incomplete | — | — | — | — | — | — | — | — |

| Project | OK / 18 | After / 8 | Full retries | Repair frames | First OK after reset | Reset ms |
|---|---:|---:|---:|---:|---:|---:|
| narrows | 18 | 8 | 0 | — | restart | 403 (402…403) |
| reply9842 | 16 | 6 | 1 | — | resume-b | 88 |
| portway | 18 | 8 | 2 | — | restart | 63 (62…65) |
| tokzip | 18 | 8 | 0 | 5 | restart | 63 (63…65) |
| claude-tx-saver | 18 | 8 | 1 | — | restart | 63 (62…64) |
| ctx-delta-relay | 18 | 8 | 4 | — | restart | 62 (62…63) |
| llm-dedup-relay | 18 | 8 | 1 | — | restart | 102 (100…104) |
| magpie | 0 | — | — | — | — | — |

#### 150 ms RTT, 10 Mbit/s, 1% loss each way

[Raw runs](results/2026-12-21-9c9f3ead1d2c-branches-loss.jsonl)

| Project | Up B | Down B | First p50 | p99 | End p50 | p99 | Edge CPU | Far CPU | Reuse % |
|---|---:|---:|---:|---:|---:|---:|---:|---:|---:|
| narrows | 28372 (28176…28728) | 3816 (3743…4000) | 205 (202…206) | 914 (806…924) | 218 (217…218) | 937 (831…940) | 3.73 (3.42…4.41) | 5.83 (5.46…6.74) | 88.9 |
| reply9842 † | 35689 (34610…35748) | 3990 (3914…4045) | 181 (180…214) | 1270 (1217…1361) | 191 (190…225) | 1281 (1227…1372) | 15.30 (14.32…18.70) | 6.11 (5.61…8.47) | 77.8 |
| portway | 40471 (40470…40899) | 4026 (3981…4051) | 178 (174…179) | 1671 (1356…1725) | 193 (187…194) | 1671 (1369…1928) | 7.54 (7.54…8.26) | 2.48 (2.41…2.78) | 83.3 |
| tokzip | 32853 (32648…33031) | 6210 (6148…6348) | 232 (231…233) | 1982 (1857…2868) | 246 (246…333) | 1994 (1869…2881) | 6.55 (6.32…6.71) | 5.16 (4.68…5.26) | 88.9 |
| claude-tx-saver | 38869 (38746…39115) | 66563 (66326…66606) | 197 (193…199) | 1290 (1186…1367) | 344 (338…388) | 1599 (1561…1676) | 4.02 (3.97…4.18) | 1.99 (1.93…2.21) | ≥88.9 |
| ctx-delta-relay | 85080 (84340…85339) | 67735 (67435…68457) | 316 (315…328) | 1173 (1129…1195) | 493 (493…521) | 1512 (1476…1542) | 9.16 (9.10…9.27) | 2.75 (2.71…2.86) | 55.6 |
| llm-dedup-relay | 68110 (67023…68335) | 7633 (7051…7751) | 673 (665…705) | 2226 (2202…2332) | 673 (665…705) | 2226 (2202…2332) | 47.76 (43.47…61.95) | 4.93 (4.78…6.19) | 88.9 |
| magpie | incomplete | — | — | — | — | — | — | — | — |

| Project | OK / 18 | After / 8 | Full retries | Repair frames | First OK after reset | Reset ms |
|---|---:|---:|---:|---:|---:|---:|
| narrows | 18 | 8 | 0 | — | restart | 950 (940…956) |
| reply9842 | 16 | 6 | 1 | — | resume-b | 139 (132…222) |
| portway | 18 | 8 | 2 | — | restart | 115 (114…116) |
| tokzip | 18 | 8 | 0 | 5 | restart | 114 (113…115) |
| claude-tx-saver | 18 | 8 | 1 | — | restart | 113 (112…114) |
| ctx-delta-relay | 18 | 8 | 4 | — | restart | 112 (111…113) |
| llm-dedup-relay | 18 | 8 | 1 | — | restart | 100 (98…109) |
| magpie | 0 | — | — | — | — | — |

### Delivery exceptions

* reply9842 in TCP mode reported HTTP 502 on the first two calls immediately
  after the reset. The client keeps idle connections. Its
  [runner](https://github.com/jixoai/reply9842/blob/fd7ebaa323bb26c53e1f120d017919b4e74d4564/internal/relayclient/runner.go)
  checks reused connections after more than five seconds idle. This test
  resumes as soon as the new listener is up. Longer outages or QUIC could
  behave differently. No incorrect body reached the fixture in these runs.
* Remote magpie reached the fixture, but the first Messages POST changed
  from 379,480 to 379,511 bytes in the linear workload and from 335,110 to
  335,141 in the branch workload. The fixture rejected both. The first
  Responses POST was exact but the returned SSE differed. We
  enabled vision and a 1024k context to avoid the model's default
  restriction on image inputs. The first image POST also changed by
  31 bytes. This gateway is unsuitable for this particular byte-preservation
  comparison. A different serialization can still be meaningful to an API.
* We excluded opencode-delta because it requires a Cloudflare Worker.
  No external model service or real credentials were used.

The measured projects were pinned before comparison. [Build and rerun
instructions](projects.md) include the settings, verification windows and
the discarded network checks. Each project table uses three valid network
passes. No failed delivery in those passes is discarded.

### Capabilities at the tested revisions

**O** means observed here. **D** means stated in the linked documentation
or implemented in the pinned source. A dash means unestablished. Cross-session
means one caller can reuse upload data from another session. Isolation refers to
the scope of stored upload data. Resource limits describe specific controls,
not a demonstrated hard bound on whole-process RSS. Activity is the date of
the tested change, a maintenance signal only. Follow the [revision links and
options](projects.md#builds-and-options) to check a particular release.

| Project | Across sessions | Rebuild check (D) | Empty far side | Response compression (D) | Memory controls (D) | Upload isolation (D) | License (D) | Revision date | 20 MB (O) |
|---|---|---|---|---|---|---|---|---| --- |
| Narrows | O yes | Length + BLAKE3 | O new volume | SSE packing + zstd | Role budgets, bounded queues | Tenant | MIT or Apache-2.0 | 2026-12-21 | 2/2 |
| reply9842 | O yes | BLAKE3 with stock client | O partial | Streaming zstd | History and spool limits | Shared bases | MIT | 2026-12-16 | 2/2 |
| Portway | O yes | DCZ frame checksum, SHA-256 of base | O full retry | Negotiated zstd or gzip | Receiver bytes, bodies per scope | Auth headers | MIT | 2026-12-18 | 2/2 |
| TokZip | O yes | Chunk and recipe checks | O chunk repair | Streaming gzip | Chunk bytes, recipe count | Relay cache | MIT | 2026-12-17 | 2/2 |
| Claude TX Saver | D acknowledged chunks | SHA-256 | O chunk-set retry | No relay codec | Chunk bytes, ID count | Shared per pair | MIT | 2026-11-12 | 2/2 |
| ctx-delta-relay | D session index | BLAKE3 for full and delta | O full retry | Stream passthrough | Cache and in-flight limits | Tenant fingerprint | MIT | 2026-11-26 | 2/2 after raising cap |
| llm-dedup-relay | O same auth and path | SHA-256 for delta | O full retry | Caddy gzip | Disk file counts, body limit | Client auth + path, shared far cache | MIT | 2026-11-15 | 2/2 |
| Remote magpie | D by route | SHA-256 for DCZ hop | D retry on marked miss | — | Dictionary limits per scope and globally | Caller key + source address | MIT | 2026-12-19 | — |

Cross-session observations come from the first ten calls on the branch
workload. Three sessions have a first turn. More than seven hits therefore
requires reuse across sessions. A hop-level check can succeed even when a
gateway changes the application request. The fixture checks the final bytes
independently of these mechanisms.

### Host interference

The Linux 7.3.5 host was a shared Ryzen 9 9950X. For the project runs
the driver and upstream used CPUs 8 and 10. Narrows split outer and
relay between CPUs 12 and 16. Other senders could use both. The far
relay used CPU 14, including any worker or Caddy. Unassigned SMT
siblings averaged 5.0% and 7.9% busy on the 50 and 150 ms linear
runs, and 0.9% and 9.6% on the respective branch runs, with spikes to
100%. Samples include startup and a final partial interval. Small
timing differences can reflect interference.

## Load and working set

[Per-pass tables](load.md) include every offered rate, errors, queueing,
wire bytes, CPU, peak RSS and state retained by the far side.
[Run the benchmark](projects.md#load-ladder) with the same executables.
These are end-to-end private HTTP relay stacks with a checking upstream.
They include the full relay processes and the transport, without a model
server, production billing, policy database or external gateway services.
Remote magpie did not pass the byte-preservation check, so we leave it
out of the throughput comparison.

We ran **two passes per point**. Summary cells average the two pass
values, except error counts, which sum both runs. The ladder offers
60 RPM per session, for 60, 960 or 3,840 RPM total. A dagger means
one or both runs fell below 95% of offered throughput or failed a
delivery check. First and End are p50/p99 milliseconds from scheduled
arrival, including time queued behind the previous turn. CPU is edge/far
core-ms per offer. RSS is edge/far MiB for the relay services alone,
excluding the client generator and mock origin. Direct has no relay.
Errors count calls without an exact response. Wrong counts changed
upstream requests or mismatched SSE, which can overlap with errors.

The fast-link sweep doubles the offer at 16 sessions until mean p99
completion at least doubles or a delivery fails. Highest offer is the
last rate before either of those limits or the first throughput shortfall.
We continue past a shortfall to find the latency threshold. The bracket is specific to short
runs with cold starts and the given hardware. Even the 1 Gbit/s link
can bottleneck before CPU, particularly with uncompressed uploads.

On the 30 Mbit/s link with 64 sessions, **Narrows returned HTTP 503
on 199 of 1,024 offers** (104 and 95). The successful calls alone
account for its short latencies. TokZip sustained the offered rate
with all deliveries correct, as did the simpler dictionary proxy.
llm-dedup-relay had five client timeouts even though the fixture received
all uploads. No altered bodies or SSE reached a successful client.
On the fast link all ten paths sustained the 64-session offer.
Narrows completed at 3,835 RPM with 28/51 ms p50/p99, using about
35/44 MiB peak edge/far RSS in this short run. TokZip used less edge
memory and more far memory. These numbers include cold sessions and
a mock upstream with four short bursts. They do not measure model
generation or long-running cache pressure.

All ten paths carried both 20 MB requests after raising ctx-delta-relay's
documented 16 MiB default to 20 MiB. Its two [default probes](results/2026-12-21-47c2f669a989-default-cap.jsonl)
failed on upload. The large case uses the fast link.

The 206 recorded load passes used a shared Ryzen 9 9950X. The first
170 ran on CPUs 20/22/24/26/28, the remainder on 8/10/12/14/16.
Their unassigned SMT siblings averaged 4.4% and 27.6% busy respectively
and peaked at 100%. The final sweep steps in particular can suffer
from interference. The 16-session p99 is the second slowest of only
128 calls, and at high rates the scheduled window can be shorter than
one second. Treat this as a short-burst comparison.

### Throughput at fixed demand

| Path | 30 Mbit/s ×1 | ×16 | ×64 | 1 Gbit/s ×1 | ×16 | ×64 |
| --- | ---: | ---: | ---: | ---: | ---: | ---: |
| direct | 60 | 293† | 297† | 60 | 956 | 3801 |
| zstd | 60 | 648† | 699† | 60 | 960 | 3833 |
| dictionary | 60 | 959 | 3764 | 60 | 960 | 3835 |
| narrows | 60 | 959 | 3074† | 60 | 960 | 3835 |
| reply9842 | 60 | 959 | 2674† | 60 | 960 | 3830 |
| portway | 60 | 922 | 2914† | 60 | 960 | 3830 |
| tokzip | 60 | 959 | 3814 | 60 | 960 | 3834 |
| claude-tx-saver | 60 | 955 | 2108† | 60 | 960 | 3823 |
| ctx-delta-relay | 60 | 954 | 2136† | 60 | 960 | 3827 |
| llm-dedup-relay | 60 | 940 | 885† | 60 | 958 | 3800 |

### Fast-link saturation at 16 sessions

| Path | Highest offer | Achieved RPM | End p99 ms | First failing offer | p99 ×2 or errors |
| --- | ---: | ---: | ---: | ---: | ---: |
| direct | 3840 | 3687 | 125 | 7680 | 15360 |
| zstd | 7680 | 7511 | 83 | 15360 | 30720 |
| dictionary | 15360 | 14707 | 86 | 30720 | 61440 |
| narrows | 3840 | 3821 | 82 | 7680 | 7680 |
| reply9842 | 1920 | 1920 | 183 | 3840 | 3840 |
| portway | 3840 | 3797 | 120 | 7680 | 7680 |
| tokzip | 1920 | 1920 | 90 | 3840 | 3840 |
| claude-tx-saver | 3840 | 3803 | 117 | 7680 | 7680 |
| ctx-delta-relay | 3840 | 3792 | 114 | 7680 | 15360 |
| llm-dedup-relay | 960 | 958 | 193 | 1920 | 1920 |

### Latency at 64 sessions

| Path | 30 Mbit/s first | End | 1 Gbit/s first | End |
| --- | ---: | ---: | ---: | ---: |
| direct | 41572/94806 | 44840/95077 | 79/93 | 102/123 |
| zstd | 14176/35890 | 14189/35903 | 21/69 | 32/82 |
| dictionary | 508/4890 | 522/4903 | 13/69 | 26/83 |
| narrows | 70/1513 | 84/1527 | 15/37 | 28/51 |
| reply9842 | 1560/8193 | 1569/8205 | 28/1626 | 40/1626 |
| portway | 1905/4956 | 1921/4969 | 24/65 | 38/77 |
| tokzip | 1364/5855 | 1378/5869 | 18/49 | 30/66 |
| claude-tx-saver | 4263/7755 | 4897/8454 | 16/73 | 36/108 |
| ctx-delta-relay | 4165/7264 | 4955/8023 | 21/50 | 42/111 |
| llm-dedup-relay | 13845/27691 | 13856/27691 | 105/121 | 105/121 |

### CPU, memory and delivery at 64 sessions

| Path | 30 Mbit/s CPU | Peak RSS | Errors / wrong | 1 Gbit/s CPU | Peak RSS | Errors / wrong |
| --- | ---: | ---: | ---: | ---: | ---: | ---: |
| direct | 1.59/17.48 | 0.0/0.0 | 0/0 | 0.77/3.65 | 0.0/0.0 | 0/0 |
| zstd | 3.28/9.19 | 116.9/154.1 | 0/0 | 2.88/3.54 | 37.6/115.2 | 0/0 |
| dictionary | 2.09/2.79 | 127.0/199.8 | 0/0 | 2.01/2.07 | 94.8/143.2 | 0/0 |
| narrows | 2.35/3.35 | 59.1/82.0 | 199/0 | 2.24/3.27 | 35.2/43.6 | 0/0 |
| reply9842 | 16.08/6.41 | 723.6/172.2 | 0/0 | 17.65/6.31 | 1934.6/296.0 | 0/0 |
| portway | 8.58/2.77 | 407.0/199.8 | 0/0 | 14.87/3.29 | 97.1/187.1 | 0/0 |
| tokzip | 5.30/4.48 | 169.4/127.6 | 0/0 | 5.66/4.09 | 28.3/124.3 | 0/0 |
| claude-tx-saver | 3.80/2.24 | 192.9/69.2 | 0/0 | 3.31/1.81 | 48.0/65.4 | 0/0 |
| ctx-delta-relay | 9.54/3.09 | 262.4/163.7 | 0/0 | 8.26/2.74 | 194.3/152.0 | 0/0 |
| llm-dedup-relay | 81.10/8.12 | 2598.7/202.3 | 5/0 | 4.86/5.70 | 41.2/93.4 | 0/0 |

### One cold 20 MB request on the fast link

| Path | Exact / 2 | First ms | End ms | Peak edge MiB | Peak far MiB |
| --- | ---: | ---: | ---: | ---: | ---: |
| direct | 2 | 263 | 287 | 0.0 | 0.0 |
| zstd | 2 | 260 | 272 | 56.5 | 50.9 |
| dictionary | 2 | 259 | 271 | 56.7 | 50.8 |
| narrows | 2 | 167 | 179 | 45.9 | 23.5 |
| reply9842 | 2 | 375 | 388 | 94.2 | 44.5 |
| portway | 2 | 858 | 870 | 86.9 | 75.1 |
| tokzip | 2 | 451 | 462 | 52.9 | 34.5 |
| claude-tx-saver | 2 | 508 | 526 | 97.9 | 54.5 |
| ctx-delta-relay | 2 | 263 | 287 | 31.8 | 23.9 |
| llm-dedup-relay | 2 | 328 | 328 | 45.1 | 92.4 |
