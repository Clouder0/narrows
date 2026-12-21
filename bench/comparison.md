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

## Comparing complete relays

We ran the same client and verifying upstream through seven other projects
and Narrows. This section uses the project programs themselves. The earlier
[dictionary baseline](#what-ran) is a small benchmark proxy.

### How to read these tables

* Each cell is the median of three runs with the range in parentheses when it
  differs after rounding. Up and Down are sender veth TX **bytes per request**
  before loss, including ACKs, retransmissions, TLS where used, protocol
  headers and control messages. A small upload can save downlink ACK bytes.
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
reply9842 sent about 6% more uplink bytes. On the lossy link, Portway and
reply9842 had lower median completion times than Narrows. Projects sending
uncompressed SSE spent much more on the downlink for these repetitive events.

#### 50 ms RTT, 30 Mbit/s, no loss

[Raw runs](results/2026-12-21-92fcad6f1e08-linear-link.jsonl)

| Project | Up B | Down B | First p50 | p99 | End p50 | p99 | Edge CPU | Far CPU | Reuse % |
|---|---:|---:|---:|---:|---:|---:|---:|---:|---:|
| narrows | 22606 (22593…22660) | 2526 (2519…2535) | 61 (60…61) | 258 (248…348) | 73 (73…74) | 283 (273…362) | 3.33 (2.98…3.81) | 4.18 (4.01…4.87) | 96.9 |
| reply9842 | 23992 (23992…24018) | 3589 (3568…3656) | 70 (69…80) | 492 (474…496) | 81 (80…92) | 497 (478…511) | 12.78 (11.30…16.44) | 6.53 (6.06…8.38) | 96.9 |
| portway | 23977 (23953…23977) | 3584 (3579…3585) | 68 (66…69) | 423 (419…428) | 80 (79…82) | 436 (432…441) | 11.00 (8.85…11.99) | 3.42 (3.05…3.78) | 97.9 |
| tokzip | 28104 (28085…28108) | 5075 (5066…5075) | 67 (67…68) | 340 (338…341) | 80 | 353 (351…353) | 5.55 (5.43…6.16) | 5.07 (4.81…5.43) | 96.9 |
| claude-tx-saver | 34058 (34003…34083) | 75402 (75376…75419) | 64 (64…65) | 456 (455…457) | 113 (113…114) | 592 (591…592) | 4.57 (4.04…5.04) | 2.96 (2.56…3.30) | ≥96.9 |
| ctx-delta-relay | 26093 (26031…26104) | 75043 (75027…75046) | 73 (69…76) | 406 (406…411) | 123 (118…127) | 555 (554…559) | 11.98 (11.39…14.67) | 4.43 (4.11…5.29) | 96.9 |
| llm-dedup-relay | 103823 (100325…134412) | 79750 (79676…80420) | 466 (446…542) | 1429 (1353…1520) | 473 (460…572) | 1429 (1353…1520) | 131.22 (118.18…171.99) | 7.16 (6.36…7.39) | 96.9 |
| magpie | incomplete | — | — | — | — | — | — | — | — |

#### 150 ms RTT, 10 Mbit/s, 1% loss each way

[Raw runs](results/2026-12-21-92fcad6f1e08-linear-loss.jsonl)

| Project | Up B | Down B | First p50 | p99 | End p50 | p99 | Edge CPU | Far CPU | Reuse % |
|---|---:|---:|---:|---:|---:|---:|---:|---:|---:|
| narrows | 22760 (22755…22815) | 2659 (2610…2675) | 197 (190…284) | 1723 (1604…1740) | 211 (210…304) | 1736 (1618…1752) | 3.17 (3.06…3.64) | 4.46 (4.24…4.86) | 96.9 |
| reply9842 | 24099 (24059…24203) | 3759 (3743…3782) | 190 (186…191) | 1784 (1387…2794) | 206 (205…210) | 1796 (1395…2805) | 13.39 (12.26…13.85) | 6.78 (6.67…7.78) | 96.9 |
| portway | 23957 (23925…24001) | 3714 (3681…3735) | 183 (180…191) | 1555 (1451…1810) | 197 (194…204) | 1568 (1463…1823) | 10.90 (9.01…11.87) | 3.42 (2.97…3.73) | 96.9 |
| tokzip | 28375 (28325…28377) | 5273 (5243…5279) | 189 (189…196) | 1685 (1533…1696) | 217 (206…310) | 1728 (1709…1733) | 6.20 (5.31…6.49) | 5.55 (4.68…5.98) | 96.9 |
| claude-tx-saver | 34414 (34406…34584) | 76283 (76061…76432) | 208 (197…297) | 1381 (1344…1902) | 430 (383…451) | 1908 (1750…2311) | 3.86 (3.76…4.59) | 2.36 (2.35…2.97) | ≥96.9 |
| ctx-delta-relay | 26556 (26442…26580) | 75970 (75912…75985) | 190 (178…200) | 1264 (1241…1315) | 416 (375…422) | 1791 (1691…3251) | 11.32 (11.12…14.39) | 4.12 (4.01…5.12) | 96.9 |
| llm-dedup-relay | 109360 (100731…123046) | 82288 (81565…83125) | 1145 (1136…1155) | 3001 (2688…3196) | 1207 (1164…1224) | 3001 (2750…3196) | 137.83 (124.00…166.54) | 6.48 (6.40…7.69) | 96.9 |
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
bytes, about 14–16% less up than TokZip. Portway had the lowest median
completion time. The reset column uses different readiness conditions.
In particular, the Narrows probe pays for a complete WAN exchange before
the first timed call, while other relays can reconnect on that call.
The two concurrent batches are very small and the comparison says little
about sustained concurrency.

#### 50 ms RTT, 30 Mbit/s, no loss

[Raw runs](results/2026-12-21-9f4116389c35-branches-link.jsonl)

| Project | Up B | Down B | First p50 | p99 | End p50 | p99 | Edge CPU | Far CPU | Reuse % |
|---|---:|---:|---:|---:|---:|---:|---:|---:|---:|
| narrows | 27183 (27172…27198) | 2571 (2559…2594) | 69 | 265 (264…269) | 81 (81…82) | 285 (282…286) | 2.50 (2.48…2.65) | 4.33 (3.99…4.51) | 88.9 |
| reply9842 † | 35577 (34405…35592) | 3850 (3808…3861) | 71 (70…73) | 434 (432…437) | 80 (80…81) | 445 (443…448) | 11.66 (11.59…12.04) | 5.75 (5.40…5.82) | 77.8 |
| portway | 40211 (40208…40215) | 3898 (3879…3901) | 61 (61…63) | 462 (462…465) | 74 (73…76) | 474 (474…478) | 5.90 (5.72…7.68) | 2.28 (2.27…2.93) | 83.3 |
| tokzip | 32479 (32456…32482) | 6091 (6059…6110) | 77 (77…78) | 581 (581…583) | 89 (89…92) | 594 (594…595) | 4.90 (4.80…6.04) | 4.65 (4.51…5.97) | 88.9 |
| claude-tx-saver | 38152 (38144…38156) | 65804 (65790…65804) | 62 (62…63) | 401 (401…404) | 110 | 507 (507…510) | 3.37 (3.11…3.95) | 1.89 (1.72…2.24) | ≥88.9 |
| ctx-delta-relay | 83096 (83093…84140) | 66596 (66596…66615) | 86 (85…86) | 356 (356…358) | 136 | 471 (471…473) | 8.32 (8.00…9.61) | 2.67 (2.60…3.14) | 55.6 |
| llm-dedup-relay | 68964 | 69200 (69198…69203) | 378 (378…384) | 850 (848…853) | 378 (378…385) | 850 (848…854) | 43.97 (43.60…49.22) | 4.85 (4.82…5.13) | 88.9 |
| magpie | incomplete | — | — | — | — | — | — | — | — |

| Project | OK / 18 | After / 8 | Full retries | Repair frames | First OK after reset | Reset ms |
|---|---:|---:|---:|---:|---:|---:|
| narrows | 18 | 8 | 0 | — | restart | 300 (300…302) |
| reply9842 | 16 | 6 | 1 | — | resume-b | 89 (87…90) |
| portway | 18 | 8 | 2 | — | restart | 64 (62…66) |
| tokzip | 18 | 8 | 0 | 5 | restart | 65 (62…67) |
| claude-tx-saver | 18 | 8 | 1 | — | restart | 64 (62…67) |
| ctx-delta-relay | 18 | 8 | 4 | — | restart | 64 (63…68) |
| llm-dedup-relay | 18 | 8 | 1 | — | restart | 102 (101…106) |
| magpie | 0 | — | — | — | — | — |

#### 150 ms RTT, 10 Mbit/s, 1% loss each way

[Raw runs](results/2026-12-21-eda05dbb5ebd-branches-loss.jsonl)

| Project | Up B | Down B | First p50 | p99 | End p50 | p99 | Edge CPU | Far CPU | Reuse % |
|---|---:|---:|---:|---:|---:|---:|---:|---:|---:|
| narrows | 27952 (27771…28079) | 3259 (3100…3303) | 202 (201…205) | 926 (815…969) | 215 (214…218) | 969 (949…990) | 3.11 (3.09…3.16) | 5.45 (5.10…7.13) | 88.9 |
| reply9842 † | 35678 (34677…35930) | 4091 (3853…4104) | 182 (181…184) | 1352 (1250…1402) | 191 (188…194) | 1363 (1262…1413) | 11.66 (10.84…11.80) | 5.87 (5.42…6.33) | 77.8 |
| portway | 40730 (40299…40730) | 4010 (3933…4061) | 174 (173…178) | 1405 (1354…1456) | 191 (185…191) | 1417 (1366…1468) | 6.68 (6.39…7.04) | 2.41 (2.40…2.44) | 83.3 |
| tokzip | 32702 (32668…33030) | 6138 (6129…6294) | 220 (219…224) | 1875 (1810…2080) | 233 (232…237) | 1887 (1822…2093) | 5.04 (5.01…5.06) | 4.69 (4.68…4.76) | 88.9 |
| claude-tx-saver | 38885 (38632…38936) | 66509 (66402…66667) | 190 (183…196) | 1279 (1185…1419) | 343 (333…364) | 1588 (1494…1728) | 3.59 (3.28…3.65) | 2.01 (1.92…2.06) | ≥88.9 |
| ctx-delta-relay | 84629 (84268…85681) | 68162 (68073…68183) | 324 (252…372) | 1047 (1046…1171) | 478 (414…524) | 1425 (1425…1570) | 8.33 (8.23…8.94) | 2.69 (2.61…2.90) | 55.6 |
| llm-dedup-relay | 70163 (70024…70210) | 71070 (70972…71325) | 1052 (1029…1124) | 2824 (2610…2929) | 1052 (1030…1125) | 2825 (2610…2930) | 49.98 (45.00…52.37) | 4.94 (4.84…5.22) | 88.9 |
| magpie | incomplete | — | — | — | — | — | — | — | — |

| Project | OK / 18 | After / 8 | Full retries | Repair frames | First OK after reset | Reset ms |
|---|---:|---:|---:|---:|---:|---:|
| narrows | 18 | 8 | 0 | — | restart | 747 (746…1866) |
| reply9842 | 16 | 6 | 1 | — | resume-b | 137 (115…643) |
| portway | 18 | 8 | 2 | — | restart | 116 (112…120) |
| tokzip | 18 | 8 | 0 | 5 | restart | 113 (112…114) |
| claude-tx-saver | 18 | 8 | 1 | — | restart | 114 (112…119) |
| ctx-delta-relay | 18 | 8 | 4 | — | restart | 116 (112…162) |
| llm-dedup-relay | 18 | 8 | 1 | — | restart | 102 (101…104) |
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
  Responses POST was exact but the returned SSE differed. The original
  synthetic model did not advertise image support (HTTP 400). In a
  [separate check](results/2026-12-21-9f4116389c35-vision.jsonl) we
  enabled vision and a 1024k context and repeated that arm three times per
  link. The image POST then reached the fixture and also changed by 31
  bytes. This gateway is unsuitable for this particular byte-preservation
  comparison. A different serialization can still be meaningful to an API.
* We excluded opencode-delta because it requires a Cloudflare Worker.
  No external model service or real credentials were used.

The measured projects were pinned before comparison. [Build and rerun
instructions](projects.md) include the settings, verification windows and
the two discarded network checks. All tables use three valid network
passes. No failed delivery in those passes is discarded.

### Capabilities at the tested revisions

**O** means observed here. **D** means stated in the linked documentation
or implemented in the pinned source. A dash means unestablished. Cross-session
means one caller can reuse upload data from another session. Isolation refers to
the scope of stored upload data. Resource limits describe specific controls,
not a demonstrated hard bound on whole-process RSS. Activity is the date of
the tested change, a maintenance signal only. Follow the [revision links and
options](projects.md#builds-and-options) to check a particular release.

| Project | Across sessions | Rebuild check (D) | Empty far side | Response compression (D) | Memory controls (D) | Upload isolation (D) | License (D) | Revision date |
|---|---|---|---|---|---|---|---|---|
| Narrows | O yes | Length + BLAKE3 | O new volume | SSE packing + zstd | Role budgets, bounded queues | Tenant | MIT or Apache-2.0 | 2026-12-21 |
| reply9842 | O yes | BLAKE3 with stock client | O partial | Streaming zstd | History and spool limits | Shared bases | MIT | 2026-12-16 |
| Portway | O yes | DCZ frame checksum, SHA-256 of base | O full retry | Negotiated zstd or gzip | Receiver bytes, bodies per scope | Auth headers | MIT | 2026-12-18 |
| TokZip | O yes | Chunk and recipe checks | O chunk repair | Streaming gzip | Chunk bytes, recipe count | Relay cache | MIT | 2026-12-17 |
| Claude TX Saver | D acknowledged chunks | SHA-256 | O chunk-set retry | No relay codec | Chunk bytes, ID count | Shared per pair | MIT | 2026-11-12 |
| ctx-delta-relay | D session index | BLAKE3 for full and delta | O full retry | Stream passthrough | Cache and in-flight limits | Tenant fingerprint | MIT | 2026-11-26 |
| llm-dedup-relay | O same auth and path | SHA-256 for delta | O full retry | Caddy negotiation, identity client here | Disk file counts, body limit | Client auth + path, shared far cache | MIT | 2026-11-15 |
| Remote magpie | D by route | SHA-256 for DCZ hop | D retry on marked miss | — | Dictionary limits per scope and globally | Caller key + source address | MIT | 2026-12-19 |

Cross-session observations come from the first ten calls on the branch
workload. Three sessions have a first turn. More than seven hits therefore
requires reuse across sessions. A hop-level check can succeed even when a
gateway changes the application request. The fixture checks the final bytes
independently of these mechanisms.

### Host interference

The Linux 7.3.5 host was a shared Ryzen 9 9950X. The driver, upstream,
outer, inner (or far proxy), and relay (or edge proxy) used logical CPUs
8/10/12/14/16 on linear runs and 20/22/24/26/28 on branch runs, one per
physical core. Unassigned SMT siblings averaged 7.9% and 15.4% busy
(linear, 50 and 150 ms), and 1.3% on both branch profiles, with spikes to
100%. Samples in the JSON include startup and a last partial interval.
Small timing differences can reflect interference. These are short
synthetic replays, not capacity or production latency estimates.
