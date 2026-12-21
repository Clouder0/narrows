# Observability design for 0.1.0

Status: slices S1 to S4 (§7) are implemented. Since this page was first
written, `inner_handoff` was removed (code 0x25 stays unused) and
`outer_first_frame` added; implementation added `relay_internal`, the CLOSE
value `CANCELLED`, and names a pool's reason at each charge site instead of
in the pool (D3). [Metrics](../metrics.md) and [operations](../operations.md)
are the operator references. This page keeps the reasoning and the slice plan.

Goal: during an incident such as a load test of mixed large and small
uploads that fails hundreds of requests per run, an operator or the
embedding gateway can tell from metrics and logs what failed, where it was
decided and roughly where the time went, without adding `eprintln!`. Each mechanism below maps to one question
asked during an incident:

| Question | Mechanism |
|---|---|
| What failed, and which site decided it? | closed reason registry (§1) |
| Which hop is slow? | per-hop local stage histograms (§2) |
| What happened to this request on the other machines? | attempt id in each hop's failure line (§3) |
| Is it happening now, and is something down? | five example rules (§5) |
| What does an embedding gateway put into its heartbeat? | minimal typed snapshot (§6) |

## 0 · What goes wrong today

The relay's public error is `Full | Disconnected`, and `impl From<io::Error>
for Error` maps every I/O, protocol and decode failure to `Disconnected`.
`REFUSED` has no payload. The inner sends `CLOSE FULL` from eleven sites.
Under such a load the embedded relay returned `Full` or `Disconnected` for
most failed requests, and the cause was found only by adding `eprintln!` at
each site: a single FULL does not distinguish handoff, readers, working
memory and disk.

| Today | Actual cause |
|---|---|
| `Disconnected` | body larger than `MAX_BODY`, inner allowlist refusal, or no usable lane at the outer (the last two arrive as `CLOSE FAILED` before HEADERS) |
| `Full` | one of five relay pools or slots, unnamed |
| outer `refusals_total{reason="uplink"}` | control queue, small backlog, large backlog, route table or OPEN credit |
| outer `{reason="inner"}` | lane LOAD over threshold, or any of the inner's eleven FULL sites |
| `refusal_max_seconds`, `small_upload_max_seconds` | maximum since process start, so they cannot show a change |

A latency investigation needed `LD_PRELOAD` I/O tracing to find that three batching waits cause
most of the added first-byte time: outer uplink deadline, inner downlink
batching and outer downlink regrouping. No metric shows a per-hop duration.

## 1 · Failure reasons

- **D1. One registry.** `src/reason.rs` defines `enum Reason`. Each variant has
  a fixed `outcome()`, a label token (`as_str()`) and, if it crosses a hop, a
  wire code. No other code creates a failure reason.
- **D2. The reason fixes the outcome.** Every reason has exactly one outcome.

  | Outcome | Meaning | Caller |
  |---|---|---|
  | `complete` | the body reached a valid CLOSE or the declared length | — |
  | `full` | capacity refusal before the last byte was released | retry later or elsewhere. Nothing reached the upstream. |
  | `refused` | deterministic: policy, limits, or a charge larger than a pool's whole limit | do not retry |
  | `disconnect` | a peer or link was unavailable or was lost | retry elsewhere |
  | `error` | failure after the request may have reached the upstream, or a protocol, decode or verification failure | do not retry blindly |
  | `cancelled` | the caller dropped or stopped the attempt | — |
  - Once the relay has yielded an upload's END, the upstream may have the
    whole request. A disconnect-class reason from then on (a lost lane,
    link or stream) becomes `relay_after_release`, outcome `error`, with
    the original reason as `detail`; before END the original reason and
    outcome stay. A BASE or MISS starts a new upload and proves the previous
    one released nothing. The registry keeps one outcome per reason, so
    the change after END is a different reason, not a second outcome.

- **D3. The reason is set where the decision is made.**
  - A budget failure is `Full { oversize }`. The site that takes the charge
    names the pool's reason (`.because(Reason::RelayEncoded)` on the relay),
    so there is no mapping table. `oversize` (the charge exceeds the pool's
    whole limit) becomes `<role>_oversize`, with outcome `refused`, and the
    pool's reason goes into `detail`.
  - The relay has no `From<io::Error>`. Each `?` in `transfer::drive` and
    `connection` names its reason.
  - `Connection::receive` sends the route's reason before it removes a route.
    Today connection.rs:128-135 removes it silently, and the attempt then
    looks like link loss. As a result, `relay_link_lost` comes only from the
    connection's end (`routes.clear()`).
- **D4. Reasons cross hops in one byte.**
  - `REFUSED` gets the payload `[reason]`.
  - WAN `CLOSE` changes from `[code]` to `[reason]`, where 0 means ok and
    1 (`CANCELLED`) answers a relay's `CANCEL`. The separate `FULL`,
    `FAILED` and `RECOVERING` codes go away.
  - The outer forwards the inner's reason unchanged: as REFUSED for `full`,
    as CLOSE otherwise.
  - The relay accepts a failure CLOSE before HEADERS as a terminal failure,
    no longer as a protocol error.
  - An unknown code is a protocol error, because peers run the same version
    and nothing reads an older one. Golden vectors pin the codes.
- **D5. `detail` is a `&'static str`.** It holds the context literal of the
  failure site (`invalid("…")`), or the site's own literal for io, rustls and
  hyper errors. It goes into the log line, never into a label.
- **D6. Errors after HEADERS carry the same `Error`.** The body yields
  `io::Error::new(kind, error)`. Embedders downcast `e.get_ref()` to
  `relay::Error` (§6).

### 1.1 Registry

"Check" names the first thing to look at. Pools are the existing
`*_used_bytes` / `*_limit_bytes` gauges.

**Relay (local)**

| Reason | Outcome | Site | Check |
|---|---|---|---|
| `relay_slots` | full | 8192 attempts in flight | `active_attempts`. Callers do not read their bodies. |
| `relay_work` | full | work pool: scan, plan | `work` pool |
| `relay_metadata` | full | metadata pool | `metadata` pool |
| `relay_encoded` | full | encoded pool | `encoded` pool. Large uploads are waiting on the outer. |
| `relay_responses` | full | responses or per-stream credit while a retryable reply is pending | `responses` pool. The caller reads slowly. |
| `relay_oversize` | refused | one charge exceeds a pool's whole limit (`detail` = pool) | `memory_bytes` against body size |
| `relay_method` | refused | CONNECT | the caller |
| `relay_body_limit` | refused | body > `MAX_BODY`, or headers too large for one OPEN frame | the caller |
| `relay_no_outer` | disconnect | no live outer connection | `outer_connected`, `connect_errors_total` |
| `relay_unbound` | disconnect | the outer advertises a zero volume | outer `lane_online`, inner `worker_ready` |
| `relay_link_lost` | disconnect | the outer connection ended mid-attempt | `outer disconnected` line |
| `relay_stream_reset` | disconnect | h2 error on the upload POST | outer log at that time |
| `relay_protocol` | error | invalid frame or state from the outer | `detail`. A bug or version skew. |
| `relay_decode` | error | IR or DELTAS decode failure | `detail`. A bug. |
| `relay_restore` | error | restore credit exhausted at or after HEADERS | `work` pool |
| `relay_responses_late` | error | response credit exhausted after release | `responses` pool. The caller reads slowly. |
| `relay_verify` | error | MISS on the whole-body resend | `detail`, inner handover lines. A correctness alarm. |
| `relay_internal` | error | the relay's preparation or attempt task panicked, or its encoder failed | `detail`. A bug. |
| `relay_after_release` | error | a disconnect-class reason after the relay yielded the upload's END (or after HEADERS): the upstream may have the request (`detail` = the original reason) | `detail`'s row. Never retried, so the upstream is not called twice. |
| `relay_source` | error | request source read failed, returned a short count or changed between passes | Check the embedding application’s source lifetime and storage. |

**Outer (codes 0x10–0x1f)**

| Reason | Code | Outcome | Site (today's `Refusal`) | Check |
|---|---|---|---|---|
| `outer_control_queue` | 0x10 | full | control queue full (Uplink) | outer CPU. This should not happen. |
| `outer_small_backlog` | 0x11 | full | small pending > `max_wait_ms` × paced rate (Uplink) | `pending_bytes{class="small"}`, `rate_estimate` against `rate_limit` |
| `outer_large_backlog` | 0x12 | full | bytes ahead of a large upload > limit (Uplink) | `pending_bytes{class="large"}` |
| `outer_routes` | 0x13 | full | routes at `MAX_IN_FLIGHT` (Uplink) | `streams`. Long responses hold routes. |
| `outer_opens` | 0x14 | full | OPEN/RESERVE credit (Uplink) | `opens` pool |
| `outer_deadline_admit` | 0x15 | full | admitted bytes cannot drain by the earliest deadline (Deadline) | `large_share_percent`, WAN rate |
| `outer_deadline_expired` | 0x16 | full | deadline passed in queue, or no OPEN after ADMIT (Deadline) | relay `admit` stage |
| `outer_downlink` | 0x17 | full | recent downlink ≥ paced, or lane backlog (Downlink) | `downlink_bytes_total` rate against `rate_limit` |
| `outer_inner_load` | 0x18 | full | lane LOAD ≥ 192 MiB or ≥ 32 readers (Inner) | inner `readers`, `rebuild` pool |
| `outer_oversize` | 0x19 | refused | one charge exceeds a pool's whole limit | `memory_bytes` |
| `outer_no_lane` | 0x1a | disconnect | no usable lane at admission | `lane_online`, inner log |
| `outer_lane_lost` | 0x1b | disconnect | lane went offline with the stream mapped | `WAN lane=… offline` line, inner restart |
| `outer_first_frame` | 0x1c | full | no parser credit or no OPEN/RESERVE within 10 s of the upload POST; answered in the POST body | `parsers` pool, relay CPU |

**Inner (codes 0x20–0x3f)**

| Reason | Code | Outcome | Site | Check |
|---|---|---|---|---|
| `inner_recovering` | 0x20 | full | worker not ready, or no current worker | `worker_ready`, generation lines |
| `inner_routes` | 0x21 | full | bridge routes at `MAX_IN_FLIGHT` | `streams` |
| `inner_ipc` | 0x22 | full | bridge IPC credit | `ipc` pool |
| `inner_streams` | 0x23 | full | worker stream slots | `worker_streams` |
| `inner_uploads` | 0x24 | full | uploads credit for OPEN or BODY | `uploads` pool |
| `inner_readers` | 0x26 | full | all 32 readers in use or large-upload share exhausted | `readers`, [per-tenant limits](uplink.md#7--readers-of-large-uploads-by-tenant) |
| `inner_rebuild_memory` | 0x27 | full | `store.reserve` for scratch or a batch | `rebuild` pool (new gauge) |
| `inner_replies` | 0x28 | full | BASE reply credit | `replies` pool (new gauge) |
| `inner_upstream_stall` | 0x29 | full | upstream took no body bytes within `upstream_write_ms` | inner `connect` stage, the upstream |
| `inner_oversize` | 0x2a | refused | one charge exceeds a pool's whole limit | `memory_bytes` |
| `inner_target` | 0x2b | refused | target outside the allowlist | `allowlist` against relay routes |
| `inner_upstream_connect` | 0x2c | error | DNS, TCP or TLS to the upstream failed | upstream address |
| `inner_upstream_write` | 0x2d | error | upstream closed during the body | the upstream |
| `inner_upstream_read` | 0x2e | error | upstream response failed mid-stream | the upstream. Not narrows. |
| `inner_internal` | 0x2f | error | rebuild task panicked | `detail`. A bug. |

`complete` and `cancelled` carry the reason `none`. When the worker dies, the
inner parent exits today: `pump` returns an error (bridge.rs:454), `serve`
propagates it (generation.rs:258) and `main` exits. In-flight attempts
therefore end `disconnect/outer_lane_lost`, or `error/relay_after_release`
once their END has left. For 0.1.0 the behaviour stays as
it is, but becomes visible. The parent keeps the worker's `Child` and writes
`worker lost code=<exit|signal>` before it exits, where today the status is
discarded (generation.rs:113-114). The restart rule then fires (§5). Open
work after 0.1.0: the parent survives a worker death and respawns it.

### 1.2 Counters

| Family | Change |
|---|---|
| `narrows_relay_attempts_total{outcome,reason}` | `reason` is added. The outcome set becomes `complete full refused disconnect error cancelled`. Only valid pairs are emitted, zeros included (about 47 series). |
| `narrows_outer_failures_total{outcome,reason}` | replaces `refusals_total{reason}`. It counts each upload the outer ends without success, including forwarded inner reasons. |
| `narrows_inner_failures_total{outcome,reason}` | replaces the `full` and `failed` values of `worker_replies_total`, which keeps `base`, `miss` and `complete` |

A replan (BASE or MISS) is a new upload within the same attempt, so the outer
can count up to three uploads per relay attempt. The attempt id joins them.

## 2 · Where the time goes

- **D7. Each role measures only its own stages, with its local monotonic
  clock.** No timing crosses a hop, and the stages are not required to add
  up. The inner worker and parent share the host monotonic clock. READY
  carries the release time on local IPC and ADMIT with a nonzero stream id
  marks the first response body byte. Neither timestamp leaves the inner.
  An operator compares the stage quantiles of the three roles over the
  same window, which is enough to locate the hop that grew.
- No cross-hop number is added. The existing relay `added_first_byte_seconds`
  estimate (READY → first EVENT subtracted) matched paired direct replay
  within 0.3 ms when it was measured. It already answers "narrows or upstream?", and the
  inner `upstream` stage below confirms the answer.

One histogram family per role, using the existing latency buckets (they
resolve the 2 ms FLUSH against the observed 3.2 ms):

| Family | Stage | From → to | Large means |
|---|---|---|---|
| `narrows_relay_stage_seconds{stage}` | `prepare` | attempt start → first upload byte yielded to h2 | scan, encoding, local credit |
| | `admit` | RESERVE yielded → ADMIT (large uploads only) | outer large-queue position |
| | `remote` | last upload byte yielded → first EVENT arrives | everything beyond the relay. Compare with the outer and inner stages. |
| `narrows_outer_stage_seconds{stage,class}` | `queue` | admission → first byte written to the lane | scheduler wait, head-of-line blocking (HOL) behind large uploads (the signal of small requests stuck behind large ones) |
| | `drain` | first OPEN write to the lane → END write for the same upload | pacing, back-pressure, transfer time and waits for GRANT |
| | `hold` | first EVENT from the lane → handed to the relay stream | downlink regrouping |
| `narrows_inner_stage_seconds{stage}` | `rebuild` | END received → last byte released to the upstream writer | store reads, verification, waiting on connect |
| | `connect` | upstream DNS+TCP+TLS | upstream reachability |
| | `upstream` | release → first response byte | upstream service time |
| | `hold` | first upstream byte → first EVENT written to the lane | IR, IPC, downlink batching |

Reading them: if relay `remote` grows while every outer and inner stage stays
flat, the time is on the network, either WAN or relay hop. If inner
`upstream` grows, the upstream is slow. Otherwise the stage that grew names
the hop. Removed: `refusal_max_seconds`, `small_upload_max_seconds` and
`small_uploads_total`, which is the `_count` of `queue{class="small"}`.

## 3 · Following one attempt

- **D11. The attempt id is a random u64 created by the relay**: 32 random bits
  per process start and a 32-bit counter. It is printed as 16 hex digits.
- **D12. The id travels in the fixed prefix of OPEN and RESERVE**, after the
  tenant. That adds 8 bytes per upload. The outer reads it without decoding
  the OPEN and forwards the OPEN unchanged. All uploads of one attempt share
  the id.
- **D13. Each hop writes one failure line** for every upload it ends without
  success, or, on the relay, for every attempt:

  ```text
  narrows: failed attempt=<hex> stream=<id> lane=<n> tenant=<i64> outcome=<o> reason=<r> detail="<literal>"
  ```

  On the relay, `Error` carries the same id (§6), so the embedding gateway can log it next
  to its own request id. Running `grep attempt=<hex>` on the three hosts
  follows one failure.
- **D14. One global limit on failure lines.** Each process writes at most 20
  failure lines per second, and the next written line carries the number it
  skipped (`suppressed=N`). At a few hundred failures per run
  every failure is written. Under heavier overload the counters stay exact,
  and the written lines are a sample. A sample can differ between hops, so a
  given id may be missing on one host.

Existing lifecycle lines stay. One line changes: a failed peer handshake
writes its step, and on a version mismatch both versions
(`connect failed peer=outer step=version local=1 remote=2`).

## 4 · Naming

The existing names are mostly fine. Only names that are wrong or
inconsistent change, and the old names are not kept as aliases:

| Change | Why |
|---|---|
| `narrows_outer_refusals_total{reason}` → `narrows_outer_failures_total{outcome,reason}` | it now counts all failures by registry reason |
| inner `worker_replies_total{outcome="full"\|"failed"}` → `narrows_inner_failures_total{outcome,reason}` | same, on the inner |
| relay `refusals_total`, `verification_errors_total` removed | duplicates of `attempts_total{reason=…}` |
| relay `connect_errors_total{reason}` → `{step}` with `tcp tls version protocol`; inner `lane_errors_total` → `connect_errors_total{step}` + `disconnects_total` | `reason` is reserved for the registry. The inner now matches the relay. |
| inner `store_errors_total{reason}` → `{op,kind}` with `kind` = `limit disk_full io` | `reason` is reserved for the registry. `kind` separates a full filesystem from a store at its configured limit. |
| `refusal_max_seconds`, `small_upload_max_seconds`, `small_uploads_total` removed | replaced by stage histograms (§2) |
| new: relay, outer and inner `stage_seconds`; inner `rebuild_used_bytes` / `rebuild_limit_bytes` and `replies_used_bytes` / `replies_limit_bytes` | stages, and the pools behind two inner reasons |

## 5 · Alerts and dashboard

Ship `examples/prometheus-rules.yml` with five rules. A test checks that every
family it uses exists in `tests/metrics.txt`, as the dashboard test already
does. The thresholds are starting points.

| Rule | Expression (sketch) | For | Check first |
|---|---|---|---|
| `NarrowsFailures` | per instance and reason: `rate(narrows_relay_attempts_total{outcome!~"complete\|cancelled"}[5m])` / `rate(narrows_relay_attempts_total[5m])` > 0.02 | 5m | the reason's row in §1.1. The outer and inner `failures_total` show the same reason at the deciding hop. |
| `NarrowsRestart` | `resets({__name__=~"narrows_.+_uptime_seconds"}[15m]) > 0` | 0m | exit status. On the inner, the `worker lost` line. |
| `NarrowsDown` | `narrows_relay_ready == 0 or narrows_outer_ready == 0 or narrows_inner_ready == 0 or narrows_outer_lane_online == 0` | 2m | `/status` peers, `connect failed` lines |
| `NarrowsPeerVersion` | `increase(narrows_relay_connect_errors_total{step="version"}[5m]) > 0`, and the same for the inner | 0m | the versions in the `connect failed` line |
| `NarrowsStore` | `increase(narrows_inner_store_errors_total[10m]) > 0` | 0m | `op` and `kind`. `disk_full` and `limit` mean dedup has stopped while requests still succeed. |

Dashboard: replace "Relay outcomes" and "Outer refusals" with failures by
reason for each role, and add one panel with the stage p99 of all three
roles.

## 6 · What an embedding gateway gets

- **D15. `Relay::snapshot() -> relay::Snapshot`.** It is a plain `Serialize`
  struct with only what the gateway heartbeat needs:
  - `connected` and `forwarding`
  - attempts by `(outcome, reason)`
  - the existing `Traffic`
  - `outer_stalls` and `hint_evictions`

  It replaces the heartbeat's reads of the public `Stats` atomics, which
  become private.
- **D16. `Error` becomes `struct Error { attempt: AttemptId, reason: Reason }`**
  with `outcome()`. Body errors after HEADERS carry the same value (D6).
  The gateway logs `narrows_attempt` and `narrows_reason` in its failure line
  and bases its retry decision on `outcome()`: retry `full` and `disconnect` on
  another egress, never retry `refused`.

## 7 · Slices

| Slice | Scope | Tests that fail when it is wrong |
|---|---|---|
| **S1 · Relay reasons** (1 d) | `reason.rs`, `Full { pool, oversize }`, explicit reasons on route removal, new `Error` and `AttemptId` (no wire change yet), body errors, `attempts_total{outcome,reason}`, removal of `From<io::Error>`, `Relay::snapshot()` | Table-driven: one fixture per relay-local reason triggers that site only, for example a pool one byte short, a charge one byte over a limit, slots exhausted, no outer, zero volume, CONNECT, oversized body, a corrupt frame, and response credit exhausted before and after READY. Each fixture asserts `Error.reason` and that exactly that series rose by 1. `cargo mutants --in-diff` on the reason sites: swapping a reason fails a test. |
| **S2 · Reasons across hops and attempt id** (1 d) | REFUSED and CLOSE reason byte, outer `Refusal` and inner codes split per §1.1, `failures_total` on outer and inner, attempt id in OPEN/RESERVE, failure lines with the global limit, `worker lost` line, connect `step`, store `kind`, §4 renames, golden vectors | `tests/link.rs` case per outer and inner reason with tuned limits: the relay's `Error.reason` equals the deciding site's reason, and both hops' counters agree. Vectors cover each new frame form, and a test rejects an unknown code. A limiter test under virtual time: 1,000 failures in one second produce 20 lines, and the next line carries `suppressed=980`. |
| **S3 · Stages, rules, docs** (1 d) | §2 histograms, the two new inner pools, `prometheus-rules.yml`, dashboard panels, metrics.md and operations.md | Virtual time with one injected delay per stage (the upstream sleeps, outer pacing is held, inner IPC is delayed): only that stage's histogram moves, by the delay ± one timer tick. Golden metric list, dashboard and rules reference only existing families. `just bench quick` before and after under the load lock: unchanged wire bytes vs 5790ea0e (S2 already added the attempt id), CPU per request within 1%. |
| **S4 · Drill** (0.5 d) | five CLI cases in the style of `tests/observability.rs` (real processes, private ports) | **Stop outer**: in-flight attempts before END end `relay_link_lost`, new ones `relay_no_outer`. **Kill worker** (SIGKILL by recorded PID): a `worker lost code=signal` line, the inner exits, and in-flight attempts before END end with `outer_lane_lost` with matching `attempt=` lines on the relay and outer. **Version mismatch** (test build with another wire fingerprint): `connect_errors_total{step="version"}` on relay and inner, version logs for both peers on outer. **Target outside allowlist**: `refused/inner_target`, with the same id on all three hops. **Inner saturation** (one tenant with more than 32 concurrent large cold uploads): `full/inner_readers`, `readers` at 14 per [uplink §7](uplink.md#7--readers-of-large-uploads-by-tenant). Each case asserts only on `/metrics` and stderr. |

Total: about 3.5 days.
