# Observability design for 0.1.0

Status: design, not implemented. Base: main 3c3c48a. When this design is
implemented, [metrics.md](../metrics.md) and [operations.md](../operations.md)
become the reference and this page keeps the reasoning and the slice plan.

Three groups read the signals. Operators run narrows standalone and see only
its metrics, logs and admin listener. Embedders, badjack first, run the relay
in-process and need typed values, not scraped text. The implementer needs
tables precise enough to code and test against.

Every signal answers one of four questions:

1. **What failed, and where was it decided?** One closed reason per terminal
   outcome. The reason is set at the site that made the decision and is
   carried unchanged to the relay (§1).
2. **Where did the time go?** Each process measures local durations with its
   own monotonic clock. The relay adds them up per attempt, and the residual
   is the network (§2).
3. **What happened to this one attempt?** A random attempt id appears in every
   hop's records for that attempt. A bounded ring on the admin listener holds
   recent failed and slow attempts (§3).
4. **Is it getting worse?** Prometheus families under one naming rule (§7), a
   shipped rules file (§6) and a typed snapshot for embedders (§8).

## 0 · What goes wrong today

The relay's public error is `Full | Disconnected`, and `impl From<io::Error>
for Error` maps every I/O, protocol and decode failure to `Disconnected`. The
outer sends `REFUSED` with no payload. The inner sends `CLOSE FULL` from
eleven different sites. Under the T-391 load the embedded relay returned
`Full` or `Disconnected` for most failed requests. The cause was found only by
adding `eprintln!` at each site. The T-391 report says "统一 FULL 不区分交接、reader、工作集和盘":
a single FULL hides whether it came from handoff, readers, working memory or
disk. These mismatches are visible in the code:

| Today | Actual cause | Problem |
|---|---|---|
| `Disconnected` | Body larger than `MAX_BODY` (`ensure` in `prepare`) | Deterministic. A retry cannot succeed. |
| `Disconnected` | Inner allowlist refusal (`CLOSE FAILED` before HEADERS, so "EVENT or CLOSE before HEADERS") | Configuration error shown as a link fault. |
| `Disconnected` | The outer had no usable lane (`CLOSE FAILED` at admission) | WAN outage looks the same as a relay-hop outage. |
| `Full` | Any of slots, work, metadata, encoded or responses credit on the relay | The pool is unknown. |
| outer `refusals_total{reason="uplink"}` | Control queue, small backlog, large backlog, route table or OPEN credit | Five causes share one label. |
| outer `{reason="inner"}` | Lane LOAD over threshold, or any of the inner's FULL sites | Eleven inner causes look like one. |
| inner `CLOSE FULL` | Route table, IPC, stream slots, uploads, 10 ms handoff, readers, rebuild memory, BASE replies, upstream write stall | Never split anywhere. |
| `refusal_max_seconds`, `small_upload_max_seconds` | Maximum since process start | Cannot show a change and cannot be alerted on. |

T-377 had to use `LD_PRELOAD` I/O tracing to find that three batching waits
cause 76% of the added first-byte time: outer uplink deadline, inner downlink
batching and outer downlink regrouping. The current metrics have no per-hop
histogram, so that ranking cannot be reproduced from the metrics.

## 1 · Failure reasons

### 1.1 Decisions

- **D1. One registry.** `src/reason.rs` defines `enum Reason`, with one
  variant per decision site class. Each variant has a fixed `outcome()`, a
  label token from `as_str()`, a wire code if it crosses a hop, and a
  documentation line. No other code creates a failure reason.
- **D2. The reason fixes the outcome.** Reasons do not share an outcome, and
  the outcome is never chosen separately. The six relay outcomes are:

  | Outcome | Meaning | What the caller does |
  |---|---|---|
  | `complete` | HTTP body reached a valid CLOSE or the declared length | — |
  | `full` | Capacity refusal before the last byte was released | Retry later or elsewhere. Nothing reached the upstream. |
  | `refused` | Deterministic refusal by policy or limits, including a charge larger than a pool's whole limit | Do not retry. Fix the request or the configuration. |
  | `disconnect` | A peer or link was unavailable or was lost | Retry elsewhere. After READY the upstream may already have the request. |
  | `error` | A failure after the request may have reached the upstream (local credit, the upstream itself), or a protocol, decode or verification failure | Do not retry blindly: the upstream may have acted. Repeated errors indicate a bug, a slow caller or a broken upstream. |
  | `cancelled` | The caller dropped the attempt, or stopped it through `AttemptMeter::stop` (`meter.stopped()` today) | — |

- **D3. The reason is decided where the decision is made.** A budget `Full`
  carries the id of its pool and whether the request exceeded the pool's whole
  limit (`Full { pool, oversize }`). A failed take on the encoded pool becomes
  `relay_encoded`, with no mapping table. An oversize take becomes
  `<role>_oversize` (refused, `detail` = pool name), because waiting cannot
  help. An outer `Refusal` variant is a `Reason`. The inner's `u8` close codes
  become `Reason`. The relay has no `From<io::Error>`. Each `?` on an I/O
  result in `transfer::drive` and `connection` names its reason explicitly:
  `relay_protocol` for peer input that fails validation and
  `relay_stream_reset` for an h2 error on the upload POST. A route is never
  removed silently. `Connection::receive` sends the route's reason before
  removing it: `relay_responses` while a retryable reply is pending, and
  `relay_responses_late` after release (connection.rs:128-135 today removes
  the route without one). `relay_link_lost` therefore comes only from the end
  of the connection (`routes.clear()`).
- **D4. Reasons cross hops on the wire.** `REFUSED` gets a one-byte payload
  `[reason]`. WAN `CLOSE` changes from `[code]` to `[reason, timings…]`.
  Reason 0 means ok, and the timings are described in §2.3. `RECOVERING`,
  `FULL` and `FAILED` stop being separate codes. The outer forwards the
  inner's reason unchanged, as REFUSED for `full` reasons and as CLOSE
  otherwise. The relay accepts a CLOSE with a nonzero reason before HEADERS
  as a terminal failure, not as a protocol error. An unknown code on the wire
  is a protocol error, because peers must run the same version (D-129). Wire
  codes are assigned in `wire.rs` and pinned by golden vectors.
- **D5. Detail goes to records, not labels.** Protocol and decode failures
  keep the static context string they already have (`invalid("…")`). It
  appears as `detail="…"` in the log event and the ring record, never as a
  label. `detail` is a `&'static str` by type. Errors from io, rustls or hyper
  map to the literal of the site where they occur and are never formatted
  with `to_string()`. A rustls `NotValidForName`, for example, prints the
  target name.
- **D6. Errors after HEADERS carry their reason too.** The response body
  yields `io::Error::new(kind, reason)`. Embedders read it with
  `e.get_ref().and_then(|e| e.downcast_ref::<Reason>())`. The body uses this
  same mechanism for every failure.

### 1.2 Reason table

The prefix is the role that decides. The code column is the wire code for
reasons that cross a hop. A dash means the reason stays local to the relay.
"First check" is the first thing the operator looks at.

**Relay (local)**

| Reason | Outcome | Site | First check |
|---|---|---|---|
| `relay_slots` | full | `slots.try_acquire` (8192 attempts in flight) | `narrows_relay_attempts_in_flight`. Callers hold attempts open (unread bodies). |
| `relay_work` | full | work pool: scan, plan, restore | `narrows_budget_used_bytes{pool="work"}` against its limit |
| `relay_metadata` | full | metadata pool in `prepare` | pool `metadata` |
| `relay_encoded` | full | encoded pool in `encoding_credit` | pool `encoded`. Large uploads queue behind a slow outer. |
| `relay_responses` | full | responses or per-stream credit while a retryable reply is pending | pool `responses`. The caller reads too slowly. |
| `relay_oversize` | refused | a single charge larger than a pool's whole limit (`detail` = pool) | `memory_bytes` against the largest body |
| `relay_method` | refused | CONNECT | the caller |
| `relay_body_limit` | refused | body > `MAX_BODY` | the caller, `max_body_bytes` |
| `relay_no_outer` | disconnect | no live connection | `narrows_peer_connections{peer="outer"}`, `narrows_peer_failures_total{step}` |
| `relay_unbound` | disconnect | the outer advertises a zero volume (no lane reports LOAD) | outer `/status` lanes, outer `narrows_lane_up`, inner `narrows_inner_worker_ready` |
| `relay_link_lost` | disconnect | the outer connection ended during the attempt (`routes.clear()` only) | the `peer down` log line, outer restarts |
| `relay_stream_reset` | disconnect | h2 error on the upload POST | outer logs at the same time |
| `relay_protocol` | error | invalid frame or state from the outer | `detail`. This is a bug or version skew. |
| `relay_decode` | error | IR or DELTAS decode, restore record size | `detail`. This is a bug. |
| `relay_restore` | error | restore credit exhausted at or after HEADERS | pool `work` |
| `relay_responses_late` | error | responses or per-stream credit exhausted after release (READY, HEADERS, EVENT) | pool `responses`. The caller reads too slowly. |
| `relay_verify` | error | MISS on the whole-body resend | `detail`, the inner `worker` and handover log lines, peer versions. A whole-body resend reads no base, so the cause is the gate, a hash mismatch, decoding, or the handover deadline dropping the upload sender (rebuild.rs:264-267). This is a correctness alarm. |

**Outer (wire codes 0x10–0x1f)**

| Reason | Code | Outcome | Site (today's `Refusal`) | First check |
|---|---|---|---|---|
| `outer_control_queue` | 0x10 | full | control queue at `MAX_IN_FLIGHT` (Uplink) | outer CPU and the h2 writer. This should never happen. |
| `outer_small_backlog` | 0x11 | full | small pending > `max_wait_ms` × paced rate (Uplink) | `narrows_outer_pending_bytes{class="small"}`, `wan_estimate` against `wan_limit` |
| `outer_large_backlog` | 0x12 | full | bytes ahead > limit for a large upload (Uplink) | `pending_bytes{class="large"}`, the top tenants in `/status` |
| `outer_routes` | 0x13 | full | routes at `MAX_IN_FLIGHT` (Uplink) | `narrows_streams`. Long responses hold routes. |
| `outer_opens` | 0x14 | full | OPEN/RESERVE credit (Uplink) | pool `opens` |
| `outer_deadline_admit` | 0x15 | full | admitted bytes cannot drain by the earliest deadline (Deadline) | `large_share_percent`, WAN rate |
| `outer_deadline_expired` | 0x16 | full | job deadline passed in queue, or no OPEN followed ADMIT (Deadline) | the relay's `admit` and `upload` stages. The relay is slow to encode. |
| `outer_downlink` | 0x17 | full | recent downlink ≥ paced, or lane backlog (Downlink) | `narrows_wan_bytes_total{direction="downlink"}` rate against `wan_limit` |
| `outer_inner_load` | 0x18 | full | lane LOAD reports ≥ 192 MiB or ≥ 32 readers (Inner) | inner `readers`, pools `rebuild` and `uploads` |
| `outer_no_lane` | 0x19 | disconnect | no usable lane at admission | `narrows_lane_up`, inner logs |
| `outer_lane_lost` | 0x1a | disconnect | lane went offline with the stream mapped | `peer down peer=inner` log line |
| `outer_cancel_tail` | 0x1b | cancelled | cancelled before admission with more than the cancel tail left | — (counted, not a fault) |
| `outer_reserve_abandoned` | 0x1c | cancelled | reserved stream ended without its OPEN, before the deadline (admission.rs:205-206) | — (the relay gave up) |
| `outer_oversize` | 0x1d | refused | a single charge larger than a pool's whole limit | `memory_bytes` |

**Inner (wire codes 0x20–0x3f)**

| Reason | Code | Outcome | Site | First check |
|---|---|---|---|---|
| `inner_recovering` | 0x20 | full | worker not ready, or no current worker (`RECOVERING`) | `narrows_inner_worker_ready`, generation log |
| `inner_routes` | 0x21 | full | bridge routes at `MAX_IN_FLIGHT` | `narrows_streams` |
| `inner_ipc` | 0x22 | full | bridge IPC credit | pool `ipc`. The worker is slow to consume. |
| `inner_streams` | 0x23 | full | worker stream slots | `narrows_inner_worker_streams` |
| `inner_uploads` | 0x24 | full | uploads credit for OPEN or BODY | pool `uploads` |
| `inner_handoff` | 0x25 | full | BODY handoff waited 10 ms | `inner_stage_seconds{stage="rebuild"}`, worker CPU |
| `inner_readers` | 0x26 | full | 32 readers in use | `narrows_inner_readers`. Many concurrent large rebuilds. |
| `inner_rebuild_memory` | 0x27 | full | `store.reserve` for scratch or a batch | pool `rebuild` |
| `inner_replies` | 0x28 | full | BASE reply credit | pool `replies` |
| `inner_upstream_stall` | 0x29 | full | upstream did not accept body bytes within `upstream_write_ms` | `inner_stage_seconds{stage="connect"}`, the upstream |
| `inner_target` | 0x2a | refused | target outside the allowlist | inner `allowlist` against relay routes |
| `inner_oversize` | 0x2b | refused | a single charge larger than a pool's whole limit | `memory_bytes` |
| `inner_upstream_connect` | 0x2c | error | DNS, TCP or TLS to the upstream failed | the upstream address and inner egress |
| `inner_upstream_write` | 0x2d | error | upstream closed while the body was being written | the upstream |
| `inner_upstream_read` | 0x2e | error | the upstream response failed mid-stream (after HEADERS) | the upstream. This is not narrows. |
| `inner_internal` | 0x2f | error | rebuild task panicked or join failed | `detail`, a bug |
| `inner_cancel_ipc` | 0x30 | cancelled | CANCEL found no IPC credit, so the route was dropped (bridge.rs:331-336) | pool `ipc` |

There is no `inner_worker_lost`. Today a worker exit makes the inner parent
exit too: `pump` returns an error (bridge.rs:454), `serve` propagates it
(generation.rs:258) and `main` exits. In-flight attempts therefore end
`disconnect/outer_lane_lost` at the outer. Making the parent survive a worker
loss is a behaviour change outside this design. The coordinator ruled to
keep today's behaviour for 0.1.0 and to record the change as open work (§10).
This design only makes the exit visible: the parent keeps the worker
`Child`, logs `worker state=lost code=<exit|signal>` before it exits
(today the status is discarded, generation.rs:113-114), and
`NarrowsRestart` fires.

`complete` uses the reason `none`. The relay counts every cancellation as
`cancelled/none`, because the caller decided. The outer and the inner count
their own `cancelled` reasons. Records of cancelled attempts carry the last
stage reached (§3.2). Apart from that, an outer or inner reason appears on the
relay only when its wire code arrived. The relay never infers a remote reason.

### 1.3 Where reasons are counted

| Family | Role | Labels |
|---|---|---|
| `narrows_relay_attempts_total` | relay | `outcome`, `reason`: every valid pair, zeros included (≈ 50 series) |
| `narrows_relay_failed_seconds` | relay | `outcome` = `full`, `refused`, `disconnect`, `error`. Histogram of attempt start → failure, which replaces `refusal_max_seconds`. |
| `narrows_outer_uploads_total` | outer | `outcome`, `reason`: outer reasons plus forwarded inner reasons, plus `complete`, `cancelled`, and `relay_protocol` for bad relay input |
| `narrows_inner_uploads_total` | inner | `outcome`, `reason`: inner reasons plus `complete`, `cancelled` |
| `narrows_relay_replans_total`, `narrows_inner_replans_total` | relay, inner | `kind` = `base`, `miss`. These are not terminal, so they are kept apart from outcomes. |

The outer counts an upload once, at its terminal frame. A replan is a new
upload stream within the same attempt, so one relay attempt can be counted as
up to three outer uploads. The `attempt` id in §3 joins them.

## 2 · Where the time goes

### 2.1 Decisions

- **D7. Only durations cross hops, never timestamps.** Each hop reports
  durations it measured with its own `Instant`. The receiver subtracts them
  from its own span. Clocks on different machines are never compared.
- **D8. Every hop reports its residence in-band, as soon as it is known.**
  First-byte stages travel in a `TIMINGS` frame. The inner sends it right
  after the first EVENT, and the outer appends its own stages and forwards
  it. End stages ride on the terminal `CLOSE`. The relay therefore has the
  first-byte breakdown of every attempt that delivered a first byte. That
  includes streams the caller later cancels, which is common for coding
  agents (§2.3). It costs about 20 bytes per attempt on the downlink.
- **D9. The relay computes added time.** `added_first_byte = first_byte −
  upstream` and `added_end = end − upstream_end` use the inner's in-band
  upstream durations. This replaces the current READY→EVENT approximation,
  which also subtracts WAN queuing.
- **D10. One duration bucket set** with resolution at the 1–5 ms timer scale
  (2 ms FLUSH against the 3.2 ms T-377 observed) and long-stream coverage
  (bounds in seconds): 0.00005, 0.0001, 0.00025, 0.0005, 0.001, 0.0025,
  0.005, 0.01, 0.025, 0.05, 0.1, 0.25, 0.5, 1, 2.5, 10, 30, 120 and +Inf.
  The byte buckets do not change.

### 2.2 Stages

A slow request is attributed by stage. An *upload* is one stream. An *attempt*
can contain several uploads after BASE or MISS. The first-byte stages are
consecutive, and their sum is `first_byte` by construction. A stage that
does not apply, such as `admit` for a small upload or `replan` without BASE
or MISS, is absent rather than 0. It is not observed in the histogram and is
`None` in `Record`.

```text
first_byte = replan + prepare + admit + upload            (relay, local)
           + relay_hop                                    (relay, residual)
           + outer_drain + wan + outer_hold               (outer, local)
           + inner_rebuild + upstream + inner_hold        (inner, local)
           + deliver                                      (relay, local)
```

| Stage | Measured by | From → to (on the final upload) | What a large value means |
|---|---|---|---|
| `replan` | relay | attempt start → start of the final upload (only after BASE or MISS) | cold base, or a BASE round trip |
| `prepare` | relay | final upload start → first upload byte yielded to h2 | scan, hint lookup, encoding, local credit |
| `admit` | relay | RESERVE yielded → ADMIT received (large uploads only) | outer large queue position |
| `upload` | relay | ADMIT, or first yield for small → last upload byte yielded | relay-hop or WAN flow control backpressure on large bodies |
| `relay_hop` | relay | (last upload byte yielded → first EVENT arrival) − the outer and inner parts reported in-band | relay↔outer RTT, TLS/h2 queuing, relay runtime delay |
| `outer_drain` | outer | last upload byte received → last upload byte written to its lane | uplink scheduler: FLUSH deadline, pacing, HOL behind large uploads |
| `wan` | outer | (last upload byte received → first EVENT handed on) − drain − hold − inner parts | WAN RTT and lane queuing at both ends |
| `inner_rebuild` | inner | END received by the parent → last byte released to the upstream writer | IPC, store reads, decompression, verification, waiting for the upstream connection |
| `upstream` | inner | release → first response body byte from the upstream | upstream service time. Not narrows. |
| `inner_hold` | inner | first upstream byte → first EVENT written to the lane | IR encode, worker→parent IPC, downlink batching |
| `outer_hold` | outer | first EVENT from the lane → handed to the relay h2 stream | downlink regrouping and recompression |
| `deliver` | relay | first EVENT arrival → first decoded bytes yielded to the caller | decode and caller polling |

Three more durations are measured but are not part of the sum:

| Stage | Measured by | Meaning |
|---|---|---|
| `connect` | inner | upstream DNS+TCP+TLS. It overlaps `inner_rebuild` and is reported on its own so that a slow connect is not blamed on the store. |
| `queue` | outer | admission → first byte written to the lane. It is the scheduler wait seen by the first byte, split by class, and it is the HOL signal T-391 needed. |
| `upstream_end` | inner | release → upstream EOF. It is used only for `added_end`. |

Negative residuals come from overlap or timer granularity. They are clamped to
zero and counted in `narrows_relay_clamped_residuals_total`. If this counter
grows faster than about 1% of attempts, a stage definition is wrong, and the
implementer fixes the definition. The tolerance is not widened.

### 2.3 In-band format

`TIMINGS` is a new downlink frame, sent once per upload stream right after
its first EVENT. Its payload holds varint microseconds in this order:
`inner_rebuild, upstream, inner_hold, connect`. The outer appends
`outer_drain, wan, outer_hold` and forwards it. The relay does not deliver
`TIMINGS` to the caller. The WAN `CLOSE` with reason 0 carries one varint,
`upstream_end`. A CLOSE with a nonzero reason carries no timings. The golden
vectors pin every form, and `narrows dump` names the frame.

### 2.4 Histograms

| Family | Labels | Samples |
|---|---|---|
| `narrows_relay_stage_seconds` | `stage` = all 12 first-byte stages; `class` = `small`, `large` | one per attempt and applicable stage once the first byte is delivered. A remote stage is recorded only when `TIMINGS` arrived. |
| `narrows_relay_first_byte_seconds`, `narrows_relay_end_seconds` | `class` | unchanged meaning |
| `narrows_relay_added_first_byte_seconds`, `narrows_relay_added_end_seconds` | `class` | D9. `class` keeps the WAN upload time of large bodies out of the small-request quantiles. |
| `narrows_relay_failed_seconds` | `outcome` | attempt start → failure (§1.3) |
| `narrows_outer_stage_seconds` | `stage` = `queue`, `drain`, `wan`, `hold`; `class` = `small`, `large` | one per upload that reached the stage (`wan` and `hold` once `TIMINGS` passes) |
| `narrows_inner_stage_seconds` | `stage` = `rebuild`, `connect`, `upstream`, `hold` | one per upload that reached the stage |

The relay histogram covers the whole path, so an embedder like badjack has
the full breakdown without scraping the outer or the inner. The outer and
inner keep their own histograms for their operators and for attempts that
failed before any in-band timing came back.

## 3 · Per-attempt correlation

### 3.1 Decisions

- **D11. The attempt id is a random u64 created by the relay.** The high 32
  bits are random per relay process start and the low 32 bits count up.
  Counting up gives uniqueness within a process. At 833 attempts/s the
  counter wraps after 59 days, and an id is only used to join records within
  a few minutes. The id is printed as 16 lowercase hex digits. It contains no
  tenant, content or time information. Two ids from one process reveal that
  relay's attempt rate. Only operators see ids, so this design accepts that
  and does not add a keyed permutation.
- **D12. The id is carried in the fixed prefix of OPEN and RESERVE**, after
  the tenant, so the outer reads it without decoding the OPEN. That adds
  8 bytes per upload. The outer forwards the OPEN unchanged and the inner
  reads the id from it. All uploads of one attempt share the id.
- **D13. Every hop puts the id in every record of that attempt:** log events,
  ring records, the embedder `Record` and `Error`. Hop-local stream ids and
  lanes are printed next to it, so a record can be joined to the
  frame-level `narrows dump`.
- **D14. A ring is better than more log lines.** A per-attempt line on every
  failure is either unbounded under overload (T-391 had hundreds of FULLs per
  run, and stderr writes then slow the overloaded process) or rate-limited
  so that it loses the attempt being looked for. Each process therefore keeps
  two bounded rings, exposed at `GET /attempts`:
  - `failed`: the last 16 records per reason, for every non-`complete`
    reason. Keeping them per reason means one flooding reason cannot push out
    a rare one or the attempt being joined. Cancellations are included only
    when they lasted at least 1 s, so a narrows-caused caller timeout, for
    example badjack's `timeout_at` around `send_until`, stays visible.
  - `slow`: the 32 slowest completed records in each of the current and the
    previous minute, ranked by local time. Local time is added first byte on
    the relay, `queue + drain + wan + hold` on the outer and
    `rebuild + hold` on the inner.

  `GET /attempts?id=<hex>` filters by attempt. `narrows attempts <admin>
  [id]` prints the result. The rings are filled only on failure, or when a
  completed record beats the current minimum, so the success path pays one
  comparison. At about 200 bytes per record, 50 reasons × 16 plus 64 slow
  records use under 200 KiB per process.

### 3.2 Records

The relay returns one `relay::Record` type to the access log, the ring and the
embedder:

```text
Record { attempt, uploads (1..=3), outcome, reason, detail?, status?,
         last_stage (where a cancelled or failed attempt stopped),
         class (small|large), request_bytes, stages (§2.2, Option<µs>),
         first_byte?, end?, added_first_byte?, added_end?, traffic: Traffic }
```

The outer's ring record has `attempt, stream, lane, tenant, class, size,
outcome, reason, queue, drain, wan, hold`. The inner's has `attempt, stream,
lane, generation, tenant, outcome, reason, detail?, status?, rebuild,
connect, upstream, hold`.

### 3.3 Log events

Diagnostics stay on stderr with the `narrows: ` prefix. Every line has the
form `narrows: <event> key=value …`. The event and the keys are fixed tokens.
A value is a number, a registry token, a hex id or a quoted static literal.

| Event | Role | Level and limiter | Keys |
|---|---|---|---|
| `attempt` | all | Warn for a non-complete outcome other than `cancelled`, one line per reason per 10 s with `suppressed=N` (`narrows_log!(Warn[reason; N])`). Info for every attempt when `[log] access = true` (now on every role). | `attempt stream lane tenant class outcome reason detail status size last_stage` + the role's stage keys `<stage>_us` |
| `refusals` | outer, inner | Warn, at most once per second when nonzero | one `<reason>=n` per nonzero full reason in the window. This replaces `FULL uplink_wait=…`. |
| `stall` | outer | Warn | `paced_bytes_per_second small_bytes large_bytes` |
| `peer up`, `peer down` | all | Event | `peer lane addr streams cause` (`cause` on down: `closed`, `keepalive`, `protocol`, `replaced`) |
| `peer failed` | all | Warn, per peer and lane | `peer lane step` (`tcp tls version protocol`), and `local remote` versions when `step=version` |
| `reload` | all | Event | `result digest detail` |
| `worker` | inner | Event | `state` (`started ready switching drained lost`) `generation` `code` (exit or signal on `lost`) |
| `store` | inner | Event or Error | `op` (`open recover publish read checkpoint`) `result kind detail`. `kind` = `limit` (configured capacity reached, log.rs:303), `disk_full` (ENOSPC from `fallocate` or a write, log.rs:315-322) or `io`. |

Embedded relays write to the host's stderr, as they do today. Badjack logs
`narrows_attempt=<hex> narrows_reason=<token>` in its own request failure
line. That gives one join key from its usage event to the outer and inner
rings.

## 4 · Cardinality and cost

- **Labels** are only `outcome reason stage step cause class pool peer lane
  kind direction op result role version wire`, each with a closed set fixed
  by the code. The largest counter family is relay `attempts_total` with
  about 50 series. The largest histogram is relay `stage_seconds` with
  12 stages × 2 classes × 20 lines. A relay exports fewer than 1,000 sample
  lines and an outer or inner fewer than 500.
- **Never a label:** tenant, session, attempt id, stream id, target, path,
  HTTP status, peer address, generation (it is a gauge value), detail
  strings. Tenants are unbounded (badjack passes one per account). The
  question "is one tenant causing it" is answered by the tenant field in ring
  records and by `/status` `queue.top_tenants`: the 8 largest pending-byte
  tenants, computed at status time from the existing scheduler map. The
  tenant may be printed only because it is never an unkeyed credential hash
  (§5).
- **Per-attempt budget, per role:** at most 2 µs of CPU, 32 wire bytes and
  no extra syscalls on the success path. The estimate is about 12 `Instant`
  reads (vDSO, ~25 ns each), about 12 histogram observations (two relaxed
  atomics each) and one ring comparison. That is under 1 µs per role,
  against the 4,485 µs of CPU per request measured in T-377 (<0.03%). The
  wire cost is 8 bytes in OPEN, 1 byte in REFUSED and about 16–24 bytes in
  `TIMINGS` and CLOSE together. Logging on failure is bounded by the limiter at one line per reason
  per 10 s.
- **Measured, not assumed:** slice S5 runs `just bench quick` before and
  after under the load lock. It compares the deterministic wire counters
  exactly, against +8 B per upload and ≤ 24 B per response, and checks core
  ms per request (≤ +1%) and first-byte p50 (≤ +0.05 ms).

## 5 · Privacy

The rule does not change: request content, headers, keys and credentials never
appear in logs, errors, metrics, `/status` or `/attempts`. This design adds
these allowed identifiers:

| Allowed | Where | Why it is safe |
|---|---|---|
| attempt id | logs, rings, `Record`, `Error` | random, carries no information |
| hop-local stream id, lane, generation | logs, rings | transport state |
| tenant | logs, rings, `/status` top tenants | an opaque integer that is already on the wire to every hop, and is keyed or non-secret by construction (below) |
| sizes, durations, HTTP status code | logs, rings | metadata already in the access log |
| reason token, static `detail` | everywhere / logs and rings | compile-time literals |
| peer socket address | `peer *` lifecycle events only | infrastructure, not tenant data |

**Rule: no unkeyed hash of a credential appears anywhere in narrows**, in
any log, ring, metric label or `/status` output. Today the standalone relay
derives the tenant as the first 8 bytes of unkeyed `blake3(Authorization or
x-api-key)` (bin config/relay.rs:111-154). That allows offline confirmation of
a guessed Basic credential or weak key from any log line. As ruled by the
coordinator, the standalone relay derives the tenant with keyed BLAKE3
instead:

- The secret comes from a key file named in relay config (`tenant_key`).
- The key file is required whenever tenants come from `Authorization` or
  `x-api-key`. If it is missing or unreadable, the relay refuses to start
  with a clear message. There is no generated default and no unkeyed
  fallback.
- operations.md gives the one-line command that creates the key (32 random
  bytes, mode 0600). It tells embedders to pass a keyed or non-secret tenant
  (badjack passes `account_id`).
- Stored bases are invalidated once by the change (D-129).

Never: body bytes or digests (a BLAKE3 name confirms a guessed body), base
names, hints, session values, header names or values, path or query, target
authority, TLS identities, upstream error bodies. Slice S4 adds a canary
test. A body, header value, path, session, target and credential each
contain a distinct canary. The test also checks that the unkeyed credential
hash does not appear. It drives success and every reachable failure through
the CLI roles, including a TLS name mismatch. It then checks that no canary appears in any stderr, `/metrics`,
`/status` or `/attempts` output.

## 6 · Alerting and dashboard

Ship `examples/prometheus-rules.yml`. A test checks that every family in it,
and in `examples/grafana.json`, exists in `tests/metrics.txt`. If `promtool`
is installed, the test also runs `promtool check rules`. The thresholds below
are starting points. Each alert's `annotations.check` says what to look at
first.

| Alert | Expression (sketch) | For | Check first |
|---|---|---|---|
| `NarrowsNotReady` | `narrows_ready == 0` | 2m | `/status` peers. Then `peer failed` lines. |
| `NarrowsRestart` | `resets(narrows_uptime_seconds[15m]) > 0` | 0m | the service manager's exit status. On the inner, the `worker state=lost code=…` line: a worker death restarts the whole inner. |
| `NarrowsLaneDown` | `narrows_lane_up == 0` | 2m | the other end's `peer down` cause. The WAN path. |
| `NarrowsPeerVersion` | `increase(narrows_peer_failures_total{step="version"}[5m]) > 0` | 0m | `narrows_build_info` on both ends |
| `NarrowsPeerFlapping` | `increase(narrows_peer_failures_total{step!="version"}[15m]) > 3` | 0m | the `step` label, the network |
| `NarrowsFull` | `sum by (instance, reason) (rate(narrows_relay_attempts_total{outcome="full"}[5m])) / ignoring(reason) group_left sum by (instance) (rate(narrows_relay_attempts_total[5m])) > 0.02` | 5m | the `reason` row in §1.2 |
| `NarrowsDisconnect` | same with `outcome="disconnect"`, > 0.01 | 5m | the `reason` row |
| `NarrowsError` | same with `outcome="error"`, > 0.005 | 10m | `/attempts` `detail`. `inner_upstream_*` means the upstream. |
| `NarrowsRefusedTarget` | `increase(narrows_relay_attempts_total{reason="inner_target"}[10m]) > 0` | 0m | inner `allowlist` against relay routes |
| `NarrowsVerify` | `increase(narrows_relay_attempts_total{reason="relay_verify"}[1h]) > 0` | 0m | `/attempts` `detail`, the inner `worker` and handover lines, peer versions |
| `NarrowsAddedLatency` | `histogram_quantile(0.99, sum by (le) (rate(narrows_relay_added_first_byte_seconds_bucket{class="small"}[10m]))) > 0.05` | 15m | `narrows_relay_stage_seconds` p99 by stage. The largest one names the hop. |
| `NarrowsQueueWait` | p99 of `narrows_outer_stage_seconds{stage="queue",class="small"}` > 0.1 | 10m | `pending_bytes`, `/status` top tenants, `wan_estimate` |
| `NarrowsStall` | `increase(narrows_stalls_total[5m]) > 0` | 5m | `wan_estimate` against `wan_limit`, lane health |
| `NarrowsBudget` | `narrows_budget_used_bytes{pool!="hints"} / narrows_budget_limit_bytes > 0.9` | 10m | the `pool` label. A matching `*_<pool>` full reason confirms it. The hint cache evicts at its limit by design, so it is excluded. |
| `NarrowsStoreErrors` | `increase(narrows_inner_store_errors_total{kind="io"}[10m]) > 0` | 0m | the `op` label, the `store` log, the disk |
| `NarrowsStoreFull` | `increase(narrows_inner_store_errors_total{op="publish",kind=~"limit\|disk_full"}[10m]) > 0` | 10m | `kind`. `disk_full` means the filesystem. `limit` means reclamation cannot keep up. Requests still succeed, but dedup stops, so `hits_total` falls next. Occupancy alone is not alerted on, because a reclaiming store runs near its limit. |
| `NarrowsHandoverStuck` | `narrows_inner_workers_draining > 0` | 15m | long responses in the old generation, the `worker` log |
| `NarrowsReloadFailed` | `increase(narrows_config_reloads_total{result="error"}[15m]) > 0` | 0m | `/status` `last_reload` |
| `NarrowsUnknownFrames` | `increase(narrows_unknown_frames_total[15m]) > 0` | 0m | version skew between peers |

Dashboard changes in `examples/grafana.json`:

- Replace "Relay outcomes" and "Outer refusals" with **Failures by reason**,
  stacked per outcome. Add one panel per role.
- Add **Where time goes**: relay stage p50 and p99 by stage, stacked. Add
  outer `queue` p99 by class and inner stage p99.
- Replace the per-role pool panels with one **Budget utilisation** panel:
  `used/limit by (instance, pool)`. Add the store separately.
- Replace "Ready" and "WAN lanes" with **Peers**: `narrows_ready`,
  `narrows_lane_up` and `narrows_peer_connections`.
- Keep the throughput panels with the renamed families.

## 7 · Naming

### 7.1 Rule

1. A family name is `narrows_` + (role, only when exactly one role emits the
   family) + subject + base unit (`seconds`, `bytes`, `bytes_per_second`), and
   `_total` for counters. When two or three roles emit the same meaning, the
   family has no role segment. The role comes from the scrape instance and
   `narrows_build_info{role}`.
2. Dimensions are labels, never name fragments. Pools, peers, stages and
   directions each have one label name, from the closed list in §4.
   `reason` is used only for the §1 registry. `stage` is used only for the §2
   timing stages. Other label names say what they partition: `step` for the
   steps of a peer connection, `cause` for standalone HTTP rejections, and
   `op` and `kind` for store failures.
3. A family emits its complete label set, zeros included, as it does today.
4. No `_max` gauges or any other value "since start" that cannot be
   differenced. Durations are histograms.
5. Terms come from [the glossary](../glossary.md): uplink and downlink for
   direction, lane, upload, attempt, LIT and base.

### 7.2 Rename list

All 110 current families are listed below (D-129: no aliases, no
compatibility period).

**Common families (no role segment)**

| New | Replaces |
|---|---|
| `narrows_build_info{role,version,wire}` = 1 | new |
| `narrows_ready` | `narrows_{relay,outer,inner}_ready` |
| `narrows_uptime_seconds` | `narrows_{relay,outer,inner}_uptime_seconds` |
| `narrows_config_reloads_total{result}` | `narrows_{relay,outer,inner}_config_reloads_total` |
| `narrows_unknown_frames_total` | `narrows_{relay,outer,inner}_unknown_frames_total` |
| `narrows_memory_limit_bytes` | `narrows_relay_memory_limit_bytes`. New on outer and inner. |
| `narrows_budget_used_bytes{pool}`, `narrows_budget_limit_bytes{pool}` | relay `bodies encoded h2_windows hints metadata responses work` and `links` (renamed pool `connections`). Outer `connections opens packed parsers relay_queue wan`. Inner `downlink_queue ipc lane_queues uploads`. New inner pools `rebuild`, `replies`. 36 old families. |
| `narrows_peer_connections{peer}` | relay `outer_connected` (peer=outer), outer `relays` (peer=relay). New on outer peer=inner and inner peer=outer. |
| `narrows_peer_failures_total{peer,step}` (`tcp tls version protocol lost`) | relay `connect_errors_total{reason}` + `disconnects_total` (lost), outer `relay_handshake_errors_total` (peer=relay) + `lane_disconnects_total` (peer=inner, lost), inner `lane_errors_total` (peer=outer, split by step) |
| `narrows_lane_up{lane}` | outer and inner `lane_online{lane}` |
| `narrows_streams` | outer and inner `streams` |
| `narrows_stalls_total` | relay and outer `stalls_total` |
| `narrows_wan_bytes_total{direction}` | outer `uplink_bytes_total` and `downlink_bytes_total`, inner `uplink_bytes_total` and `downlink_bytes_total`. Both ends now count h2 DATA payload bytes, so the two ends can be compared. |

**Relay**

| New | Replaces |
|---|---|
| `narrows_relay_attempts_total{outcome,reason}` | `attempts_total{outcome}`, `refusals_total` (= remote full reasons), `verification_errors_total` (= `relay_verify`) |
| `narrows_relay_attempts_in_flight` | `active_attempts` |
| `narrows_relay_replans_total{kind}` | `bases_total`, `misses_total` |
| `narrows_relay_stage_seconds{stage,class}` | new |
| `narrows_relay_failed_seconds{outcome}` | `refusal_max_seconds` |
| `narrows_relay_clamped_residuals_total` | new |
| `narrows_relay_full_uplink_bytes_total` | `before_full_bytes_total` |
| `narrows_relay_hint_snapshot_errors_total` | `snapshot_errors_total` |
| `narrows_relay_http_rejections_total{cause}` (standalone: `body_budget`, `body_idle`) | `body_refusals_total`, `body_idle_timeouts_total` |
| unchanged names (with a new `class` label on the four time histograms): `added_end_seconds`, `added_first_byte_seconds` (meaning per D9), `attempt_uplink_bytes`, `downlink_frame_bytes_total{kind}`, `end_seconds`, `first_byte_seconds`, `hint_evictions_total`, `hints`, `hits_total`, `raw_lit_bytes_total`, `request_bytes_total`, `resend_bytes_total`, `uplink_bytes_total`, `uplink_frame_bytes_total{kind}` | |

**Outer**

| New | Replaces |
|---|---|
| `narrows_outer_uploads_total{outcome,reason}` | `refusals_total{reason}` |
| `narrows_outer_stage_seconds{stage,class}` | new. Also replaces `small_upload_max_seconds`, and `small_uploads_total` (= `_count{stage="queue",class="small"}`). |
| `narrows_outer_wan_paced_bytes_per_second` | `paced_bytes_per_second` |
| `narrows_outer_wan_estimate_bytes_per_second` | `rate_estimate_bytes_per_second` |
| `narrows_outer_wan_limit_bytes_per_second` | `rate_limit_bytes_per_second` |
| unchanged: `pending_bytes{class}` | |

**Inner**

| New | Replaces |
|---|---|
| `narrows_inner_uploads_total{outcome,reason}` | `worker_replies_total{outcome}` (complete, full, failed) |
| `narrows_inner_replans_total{kind}` | `worker_replies_total{outcome="base"\|"miss"}` |
| `narrows_inner_stage_seconds{stage}` | new |
| `narrows_inner_workers_draining` | `draining_workers` |
| `narrows_inner_readers_limit` | new (32) |
| `narrows_inner_store_errors_total{op,kind}` (`kind` = `limit`, `disk_full`, `io`) | `store_errors_total{reason}`. The label is renamed per rule 2, and `kind` is new, so a full filesystem can be told apart from a store at its configured limit. |
| `narrows_inner_store_publications_total` | `stored_total` |
| unchanged: `readers`, `store_entries`, `store_limit_bytes`, `store_segments`, `store_used_bytes`, `worker_generation`, `worker_ready`, `worker_streams` | |

That accounts for all 110: 50 relay, 31 outer and 29 inner families. Each
old family is either listed as replaced or kept unchanged.

## 8 · What the embedded relay gives its host

- **D15. One typed snapshot.** `Relay::snapshot() -> relay::Snapshot` is a
  plain `Clone + Serialize` struct of integers. It holds the following:
  - peer state: connected, forwarding, connections, failures by step
  - attempts: in flight, and counts by `(outcome, reason)` as a fixed array
    indexed by `Reason`
  - traffic: the existing `Traffic`
  - budgets: used and limit per pool
  - hints: entries and evictions
  - stalls
  - histograms: `{bounds_us, counts, sum_us}` per family and stage

  `Report` (Prometheus text) and `/status` JSON are both rendered from the
  snapshot, so a value cannot appear in one and be missing from the other. A
  test walks every snapshot field and checks it appears in the text. The
  outer and inner build their `Report` from an internal snapshot the same
  way. That snapshot stays crate-private because no embedder needs it yet.
  The public `Stats` atomics (`hits`, `outer_stalls`, …) become private.
- **D16. Per-attempt values come back on the attempt.**
  - `Error` changes from an enum to `struct Error { attempt: AttemptId,
    reason: Reason }` with `outcome()`.
  - A successful `http::Response` carries `AttemptId` in its extensions.
  - Body errors carry `Reason` (D6).
  - The full `Record` (§3.2) is available from the per-attempt counter the
    embedder already holds for settlement. `UplinkCounter` is renamed
    `AttemptMeter`, with `bytes()`, `stop()` and `record() ->
    Option<Record>`, set once the attempt reaches its caller-visible end.
  - The standalone `OnFinish` receives `Record`, which includes the
    `Traffic`, instead of the bare `Traffic`.
  - There is one record type and no callback registry.
- **How badjack uses it.** This is badjack's slice, listed so that the
  interface fits:
  1. The gateway heartbeat writes `snapshot()` for each egress into
     `counters.origin_link[name]`, replacing the current hand-picked fields.
     It includes the cumulative histogram counts, so Admin can difference two
     heartbeats into per-interval stage quantiles.
  2. `failed_attempts` records the narrows `reason` and the attempt id, so
     an operator can go from a badjack request to the outer and inner
     `/attempts?id=`.
  3. Retry policy keys on `Error::outcome()`: retry `full` and `disconnect`
     on another egress, never retry `refused`.
  4. Badjack alerts can mirror `NarrowsFull`, `NarrowsDisconnect` and
     `NarrowsNotReady` from heartbeat deltas.

  Points 2 and 4 touch badjack contracts and are for its coordinator.

## 9 · Fault drill

The implementer runs this after S1–S6 on private ports, with synthetic
traffic from `narrows check` or `bench`, under the load lock. Each case
records what an operator sees using only the designed signals. A case passes
when every listed signal appears and the operator conclusion follows from
those signals alone. The script lives in `bench/drill.py`. Results are
recorded in `bench/results/drill-<rev>.md`.

The drill injects faults without root:

- **WAN delay or loss:** `unshare -rn` with `tc qdisc … netem` on loopback,
  filtered to the WAN port. A userspace delay proxy is the fallback.
- **Store full:** a small tmpfs mounted inside `unshare -rm`. This fills the
  filesystem (`kind="disk_full"`). Reaching the configured capacity
  (`kind="limit"`) is covered by a store unit test instead.
- **Version mismatch:** a test build with `VERSION` changed.

| Case | Inject | Expected signals | Operator conclusion |
|---|---|---|---|
| Stop outer | SIGTERM the outer PID | relay: `narrows_ready` 0, `peer_connections{peer="outer"}` 0, `peer_failures_total{step="lost"}` +1 then `{step="tcp"}` rising. In-flight attempts end `disconnect/relay_link_lost` and new ones `disconnect/relay_no_outer`. `peer down peer=outer cause=closed` line. `NarrowsNotReady` fires. inner: `lane_up` 0 for both lanes. | The outer process is down. It is not a capacity problem. |
| WAN delay +100 ms RTT | netem delay | no failures. Relay `stage_seconds{stage="wan"}` and outer `{stage="wan"}` p50 +~100 ms. `outer_drain`, `inner_*` and `relay_hop` unchanged. `added_first_byte` up by the same amount. | The WAN added the time. Narrows processing did not. |
| WAN loss 3% | netem loss | `wan` p99 rises much more than p50. `narrows_stalls_total` increases. `wan_estimate_bytes_per_second` falls. `full/outer_small_backlog` appears as queues grow. Under severe loss, `peer_failures_total{step="lost"}` and `disconnect/outer_lane_lost`. | The WAN is lossy. The refusals are a result of the shrinking rate, not their cause. |
| Inner store full | small tmpfs store | attempts still `complete`. `store_errors_total{op="publish",kind="disk_full"}` and the `store op=publish result=error kind=disk_full` line. `store_publications_total` flat while `store_used/limit` stays below 1, because the filesystem filled first. Relay `hits_total` rate falls and `attempt_uplink_bytes` p50 rises. `NarrowsStoreFull` fires. | The filesystem is full, not the configured store. Requests still succeed, but dedup has stopped. |
| Worker kill | SIGKILL the worker PID (recorded at start). The drill's supervisor restarts the inner, as systemd would. | inner: a `worker state=lost generation=N code=signal` line, then the parent exits. Outer: `peer down peer=inner cause=closed` for both lanes and `lane_up` 0. In-flight attempts end `disconnect/outer_lane_lost` in the relay and outer rings, under the same ids. New attempts end `disconnect/outer_no_lane` or `disconnect/relay_unbound` until the inner is back. Then `NarrowsRestart` fires and inner `narrows_uptime_seconds` resets. The inner ring is lost with the process, and this is expected. | The worker crashed and took the inner down. The service manager restarted it. The number of `outer_lane_lost` attempts is the number in flight. |
| Budget exhaustion, relay | Embedded relay fixture (no HTTP inbound pool) with `Budget::for_node(256 MiB)`, so the encoded pool is 26 MiB. Send 16 concurrent 4 MiB literal bodies, then one 32 MiB literal body. | The concurrent burst: `full/relay_encoded`, while `budget_used/limit{pool="encoded"}` stays high (> 0.75) during the burst. The single body: `refused/relay_oversize` with `detail="encoded"`, which no amount of waiting fixes. Standalone variant, 64 MiB with 16 × 8 MiB bodies: most requests get HTTP 503 and count in `http_rejections_total{cause="body_budget"}`, not in `attempts_total`. | The burst exceeds the budget's concurrency. The single body is larger than the node budget allows at all. |
| Budget exhaustion, outer | low `rate_bytes_per_second` and `max_wait_ms` = 10 | `full/outer_small_backlog`. Outer `stage{queue,small}` p99 at the bound. A `refusals` line with the same token. | The WAN cap is the limit, and the scheduler is shedding as designed. |
| Budget exhaustion, inner | (a) `memory_bytes` = 64 MiB with 40 concurrent large cold uploads. (b) Default memory with more than 32 concurrent large cold uploads. | (a) `full/inner_rebuild_memory` with pool `rebuild` high. (b) `full/inner_readers` with `readers` at `readers_limit`, then `full/outer_inner_load` once LOAD reports 32 readers. At minimum memory the LOAD threshold of 192 MiB or 32 readers cannot be reached, so (a) shows no `outer_inner_load`. | The inner is saturated, and the exact resource is named. |
| Peer version mismatch | inner built with wire version 2 | both ends: `peer_failures_total{step="version"}`, `peer failed … step=version local=1 remote=2`, `ready` 0. No attempt reaches the inner, and the relay shows `disconnect/relay_unbound`. | A deployment mistake. Align the binaries. |
| Upstream slow (extra) | test upstream sleeps 500 ms before headers | no failures. `inner stage{upstream}` and relay `{upstream}` +500 ms. `added_first_byte` unchanged. | The upstream is slow. Narrows is not. |
| Caller cancels mid-stream (extra) | drop the response after the first EVENT | `cancelled/none` at the relay, and the record still has its full first-byte breakdown from `TIMINGS`. An attempt that lasted ≥ 1 s is in the `failed` ring with `last_stage`. | Timing data survives cancellation. |
| Target not allowed (extra) | relay route to a target outside the allowlist | `refused/inner_target` at all three hops, with the same id | Configuration mismatch. |

Retrospective check against T-391: the 397 FULLs at 2,970 RPM would have
appeared as `outer_small_backlog`, `outer_large_backlog` and the individual
`inner_*` reasons, not as "uplink" and "inner". The 344 503s that had no
origin bytes would have left `narrows_relay_attempts_total` unchanged, which
places them in the gateway (body budget wait), outside narrows.

## 10 · Not doing, and open work

- Open work after 0.1.0 (coordinator ruling on B1): the inner parent survives
  a worker death and respawns it (generation +1, in-flight streams closed
  with an `inner_worker_lost` reason). It is not a slice of this design.

- No tracing or OpenTelemetry dependency. It needs cross-host clocks or
  propagation headers, and spans tend to collect attributes that leak
  content. `Record` plus the attempt id is enough for an embedder to emit
  spans itself.
- No per-tenant metrics, exemplars or log sink API for embedders.
- No timestamps in log lines. journald and container runtimes add them.
- No new tuning knob: the ring sizes, the slow ranking and the limiter
  windows are fixed.

## 11 · Slices

Each slice is half a day to a day and passes `just check`. They are listed in
order. S1 comes first so that later slices add families with their final
names.

| Slice | Scope | Tests that fail when it is wrong |
|---|---|---|
| **S1 · Names and snapshot** (1 d) | §7 rename. `Snapshot` for relay, outer and inner, with `Report` and `/status` rendered from it. `build_info`, common families, the inner `rebuild` and `replies` pools. New bucket set (D10). Regenerate metrics.md, `tests/metrics.txt`, grafana. Remove the public `Stats` atomics. | The golden list matches the doc and the dashboard (existing). A new structural test: every snapshot leaf appears in the text and `/status` exactly once. Bucket bounds are pinned. |
| **S2 · Reason registry, relay side** (1 d) | `reason.rs`. `Full { pool, oversize }` (D3). An explicit reason before every route removal in `Connection::receive` (`relay_responses`, `relay_responses_late`). New `Error` and `AttemptId` (D16, id generation D11). Body errors carry `Reason` (D6). `relay_attempts_total{outcome,reason}`, `relay_failed_seconds`. Remove `From<io::Error>`. `detail` typed `&'static str` (D5). | Table-driven: for each relay-local reason, a fixture that triggers that site and only that site (pool sized one byte short, a charge one byte over a pool's limit, slots exhausted, no outer, zero volume, CONNECT, oversized body, corrupt frame, responses credit exhausted before and after READY). The test asserts `Error.reason`, that exactly that series rose by 1, and that no other series moved. `cargo mutants --in-diff` on the reason sites: swapping a reason must fail a test. |
| **S3 · Reasons across hops** (1 d) | REFUSED `[reason]`, WAN CLOSE `[reason, …]` (D4). Split the outer `Refusal` and the inner close codes into §1.2. `outer_uploads_total`, `inner_uploads_total`, replans. Relay accepts a failure CLOSE before HEADERS. Store failures split by `kind`. Golden vectors. | A `tests/link.rs` case per outer and inner reason with tuned limits. Each asserts the relay `Error.reason` equals the site's reason and that both hops' counters agree. Vectors cover each frame form. A test rejects an unknown or out-of-range reason code. |
| **S4 · Attempt id, log events, keyed tenant** (1 d) | OPEN/RESERVE id (D12). Log event schema (§3.3) for attempt, refusals, stall, peer, reload, worker and store lines. The inner parent keeps the worker `Child` and logs its exit status before exiting. `[log] access` on all roles. Per-reason limiter. Standalone relay `tenant_key`: keyed BLAKE3, required file, refusal to start without it, operations.md command (§5). Privacy canary test (§5). | A CLI test: one forced failure, then the same `attempt=<hex>` and `reason=` appear in relay, outer and inner stderr. A limiter test under virtual time: 1,000 failures of one reason produce one line with `suppressed=999` in the next window. A test that the relay refuses to start with a missing or unreadable key file, and that the same key gives the same tenant across restarts. A SIGKILLed worker produces `worker state=lost code=signal`. The canary test, including the unkeyed credential hash. |
| **S5 · Stages and in-band timings** (1 d) | §2 stages, the `TIMINGS` frame and CLOSE `upstream_end` (§2.3), the three stage histograms with `class`, `added_*` per D9, `clamped_residuals_total`, `Record` with `last_stage`. Overhead measurement (§4). | Virtual time with injected delays at each hop: the upstream sleeps, the outer pacing is held, and the inner IPC is delayed. Each stage gets its injected delay ±1 timer tick, and the stage sum equals `first_byte` exactly. Removing the outer's subtraction of the inner residence makes `wan` absorb the upstream delay, and the test fails. A stream cancelled after its first EVENT still records the first-byte stages. Absent stages are not observed. Bench before and after under the load lock is recorded in the commit. |
| **S6 · Rings, CLI, rules** (0.5 d) | `/attempts` with `failed` (per reason) and `slow` rings, `?id=` filter, `narrows attempts`. `/status` `queue.top_tenants`. `examples/prometheus-rules.yml`. Dashboard panels (§6). operations.md and metrics.md text. | Ring bound and eviction order, and that a flood of one reason keeps the last records of another. Slow ranking with a minute rollover under virtual time. `?id=` returns all uploads of a replanned attempt. Every family in the rules and the dashboard exists in the golden list. `promtool check rules` when available. |
| **S7 · Drill** (1 d) | §9 script and recorded results. | Each case asserts its expected signals from `/metrics`, `/attempts` and stderr only, not internal state. A case whose signal is missing fails, and the gap goes back as a fix to the owning slice. |
