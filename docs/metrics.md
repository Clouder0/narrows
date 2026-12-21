[中文](zh-CN/metrics.md)

# Metrics reference

Each process exposes its own role on the optional admin listener. See [operations](operations.md).
Counters live for the process lifetime. The inner parent sums per-worker deltas across
generations and takes gauges only from the current worker. Worker samples arrive at
activation, roughly once a second and at store release. Abrupt worker loss can lose
the unsampled tail. Scrapes read independent counters without stopping forwarding.

A *credit ceiling* is a pool's limit and a *current charge* its use, in
the pools of [Memory budgets](configuration.md#memory-budgets); neither is
measured RSS. Protocol terms are in the [glossary](glossary.md).

## Relay

| Family | Type | Labels | Meaning |
| --- | --- | --- | --- |
| `narrows_relay_active_attempts` | gauge | — | Occupied attempt slots, including producers still running after caller cancellation. |
| `narrows_relay_added_end_seconds` | histogram | le on buckets | Estimated transport contribution to completion, defined below. |
| `narrows_relay_added_first_byte_seconds` | histogram | le on buckets | Estimated transport contribution to first byte, defined below. |
| `narrows_relay_attempt_uplink_bytes` | histogram | le on buckets | Total frame bytes per relay attempt, including replanning and resends. |
| `narrows_relay_attempts_total` | counter | outcome, reason = every valid pair of [the registry](design/observability.md#11-registry), plus complete and cancelled with reason none | Terminal caller outcomes by the deciding site's reason, zeros included. Complete means HTTP body consumption reached a valid CLOSE or the caller stopped at the declared HTTP length, independent of status. |
| `narrows_relay_bases_total` | counter | — | BASE replies causing replanning, including empty suggestions. |
| `narrows_relay_before_full_bytes_total` | counter | — | Uplink bytes yielded before a local or remote capacity failure. |
| `narrows_relay_bodies_limit_bytes` | gauge | — | Credit ceiling for incoming HTTP bodies. |
| `narrows_relay_bodies_used_bytes` | gauge | — | Current charge for incoming HTTP bodies. |
| `narrows_relay_body_idle_timeouts_total` | counter | — | Inbound body reads rejected with HTTP 408. |
| `narrows_relay_body_refusals_total` | counter | — | Inbound body reads refused for lack of credit. |
| `narrows_relay_config_reloads_total` | counter | result = success, error | File reloads by result. A failed reload leaves the active digest unchanged. |
| `narrows_relay_connect_errors_total` | counter | step = tcp, tls, version, protocol | Failed outer connection attempts, by the handshake step reached. `version` is a peer of another wire format. |
| `narrows_relay_disconnects_total` | counter | — | Losses of an established outer connection. |
| `narrows_relay_downlink_frame_bytes_total` | counter | kind = base, response, control | Relay frames attributed to attempts before shared zstd, including framing. |
| `narrows_relay_encoded_limit_bytes` | gauge | — | Credit ceiling for encoded uploads. |
| `narrows_relay_encoded_used_bytes` | gauge | — | Current charge for encoded uploads. |
| `narrows_relay_end_seconds` | histogram | le on buckets | Attempt start to successful HTTP body completion. |
| `narrows_relay_first_byte_seconds` | histogram | le on buckets | Attempt start to first decoded response data, excluding empty bodies. |
| `narrows_relay_h2_windows_limit_bytes` | gauge | — | Credit ceiling for sockets including h2c receive windows on accepted sockets. |
| `narrows_relay_h2_windows_used_bytes` | gauge | — | Current charge for sockets including h2c receive windows on accepted sockets. |
| `narrows_relay_hint_evictions_total` | counter | — | Active hints displaced by STORED due to capacity. |
| `narrows_relay_hints` | gauge | — | Live entries in the hint cache. |
| `narrows_relay_hints_limit_bytes` | gauge | — | Credit ceiling for hint cache. |
| `narrows_relay_hints_used_bytes` | gauge | — | Current charge for hint cache. |
| `narrows_relay_hits_total` | counter | — | Named bases acknowledged by READY, once per upload. The response may still fail. |
| `narrows_relay_links_limit_bytes` | gauge | — | Credit ceiling for connections to the outer (their decoders). |
| `narrows_relay_links_used_bytes` | gauge | — | Current charge for connections to the outer (their decoders). |
| `narrows_relay_memory_limit_bytes` | gauge | — | Configured memory budget of this role (`memory_bytes`). This is a credit budget, not an RSS measurement. |
| `narrows_relay_metadata_limit_bytes` | gauge | — | Credit ceiling for upload metadata. |
| `narrows_relay_metadata_used_bytes` | gauge | — | Current charge for upload metadata. |
| `narrows_relay_misses_total` | counter | — | MISS replies, including verification failure on a resend. |
| `narrows_relay_outer_connected` | gauge | — | 1 while the relay has a live h2 control stream to the outer. |
| `narrows_relay_raw_lit_bytes_total` | counter | — | Uncompressed body bytes represented by LIT, including resends. |
| `narrows_relay_stage_seconds` | histogram | stage | Local durations for prepare, admit, remote. See below. |
| `narrows_relay_ready` | gauge | — | 1 when the local forwarding path is ready. See [operations](operations.md#admin-endpoints) for each role. |
| `narrows_relay_request_bytes_total` | counter | — | Original uncompressed bodies supplied to relay attempts. |
| `narrows_relay_resend_bytes_total` | counter | — | Uplink bytes in whole-body resends after MISS. |
| `narrows_relay_responses_limit_bytes` | gauge | — | Credit ceiling for relay downlink frames. |
| `narrows_relay_responses_used_bytes` | gauge | — | Current charge for relay downlink frames. |
| `narrows_relay_snapshot_errors_total` | counter | — | Failed saves of the hint snapshot. |
| `narrows_relay_stalls_total` | counter | — | WAN upload stalls observed here. |
| `narrows_relay_unknown_frames_total` | counter | — | Complete unknown frames skipped by this instance on its network inputs. |
| `narrows_relay_uplink_bytes_total` | counter | — | Frame bytes yielded to h2 on the relay hop. |
| `narrows_relay_uplink_frame_bytes_total` | counter | kind = lit, copy, ask, control | Relay uplink frame bytes by category, including framing. |
| `narrows_relay_uptime_seconds` | gauge | — | Elapsed monotonic time since service startup. |
| `narrows_relay_work_limit_bytes` | gauge | — | Credit ceiling for scan, diff, compression and response decoding. |
| `narrows_relay_work_used_bytes` | gauge | — | Current charge for scan, diff, compression and response decoding. |

## Outer

| Family | Type | Labels | Meaning |
| --- | --- | --- | --- |
| `narrows_outer_config_reloads_total` | counter | result = success, error | File reloads by result. A failed reload leaves the active digest unchanged. |
| `narrows_outer_connections_limit_bytes` | gauge | — | Credit ceiling for relay sockets and compression histories. |
| `narrows_outer_connections_used_bytes` | gauge | — | Current charge for relay sockets and compression histories. |
| `narrows_outer_downlink_bytes_total` | counter | — | Compressed body bytes received from WAN lanes. |
| `narrows_outer_failures_total` | counter | outcome, reason = every outer and inner reason of [the registry](design/observability.md#11-registry) | Uploads this outer ended without success, by the deciding site: its own reasons and the inner's, forwarded unchanged. Each upload of an attempt counts. |
| `narrows_outer_handshakes` | gauge | — | Unauthenticated connections in the handshake pool: relay before TLS completes, WAN before HELLO. |
| `narrows_outer_handshakes_evicted_total` | counter | — | Pending handshakes evicted by newer connections because the pool was full. Rising means a connection flood; see [operations](operations.md#network). |
| `narrows_outer_handshakes_limit` | gauge | — | Places in the handshake pool, fixed at start from the open file limit and `memory_bytes`, at most 4096 ([operations](operations.md#network)). |
| `narrows_outer_lane_disconnects_total` | counter | — | Detached lanes, including replacement by a new connection. |
| `narrows_outer_lane_online` | gauge | lane = 0, 1 | 1 for each WAN lane with an established peer. |
| `narrows_outer_opens_limit_bytes` | gauge | — | Credit ceiling for pending OPEN and RESERVE frames. |
| `narrows_outer_opens_used_bytes` | gauge | — | Current charge for pending OPEN and RESERVE frames. |
| `narrows_outer_paced_bytes_per_second` | gauge | — | Current aggregate scheduler pacing rate. |
| `narrows_outer_packed_limit_bytes` | gauge | — | Credit ceiling for packed replies through the final h2 slice. |
| `narrows_outer_packed_used_bytes` | gauge | — | Current charge for packed replies through the final h2 slice. |
| `narrows_outer_parsers_limit_bytes` | gauge | — | Credit ceiling for upload parsers. |
| `narrows_outer_parsers_used_bytes` | gauge | — | Current charge for upload parsers. |
| `narrows_outer_pending_bytes` | gauge | class = small, large | Unsent bytes per upload class, including outstanding reservations. |
| `narrows_outer_rate_estimate_bytes_per_second` | gauge | — | Estimated aggregate WAN capacity, bounded by the cap. |
| `narrows_outer_rate_limit_bytes_per_second` | gauge | — | Configured aggregate WAN cap. |
| `narrows_outer_stage_seconds` | histogram | stage, class | Local durations for queue, drain, hold for small and large uploads. See below. |
| `narrows_outer_ready` | gauge | — | 1 when the local forwarding path is ready. See [operations](operations.md#admin-endpoints) for each role. |
| `narrows_outer_relay_handshake_errors_total` | counter | — | Failed or timed out inbound relay TLS handshakes. |
| `narrows_outer_relay_queue_limit_bytes` | gauge | — | Credit ceiling for queued relay replies. |
| `narrows_outer_relay_queue_used_bytes` | gauge | — | Current charge for queued relay replies. |
| `narrows_outer_relays` | gauge | — | Registered relay control streams. |
| `narrows_outer_stalls_total` | counter | — | WAN upload stalls observed here. |
| `narrows_outer_streams` | gauge | — | Mapped streams, including those with responses in progress. |
| `narrows_outer_unknown_frames_total` | counter | — | Complete unknown frames skipped by this instance on its network inputs. |
| `narrows_outer_uplink_bytes_total` | counter | — | Frame bytes scheduled onto WAN lanes, before h2 and TLS. |
| `narrows_outer_uptime_seconds` | gauge | — | Elapsed monotonic time since service startup. |
| `narrows_outer_wan_limit_bytes` | gauge | — | Credit ceiling for WAN connections (their decoders). |
| `narrows_outer_wan_used_bytes` | gauge | — | Current charge for WAN connections (their decoders). |

## Inner

| Family | Type | Labels | Meaning |
| --- | --- | --- | --- |
| `narrows_inner_config_reloads_total` | counter | result = success, error | File reloads by result. A failed reload leaves the active digest unchanged. |
| `narrows_inner_disconnects_total` | counter | — | Established WAN lanes that went offline. |
| `narrows_inner_downlink_bytes_total` | counter | — | Compressed h2 body bytes sent on WAN lanes. |
| `narrows_inner_downlink_queue_limit_bytes` | gauge | — | Credit ceiling for worker downlink frames. |
| `narrows_inner_downlink_queue_used_bytes` | gauge | — | Current charge for worker downlink frames. |
| `narrows_inner_connect_errors_total` | counter | step = tcp, tls, version, protocol | Failed WAN lane dials, by the handshake step reached. |
| `narrows_inner_draining_workers` | gauge | — | Number of previous workers waiting to finish. |
| `narrows_inner_failures_total` | counter | outcome, reason = every inner reason of [the registry](design/observability.md#11-registry) | Uploads the inner ended without success, decided by the bridge or the worker. |
| `narrows_inner_ipc_limit_bytes` | gauge | — | Credit ceiling for parent-to-worker frames. |
| `narrows_inner_ipc_used_bytes` | gauge | — | Current charge for parent-to-worker frames. |
| `narrows_inner_lane_online` | gauge | lane = 0, 1 | 1 for each WAN lane with an established peer. |
| `narrows_inner_lane_queues_limit_bytes` | gauge | — | Credit ceiling for online lane downlink queues. |
| `narrows_inner_lane_queues_used_bytes` | gauge | — | Current charge for online lane downlink queues. |
| `narrows_inner_readers` | gauge | — | Reconstruction readers in use in the current worker. |
| `narrows_inner_stage_seconds` | histogram | stage | Local durations for rebuild, connect, upstream, hold. See below. |
| `narrows_inner_ready` | gauge | — | 1 when the local forwarding path is ready. See [operations](operations.md#admin-endpoints) for each role. |
| `narrows_inner_rebuild_limit_bytes` | gauge | — | Credit ceiling for rebuild scratch, batches and response buffers. |
| `narrows_inner_rebuild_used_bytes` | gauge | — | Current charge for rebuild scratch, batches and response buffers. |
| `narrows_inner_replies_limit_bytes` | gauge | — | Credit ceiling for BASE replies. |
| `narrows_inner_replies_used_bytes` | gauge | — | Current charge for BASE replies. |
| `narrows_inner_store_entries` | gauge | — | Indexed versions on the active store. |
| `narrows_inner_store_errors_total` | counter | op = publish, read, checkpoint; kind = limit, disk_full, io | Failed publications, reads or checkpoints across generations. `limit` is the store at the cap derived from its filesystem's size ([Disk](configuration.md#disk)) and `disk_full` a full filesystem: dedup stops while requests still succeed. |
| `narrows_inner_store_limit_bytes` | gauge | — | Credit ceiling for preallocated journal segments. |
| `narrows_inner_store_segments` | gauge | — | Store segment files on the active volume. |
| `narrows_inner_store_used_bytes` | gauge | — | Current charge for preallocated journal segments. |
| `narrows_inner_stored_total` | counter | — | Successful journal publications across generations. |
| `narrows_inner_streams` | gauge | — | Mapped streams, including those with responses in progress. |
| `narrows_inner_unknown_frames_total` | counter | — | Complete unknown frames skipped by this instance on its network inputs. |
| `narrows_inner_uplink_bytes_total` | counter | — | WAN h2 body bytes received, including HELLO. |
| `narrows_inner_uploads_limit_bytes` | gauge | — | Credit ceiling for worker upload queues. |
| `narrows_inner_uploads_used_bytes` | gauge | — | Current charge for worker upload queues. |
| `narrows_inner_uptime_seconds` | gauge | — | Elapsed monotonic time since service startup. |
| `narrows_inner_worker_generation` | gauge | — | Sequence number of the last activated worker since parent start. |
| `narrows_inner_worker_ready` | gauge | — | 1 when a recovered worker is accepting OPEN. |
| `narrows_inner_worker_replies_total` | counter | outcome = base, miss, complete | Successful terminal worker frames, including queries and replanning. Failures are in `failures_total`. |
| `narrows_inner_worker_streams` | gauge | — | Occupied stream slots in the current worker. |

## Histogram interpretation

Each family has cumulative `_bucket{le="…"}`, `_count` and `_sum` samples.
Latency bounds in seconds are 0.0001, 0.0005, 0.001, 0.0025, 0.005, 0.01, 0.025,
0.05, 0.1, 0.25, 1 and 10. Byte bounds are 128, 512, 1024, 4096, 16384, 65536,
262144, 1048576, 4194304, 16777216, 67108864 and 268435456. Both include +Inf.

The relay starts its clock after collecting the inbound body. The two added-time estimates subtract an interval from the relay's own
measurement. Both intervals start at receipt of READY (or HEADERS if
earlier); for `narrows_relay_added_first_byte_seconds` it ends at receipt
of the first data-bearing EVENT, for `narrows_relay_added_end_seconds` at
receipt of the terminal CLOSE. This approximates
upstream service time without copying customer requests. It can also subtract WAN
queuing or include early upstream work. For measured added latency use the benchmark, which replays each request
directly to the upstream and compares the pairs ([bench/README.md](../bench/README.md)). A cancelled body has no completion sample. After a cancellation the producer can still send a bounded tail, so the
process totals and the access log line become final only when it finishes.
## Stage latency

Compare p99 over the same time window. For example, query the outer with
`histogram_quantile(0.99, sum by (instance, stage, class, le) (rate(narrows_outer_stage_seconds_bucket[5m])))`.
The outer class follows the admitted upload's WAN size or reservation bound
(small through 64 KiB, large above), even when the upload takes the other
lane because its own is down.

| Role | Stage | Interval |
| --- | --- | --- |
| Relay | `prepare` | Attempt start to first upload yield to h2, once even when the relay replans. |
| Relay | `admit` | Each RESERVE yield to ADMIT arrival. Uploads of at most 64 KiB and BASE queries are sent without RESERVE and skip this. |
| Relay | `remote` | Final END yield to first EVENT arrival, including both links. |
| Outer | `queue` | Admission to the first successful WAN h2 write of OPEN, including time waiting for a reserved upload. |
| Outer | `drain` | First successful WAN h2 write of OPEN to the write of END for that upload. Includes pacing, back-pressure, transfer time and waits for GRANT. Zero when both share a batch. BASE queries have no END. |
| Outer | `hold` | First EVENT arriving from the lane to yielding its compressed batch to relay h2. |
| Inner | `rebuild` | END at the bridge to release of the verified last byte to the upstream writer, or dispatch of a verified empty request. |
| Inner | `connect` | Successful DNS, TCP and optional TLS setup. |
| Inner | `upstream` | Release to first upstream response body byte. |
| Inner | `hold` | First upstream body byte to handing the compressed first EVENT batch to WAN h2, including IR encoding and local IPC. |

A stage needs both endpoints in order. Empty responses have no first body byte.
An early response before release has no `upstream` sample. The inner worker reports `connect` with its periodic sample of pool and
store usage, about once per second.
Intervals use local monotonic clocks and can overlap, so do not add them.
If only relay `remote` rises, check both networks. A rise in inner `upstream`
points to the upstream. For a rise in outer `queue`, compare small and large
traffic with the paced WAN rate.

## Metering an embedded relay

This section is for programs that embed the relay as a library and bill by
uplink bytes. For settlement, use a fresh `Uplink::new(owner)` per attempt. Keep the counter in
the owner and pass the single-use producer to `send_until`. The counter records
every h2 yield, including control frames, without waiting for the producer to
drop. On forced shutdown `counter.stop()` returns the frozen byte count and
prevents later yields, including queued CANCEL. A normal caller cancellation
still allows a bounded tail. Round any packet overhead once per attempt.
