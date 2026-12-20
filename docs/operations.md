# Operations reference

Use one TOML file per role. See [relay](../examples/relay.toml),
[outer](../examples/outer.toml) and [inner](../examples/inner.toml).

```toml
[admin]
listen = "127.0.0.1:9801"

[log]
level = "info"
access = false
```

Omit `[admin]` to disable HTTP. Use a different port per process. Bind to
loopback or a protected management network. There is no authentication or
write API. Use `narrows status 127.0.0.1:9801` for formatted JSON.

| GET | Result |
| --- | --- |
| `/healthz` | 200 while the process can answer. |
| `/readyz` | 200 when ready, otherwise 503. |
| `/status` | Version, role, uptime, BLAKE3 of the active TOML bytes, last reload, readiness, credits and role-specific peer, lane and generation state. |
| `/metrics` | [Prometheus text](metrics.md). Import [the dashboard](../examples/grafana.json) and choose a Prometheus source. |

The inner needs a recovered writer accepting OPEN and at least one live WAN lane.
The outer needs a lane reporting worker LOAD. The relay needs a live outer
connection advertising a usable volume. LOAD runs even on idle links. Three
seconds without worker reports withdraws readiness. Recovery withdraws LOAD
with a reserved reader count (all ones). The outer sends a zero-volume HELLO
to withdraw its route. Readiness does not probe upstream targets or guarantee
capacity for an individual request.

## Reload

Replace the TOML atomically and send SIGHUP to the role PID (the inner parent).
A failed validation keeps the old configuration. Check `last_reload` for the
result and safe diagnostic. The relay takes one snapshot per HTTP request,
including on existing keep-alive connections. Body, metadata, encoded and
response credit already in use still counts against a smaller budget.
`body_idle_timeout_seconds` defaults to 30. Each nonempty chunk resets it.
Expiry returns 408. A quarter of `memory_bytes` covers incoming bodies and
another quarter reserves 256 KiB per accepted socket including its 128 KiB
receive window. Upload metadata, encoded blocks, deliveries and hints share
another eighth. Up to one eighth (capped at 128 MiB) funds scans, diffs,
encoding scratch, hint snapshots and response restoration. A snapshot
that cannot reserve space is skipped. The last quarter allows 16 MiB
per relay hop for h2 and the decoder, including fragmented BASE input.
The relay needs at least 64 MiB per configured outer. Embedded callers
handle a budget error from `Budget::for_node` or `Relay::reconfigure`.

The outer sets one transfer budget with `limits.memory_bytes`. It defaults
to 768 MiB and requires at least 256 MiB. Restart to resize it. The
following amounts scale in proportion to the budget, except that the WAN
pool always holds two to four 16 MiB decoder slots. At the default the
outer reserves up to 448 MiB for relay connections. Default compression
reserves 7 MiB per socket, including a 1 MiB h2 receive window. Larger
compression windows reduce the number of connections that fit. Four WAN
decoder slots including replacements reserve up to 64 MiB. Upload parsers
share 64 MiB and wait for space before reading. OPEN and RESERVE share
32 MiB and return FULL on exhaustion. Replies share 64 MiB including
4 MiB reserved for controls. Packing and compressed output through the
last h2 slice share another 64 MiB. These are allocation reservations.
RSS also includes allocator retention, task stacks and other process state.

The inner sets one budget with `worker.memory_bytes` (532 MiB by default,
minimum 37 MiB). Restart to resize it. A fixed 4 MiB is reserved for store
maintenance. The rest scales proportionally. At the default, the worker
reserves 320 MiB for reconstruction, response scratch and retained windows,
16 MiB for BASE replies, 32 MiB for uploads and 64 MiB for downlink frames.
The parent has 32 MiB for IPC and 32 MiB for each WAN lane, including
1 MiB per lane for controls. During handover the draining worker retains
its own outstanding credits. Allow extra memory for this overlap, the
store index, codecs and runtime overhead.

Routes, retry delay, limits, header selection, anonymous access and logging
can change live. The outer retains per-upload cancellation policy and adjusts
shared pacing. TLS files are read again. New handshakes and new compression
streams use the updated settings. Existing connections drain naturally.
Restart to change listeners (including admin), peer addresses, tunnel mode,
server name, hint path or store directory.

Worker policy changes precede the next OPEN on the same IPC queue.
An unchanged inner TOML also requests executable handover. A failed
checkpoint keeps the old writer. The reload result describes file application.
Check the generation and handover log separately for executable replacement. This release uses private worker IPC v2.
Restart the inner parent when upgrading from IPC v1.

## Logs

Diagnostics go to stderr. Configure rotation and space limits in journald
or the container runtime. Levels are `error`, `warn`, `info` (default) and
`debug`. Lifecycle, peer, reload and store events bypass the threshold.
Repeated warnings are limited to one line per kind per ten seconds. The next
line reports the suppressed count. Enable `access` on the relay only when
one metadata line per HTTP request is needed.
