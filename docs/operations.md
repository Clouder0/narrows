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
another quarter reserves 128 KiB of receive window per accepted socket.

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
