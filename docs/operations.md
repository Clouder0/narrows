[中文](zh-CN/operations.md)

# Operations

How to deploy, change, upgrade, watch and fix a narrows deployment. Every
configuration key is in the [configuration reference](configuration.md);
every metric is in the [metrics reference](metrics.md).

## Deploy

### Where each role runs

```text
clients → relay ── mTLS ── outer ══ WAN ══ inner → upstream
         └──── client side ────┘          └─ upstream side ─┘
```

- **Relay**: close to the clients, on a network you trust, because its HTTP
  listener has no TLS and no authentication. You can run one relay per
  client host or one shared relay.
- **Outer**: on the client side of the WAN, reachable by the relays and by
  the inner. It keeps nothing on disk. Several relays can use one outer, up
  to 64 relay connections (see
  [Memory budgets](configuration.md#memory-budgets)).
- **Inner**: close to the upstream. It opens both WAN connections to the
  outer, so it needs no inbound port. It needs a dedicated filesystem for
  its store. Run exactly one inner per outer: while one inner is
  connected, the outer refuses any other.

There is no failover in 0.1.0. If the inner's host fails, start an inner on
another host with an empty store and the same outer address; the outer
accepts it once the old inner's connections are gone. Reuse restarts from
an empty store.

### Network

| From | To | Port (key) | Protocol |
| --- | --- | --- | --- |
| clients | relay | relay `listen` | HTTP/1.1 or h2c |
| relay | outer | outer `listen` | h2 over mTLS |
| inner | outer | outer `wan_listen` | two h2 connections ("lanes"), mTLS or inside your tunnel |
| inner | upstream | each route's `target` | HTTP/1.1, or HTTPS |
| monitoring | any role | `[admin] listen` | HTTP, read-only |

Use `tunnel = true` only when the outer and inner already talk through an
authenticated, encrypted tunnel such as WireGuard. narrows then refuses to
use a public address for the WAN hop. In tunnel mode the outer accepts as
its inner whatever host connects first while no inner is online, so only the
inner should be able to reach `wan_listen`.

The outer's two ports must be reachable by peers without credentials, which
can open connections at will. A connection takes a relay or lane slot only
once it has authenticated: a relay after its TLS handshake, an inner after
its HELLO. Until then it waits in one handshake pool for at most 3 s; both
ports share the pool. The pool holds half the outer's open file limit, at
most a quarter of its `memory_bytes` at 64 KiB a place and at most 4096
connections; when it is full, each new connection evicts the
oldest waiting one. A peer at 150 ms RTT needs about 1 s in the pool, so
keeping it out takes over 4000 new connections per second (2000 with
`LimitNOFILE=4096`). A waiting connection may read at most 8 KiB: a
relay's or inner's ClientHello and certificate flight must fit, which a
P-256 chain does with room to spare (2.4 KiB in the tests); a larger read
closes the connection. Each place then costs at most 64 KiB, and
`memory_bytes` reserves that for every place
([Run under systemd](#run-under-systemd)).
`narrows_outer_handshakes` shows the pool, `narrows_outer_handshakes_limit`
its places and `narrows_outer_handshakes_evicted_total` the evictions. The
outer, like every role, raises its soft open file limit to the hard one at start. If you know
your relays' and inner's addresses, also allow only those at a firewall in
front of both ports.

Whoever holds a relay certificate can name any tenant in its requests: the
tenant is what the relay says it is. Such a certificate can read the stored
requests of every tenant: it sends, as that tenant, a request whose start
matches a stored one (the first 4 KiB or more); the inner offers the stored
body as a base, and its bytes can then be copied into a request to any
upstream that the inner's `allowlist` permits, including one the
certificate holder runs. Treat relay keys like credentials to all tenants' traffic.

### Connect clients

Point each client's API base URL at the relay, for example
`ANTHROPIC_BASE_URL=http://relay.internal:8080` or an OpenAI client's
`base_url`. Do not configure the relay as an HTTP proxy (`HTTP_PROXY`):
clients then send CONNECT for HTTPS, and the relay answers 405. The relay
picks a route by path (and host, if the route sets one); the inner sends the
request to the route's `target` with the `Host` header set to the target.
Credentials pass through unchanged.

### Certificates

The relay hop always uses mutual TLS. The WAN hop uses mutual TLS unless
`tunnel = true`. Use a separate CA for each hop, so that a relay certificate
cannot be used on the WAN hop. Which file goes where is described in
[`[tls]` and `[wan_tls]`](configuration.md#tls-and-wan_tls). The
[quick start](../README.md#quick-start-three-roles-on-one-machine) shows
how to make test certificates with OpenSSL.

narrows does not warn before a certificate expires; monitor expiry
yourself. To renew, replace the files and send SIGHUP: they are read again
on every reload, and new connections use them. Established connections
keep their old certificates until they reconnect; restart the role to make
every connection use the new ones.

### Store volume

Give the inner its own filesystem, at least 1.2 GiB, mounted only for the
store. The store sizes itself from the filesystem's total size and does not
check free space, so other data on the same filesystem can make writes
fail. The store holds request bodies for about an hour: make the directory
mode 0700 and owned by the user that runs the inner. See
[Disk](configuration.md#disk).

Keep the inner's clock synchronized, and never step it backwards by more
than 5 seconds. If the inner sees its clock go back, it discards the
whole store, because it cannot trust the store's expiry times any more.

### Run under systemd

Create a system user (here `narrows`) that can read the TOML and key
files, write the store directory (inner) and the hints file's directory
(relay). Use one unit per role. The inner runs a parent and a worker
process; both are in the unit's control group and stop together.

```ini
# /etc/systemd/system/narrows-inner.service
[Unit]
Description=narrows inner
After=network-online.target
Wants=network-online.target

[Service]
User=narrows
WorkingDirectory=/etc/narrows
ExecStart=/usr/local/bin/narrows inner /etc/narrows/inner.toml
ExecReload=/bin/kill -HUP $MAINPID
Restart=on-failure
MemoryHigh=2G
LimitNOFILE=65536

[Install]
WantedBy=multi-user.target
```

Use the same unit for the relay and outer with `relay` or `outer` in
`ExecStart`. Relative paths in the TOML resolve against
`WorkingDirectory`; give the relay's `hints` an absolute path in a
directory the `narrows` user can write, such as `/var/lib/narrows-relay/`.
Each process logs to stderr, which journald collects.
`Restart=on-failure` matters for the inner: if its worker dies, the parent
exits with an error and systemd starts it again.

Set `MemoryHigh` on each unit; that is the one number per role for
memory. `LimitNOFILE` is the one for sockets: every role raises its soft
open file limit to the hard one at start, and the outer's handshake pool
follows from it and from memory. Each role sizes itself from these limits
when it starts:

- The memory limit L is the lowest `memory.high` or `memory.max` of the
  unit's cgroup and every slice above it (systemd's `MemoryHigh` and
  `MemoryMax`), and at most the host's memory (`MemTotal`, from
  /proc/meminfo). `memory_bytes` = L − 128 MiB on the outer and relay, and
  (L − 128 MiB) / 2 on the inner, whose old worker keeps its budget beside
  the new one's during a handover: everything that can run at once fits L.
  The 128 MiB is what the
  process holds outside its pools: the process itself (about 20 MiB RSS
  idle), allocator retained memory, thread stacks, TLS state of
  authenticated connections, the kernel's socket memory (cgroup v2
  charges it to the unit) and, on the inner, the store index and page
  cache. `MemTotal` only caps a cgroup limit: it is not a
  fallback. A top-level `memory_bytes` in the TOML replaces the derived
  value. Without a cgroup limit and without `memory_bytes`, the role refuses
  to start and says what to set.
- The outer's handshake pool has half the open file limit in places,
  at most a quarter of `memory_bytes` at 64 KiB each, and at most 4096; at
  least 16. `memory_bytes` reserves 64 KiB for each place, so a
  handshake flood and full transfer pools together stay within
  `memory_bytes`. The rest is the transfer budget T, split as in
  [Memory budgets](configuration.md#memory-budgets).
- The relay runs one thread per core it may use (`CPUQuota` counts); the
  outer and inner run on one thread each.
- Below a role's minimum it refuses to start and prints the minimum
  `memory_bytes`: the outer about 71 MiB (two WAN decoders and one relay
  connection at the largest `window_log`), the inner 37 MiB per worker
  (a limit of 202 MiB), the relay the
  smallest budget that holds a body of `max_body_bytes` whole in its
  `bodies` quarter and can scan it (at least 64 MiB; 256 MiB for the
  example's 64 MiB bodies). Add 128 MiB for the limit. Above it the pools
  scale down instead of refusing.
- On the inner, set `MemoryHigh`, not only `MemoryMax`: the store's page
  cache counts against the cgroup, and above `MemoryHigh` the kernel
  reclaims it instead of killing the inner. A `MemoryMax`, if any, goes
  above `MemoryHigh`.

`narrows <role> capacity FILE` prints what the role derives, without
binding or dialing; run it in the unit's cgroup (for example
`systemd-run --scope -p MemoryHigh=384M narrows outer capacity outer.toml`).
Each role also logs `capacity role=... memory_bytes=... from=cgroup
limit_bytes=... generations=...` at start, and `/status` shows every pool.
On the inner, `capacity` also prints `handover_total_bytes`, both workers'
budgets together. Each rebuild of a large upload takes about 9.25 MiB of
the rebuild pool, so 384 MiB carries about 8 at once.

| `MemoryHigh` | Outer and relay `memory_bytes` | Outer handshake places | Outer transfer T | Relay `bodies` | Inner `memory_bytes` per worker | Inner rebuild pool |
| --- | --- | --- | --- | --- | --- | --- |
| 384 MiB | 256 MiB | 1024 | 192 MiB | 64 MiB | 128 MiB | 75 MiB |
| 2 GiB | 1920 MiB | 4096 | 1664 MiB | 480 MiB | 960 MiB | 579 MiB |
| 8 GiB | 8064 MiB | 4096 | 7808 MiB | 2016 MiB | 4032 MiB | 2441 MiB |

The handshake places assume a soft open file limit of at least twice the
places shown. The table's numbers come from `capacity` at those limits.

The roles can start in any order. The relay and inner keep redialing the
outer (every 100 ms, backing off to 2 s) until it is up.

### First checks

After starting all three:

1. The outer and inner each log `WAN lane=0 online` and `WAN lane=1 online`.
   The inner logs `ready in ... generation=1`. The relay logs
   `outer connected`.
2. If the relay has an `[admin]` table, `curl http://<relay admin
   address>/readyz` returns `ready`.
3. Optionally, test the whole path with synthetic data. On the inner's
   side, run `narrows check upstream IP:PORT`. If the inner's `allowlist`
   does not already allow that `IP:PORT`, add it to the list and reload. On a relay
   host, run
   `narrows check relay OUTER:PORT CA.pem CLIENT.pem CLIENT.key IP:PORT`
   with the relay's certificate files. It connects to the outer as a relay
   of its own (the relay process is not involved) and sends 20 turns of a
   synthetic conversation, one a second; two optional arguments after
   `IP:PORT` set the number of turns and the interval in ms. Exit code 0 means every answer matched and
   later turns reused earlier ones. `narrows check --help` explains the
   arguments and exit codes. If you added a test entry, remove it and
   reload again.

## Reload

To change the configuration, replace the TOML file (write a new file and
rename it over the old one) and send SIGHUP to the process: `systemctl
reload narrows-<role>`. For the inner, signal the parent, which is the
unit's main process.

- If the new file is valid, it applies to new requests and new connections.
  Requests in progress finish with the old settings.
- If it is invalid, or changes a key that needs a restart, the process keeps
  the old configuration and logs `config reload error reason=...`.
  `restart required: <key>` names the key. The configuration reference
  marks each key *live* or *restart*.
- Check the result in `/status` (`last_reload`, `config_digest`) or the
  `config_reloads_total` metric.

There is no command that only validates a file. The process checks the
file when it starts and on every reload, and a rejected reload changes
nothing.

Lowering a memory budget on the relay does not cut memory already in use:
it applies as requests finish.

Changes to the outer's `[limits]` apply at once, also to uploads already
queued.

A SIGHUP to the inner with an **unchanged** file (same bytes) starts a
**handover** instead: the parent starts a new worker process from the
`narrows` binary at the same path; the old worker saves the store's state,
stops taking new requests and finishes the responses it is sending; and the
new worker takes over the store. This is how you load a rebuilt binary of
the same version on the inner. A changed file only applies the new
settings; send a second SIGHUP without changing the file if you also want a
handover.

- During the switch, new requests can be refused for a moment (503,
  reason `inner_recovering`), and uploads still arriving at the old worker
  after 5 seconds are cut off. Responses in progress continue.
- The inner logs `switching`, `drained` and `ready in ... generation=N`.
  `last_reload` says only that the file was accepted; check the generation
  in `/status` or `narrows_inner_worker_generation` to confirm the
  handover.
- If the new worker fails to start, or the old one cannot save the store's
  state (`handover aborted, checkpoint failed`), the old worker continues.
  If the new worker fails after the old one has released the store, the
  inner exits and systemd restarts it.

Stopping a process (SIGTERM or SIGINT) is not graceful: requests in progress
fail, and clients see a 503, a reset or a response that ends early. There
is no drain. Restart the relay or outer when traffic is low. The relay
saves its hints file before it exits.

## Upgrade

narrows has no compatibility between versions: run the same version on
every relay, the outer and the inner. When the roles connect, the outer
compares wire formats; on a mismatch it logs `connect failed peer=...
step=version ... peer speaks a different narrows wire format` and refuses
the peer after sending its own HELLO. Both sides log the mismatch and the
dialer counts it under `step="version"`. A matching wire format allows
connection but does not guarantee compatibility. The inner's store
and the relay's hints file may also change format between versions.
Upgrade all roles at once:

1. Stop every relay, the outer and the inner. Clients get 503 or connection
   errors until step 4.
2. Install the new binary on every host. Replace the file with `install` or
   `mv`, which give it a new inode; copying over a running binary fails.
3. Empty the inner's store directory and delete each relay's hints file.
   Skip this only if the release notes say the store and hint formats did
   not change. Starting empty is always safe: for the next hour, more bytes
   cross the WAN while the store refills.
4. Start the outer, the inner and the relays.
5. Do the [first checks](#first-checks).

To roll back, do the same with the old binary.

The store format changed after 0.1.0 was tagged, from NR1 to NR2: the
journal now keeps the relay's compressed literals. Binaries on both sides
of the change report version 0.1.0 and speak the same wire format; only the
inner's store differs. So across this change only the inner restarts; the
relays and the outer keep running:

- Upgrade the inner by restarting it on the new binary. It empties an NR1
  store itself when it starts, and logs `store format NR1 replaced by
  NR2, volume invalidated new_volume=...`; the relays then drop their
  hints for the old volume, and reuse comes back as clients send requests.
- Roll back only after emptying the store. An older inner refuses an NR2
  store: it logs `store open failed` and exits with `invalid volume
  record`. Stop the inner, empty its store directory (step 3), then start
  the old binary. The store is a cache of bases; nothing in it is needed
  for correctness.

The note below about rebuilt binaries of the same version does not cover
binaries on either side of a store-format change, even when both report
the same version: restart them as above.

A rebuilt binary of the same version (for example with another allocator)
does not need this: replace the file, send the inner a SIGHUP for a
handover, and restart the relay and outer.

## Monitor

### Admin endpoints

Add an `[admin]` table to each role to serve read-only HTTP on a separate
port. The example files have one, commented out, on ports 9801 (relay),
9802 (outer) and 9803 (inner). Keep it on loopback or a management
network; it has no authentication.

| GET | Returns |
| --- | --- |
| `/healthz` | 200 while the process can answer. |
| `/readyz` | 200 `ready` when the role can forward requests, otherwise 503. |
| `/status` | JSON: role, version, uptime, `config_digest` (BLAKE3 of the TOML file), `last_reload`, readiness, memory pools, and the role's connections and worker state. |
| `/metrics` | Prometheus text, see the [metrics reference](metrics.md). [examples/grafana.json](../examples/grafana.json) is a Grafana dashboard for it. |

`narrows status 127.0.0.1:9801` prints `/status` as formatted JSON.

When each role is ready:

- **Relay**: it has a live connection to the outer, and the outer reports a
  usable inner.
- **Outer**: at least one WAN connection reports a working inner worker.
- **Inner**: its worker has opened the store and accepts requests, and at
  least one WAN connection is up.

The inner reports its state every second, even when idle. After three
seconds without a report the outer stops being ready, and so do its
relays. Readiness does not test the upstream, and it does not promise room
for any particular request.

### Alerts

Load [prometheus-rules.yml](../examples/prometheus-rules.yml) through
Prometheus `rule_files`. Scrape each admin endpoint separately. Start with
these thresholds and adjust for local traffic. Also monitor scrape failures
with Prometheus `up` because a stopped process cannot report readiness.

| Alert | When it fires, and what to check first |
| --- | --- |
| `NarrowsFailures` | One reason exceeds 2% of all attempts for 5 minutes. Look up the reason below and compare the outer and inner failure counters. |
| `NarrowsRestart` | Uptime fell in the last 15 minutes. Check the exit status and the inner's `worker lost` line. |
| `NarrowsDown` | A role or WAN lane was unready for 2 minutes. Check `/status` and `connect failed` lines. |
| `NarrowsPeerVersion` | A relay or the inner failed to connect in the last 5 minutes because the outer speaks another wire format. Compare `local=` and `remote=` in the `connect failed ... step=version` line and [upgrade](#upgrade) together. |
| `NarrowsStore` | Check the last 10 minutes of errors by `op` and `kind`. A full disk or store limit can stop reuse while requests still succeed. |

The [Grafana dashboard](../examples/grafana.json) shows failures by reason
and the [stage p99](metrics.md#stage-latency) for each role. Use the same
time window when comparing them. Read outer `drain` separately for small and
large uploads. It runs from writing OPEN to writing END on the WAN lane,
including pacing, back-pressure and transfer time. A rise for small uploads
can reveal a blocked lane even when their initial queue time stays low.

### Logs

Each process logs to stderr, one line per event, prefixed `narrows:`.
Rotation and retention are up to journald or your container runtime.

- `[log] level` filters lines: `error`, `warn`, `info` (default),
  `debug`. Errors, start, stop and reload events are logged at every level;
  warnings when `level` is `warn`, `info` or `debug`.
- A line of one kind that repeats is logged at most once per ten seconds;
  the next line of that kind says how many were suppressed
  (`suppressed=N`). Count events with metrics, not log lines.
- Each role logs a failed request as one line, also rate-limited:

  ```text
  narrows: failed attempt=6b925b5700000001 stream=2 lane=0 tenant=6682410349815445784 outcome=error reason=inner_upstream_connect detail="inner_upstream_connect"
  ```

  The relay gives every request an `attempt` id, and the outer and inner
  log the same id, so you can follow one request across the three roles.
  `reason` names the place that decided the failure; the same names label
  the relay's `narrows_relay_attempts_total` and the outer's and inner's
  `_failures_total` metrics.
  `outcome` is `full` (no capacity, try later), `refused` (this request
  will not succeed as it is), `disconnect`, `error` or `cancelled`. The
  [reason registry](design/observability.md#11-registry) in the design
  notes lists every reason with what to check.
- `[log] access = true` on the relay adds one line per HTTP request:

  ```text
  narrows: method=POST route=2 status=200 request_bytes=20000000 http_response_bytes=73 uplink_bytes=2693 copy_bytes=12 lit_bytes=0 head_us=37416 total_us=37425 outcome=COPY
  ```

  | Field | Meaning |
  | --- | --- |
  | `route` | 1-based index in `[[routes]]`; 0 when none matched. |
  | `status` | HTTP status sent to the client; 499 if the client left first. |
  | `request_bytes` | Body size received from the client. |
  | `http_response_bytes` | Response body bytes sent to the client. |
  | `uplink_bytes` | Bytes the request sent towards the inner: the request head, the parts of the body that had to be sent, and control frames. |
  | `copy_bytes` | The share of `uplink_bytes` that told the inner which stored bytes to reuse. A few bytes can stand for megabytes. |
  | `lit_bytes` | The share of `uplink_bytes` that carried body bytes, compressed where that helps. |
  | `head_us` | Microseconds until response headers (or the relay's own error). |
  | `total_us` | Microseconds until the line was written. |
  | `outcome` | See below. |

  This `outcome` is the access log's own; its values differ from the
  `failed` line's `outcome` above.

  | Outcome | Meaning |
  | --- | --- |
  | `COPY` | Part or all of the body was rebuilt from the inner's store. |
  | `LIT` | The whole body was sent. |
  | `BASE` | The relay first asked the inner which earlier body to reuse, then sent the request: with reuse if `copy_bytes` is above zero, in full otherwise. The first request of a conversation usually looks like this. |
  | `MISS` | Rebuilding failed and the relay resent the whole body. |
  | `REJECT` | The relay refused the request itself (4xx). |
  | `FULL` | 503: no capacity somewhere on the path (`outcome=full`). |
  | `DOWN` | 503 for any other failure before response headers (refused, disconnected, error), or a response that ended early. The `failed` line has the reason. |
  | `CANCEL` | The client went away first. |

Logs never contain request or response content, headers or credentials.

## Troubleshoot by symptom

Start with the relay's `failed attempt=... reason=...` lines and access log
(`[log] access = true`), and each role's `/status`. The `reason` is the
quickest way in; the sections below cover the common ones.

### Clients get 503 with `Retry-After`

Before retrying in a client, note that a 503 can come after the upstream
received the whole request (it then failed before answering), so a retry
may run the request twice. Failures with `outcome=full` happen before the
request reaches the upstream.

**Capacity (`outcome=full`, access log `FULL`).**

- `relay_*` reasons (`relay_work`, `relay_encoded`, ...): a relay pool is
  full. Compare each `narrows_relay_<pool>_used_bytes` with its
  `_limit_bytes` (pool names are in
  [Memory budgets](configuration.md#memory-budgets)). A full `bodies` or
  `h2_windows` pool has no reason line. A full `bodies` pool answers 503 and
  shows as `narrows_relay_body_refusals_total`; a full `h2_windows` pool closes
  new client connections at once, with no 503 and no counter, so compare
  `narrows_relay_h2_windows_used_bytes` with its limit. Raise the unit's `MemoryHigh` or spread
  clients over more relays.
- `outer_small_backlog`, `outer_large_backlog`: the WAN uplink is full.
  Check that `rate_bytes_per_second` matches the link
  (`narrows_outer_rate_estimate_bytes_per_second` shows what the outer
  measures). If it does, the link is too small for the load; raising
  `max_wait_ms` only trades refusals for queueing delay.
- `outer_deadline_admit`: a large upload could not cross the WAN within
  the request's deadline at the large-upload share of the rate. It happens
  even on an idle link if the body is big for the link; see the time limit
  in the [README](../README.md#guarantees-and-limits). Its outcome is
  `full`, but retrying the same body will not help.
- `outer_downlink`: responses fill the WAN in the other direction. Only
  more bandwidth or less load helps.
- `inner_recovering`: the inner's worker is starting or handing over.
- `inner_upstream_stall`: the upstream stopped reading the request body
  for longer than `upstream_write_ms` (default 1000 ms, the same for every
  upstream). Pauses shorter than that, such as a garbage-collection pause
  on the upstream, only slow the upload.
- `inner_readers`: check `narrows_inner_readers` and the tenant on the
  failure line. A single tenant can fill its large-upload share at 14
  readers, well below the total of 32. See [reader shares](design/uplink.md#7--readers-of-large-uploads-by-tenant).
- Other `inner_*` reasons: a pool or slot on the inner is full; compare the
  inner's `_used_bytes` gauges with their limits and consider raising its
  unit's `MemoryHigh`.

**Will not succeed as sent (`outcome=refused`, access log `DOWN`, or
`REJECT` for `relay_oversize`).**

- `relay_oversize`: one request needs more of a relay pool than the whole
  pool (`detail` names it), and every retry fails the same way, so the
  client gets 413 (access log `REJECT`). Raise the relay unit's `MemoryHigh`.
- `inner_target`: the route's `target` is not in the inner's
  `[worker] allowlist`. Add it as `IP:port`. A target with a host name is
  refused unless the allowlist is `["*"]`.

**Lost link or upstream failure (`outcome=disconnect` or `error`, access
log `DOWN`).**

- `relay_no_outer`, `relay_unbound`, `relay_link_lost`: the relay has no
  working path to an inner; see [The relay is not ready](#the-relay-is-not-ready).
- `inner_upstream_connect`, `inner_upstream_write`, `inner_upstream_read`:
  the upstream refused the connection, closed it during the body, or failed
  during the response. Test the upstream from the inner's host.
- `head_us` is about 120000000: the request did not reach the upstream and
  get response headers within 120 s.

### The relay is not ready

Check `narrows_relay_outer_connected`, the relay's
`connect failed peer=outer step=...` lines and
`narrows_relay_connect_errors_total{step=...}`.

| Sign | Cause |
| --- | --- |
| `step="tcp"` | The outer is down, or a firewall blocks the relay's `outer` address. |
| `step="tls"` | The outer's certificate does not match the host in the relay's `outer` key, or is not signed by the relay's `[tls] ca`. |
| `step="protocol"`, and the outer logs `relay handshake failed` | The relay's client certificate is not signed by the outer's `[tls] ca`, or has expired. |
| `step="version"`, and the outer logs `connect failed peer=relay step=version ... peer speaks a different narrows wire format` | The relay runs a version with another wire format. See [Upgrade](#upgrade). |
| `outer_connected` is 1 but not ready | The outer has no working inner: see the next section. |

### The WAN connections do not come up

The outer's `narrows_outer_lane_online` is 0, and the inner logs
`connect failed peer=outer lane=N step=...`
(`narrows_inner_connect_errors_total{step=...}`).

- `step="tcp"`: the inner cannot reach the outer's `wan_listen`. Check
  routing and firewalls from the inner's host.
- `step="tls"` or `"protocol"` with `[wan_tls]`: the outer's WAN
  certificate must be valid for the inner's `server_name`, and each side's
  `ca` must have signed the other side's certificate.
- `step="version"`: the outer logs `... step=version ... peer speaks a different narrows wire
  format`: the inner runs a version with another wire format. See
  [Upgrade](#upgrade).
- `step="protocol"` while the outer's lanes stay online and it logs
  `WAN connection failed or closed`: another inner is already connected to
  this outer, and the outer refuses the new one for as long as the first
  stays connected.
- The inner or outer exits at start with the message `expected a specific
  WAN IP:port, private tunnel address required for tunnel mode`. Either
  `wan_listen` is `0.0.0.0`, `::` or port 0 (never allowed), or
  `tunnel = true` is set and an address is not private.

### The inner does not become ready or exits

- `store open failed` followed by `No such file or directory`: create the
  `[worker] store` directory.
- `store open failed` followed by `WouldBlock`: another inner process
  already uses this store. Only one may.
- `insufficient log capacity` (the store's journal, not the process log):
  the store's filesystem is smaller than about 1.2 GiB.
- `worker lost code=signal signal=9`, then the inner exits with
  `worker socket closed`: its worker process died, for example killed by
  the kernel for lack of memory. Check the kernel log. systemd restarts it
  with `Restart=on-failure`.
- After a restart, the worker reads the store before it is ready. The
  `ready in ... us` line says how long that took.

### Requests pass but nothing is reused

The access log shows `LIT`, or `BASE` with `copy_bytes=0`, where you
expect reuse, and `narrows_relay_hits_total` stays flat.

- The requests carry different credentials, so they are different tenants.
  Check that the client sends the same API key every time.
- More than an hour passed since the earlier request; its body expired.
- The store cannot write: the inner logs `store publication failed kind=...`
  and `narrows_inner_store_errors_total{op="publish"}` grows. `kind=limit`
  is the store at its cap, `disk_full` a full filesystem, `io` a disk
  error.
- The store was emptied or replaced, or the inner's clock went backwards
  (the inner logs `volume invalidated`). The store starts again empty, and
  reuse comes back as clients send new requests.
- The relay restarted without a `hints` file. Only the first request of
  each conversation is affected.

### Other client errors

| Status | Cause |
| --- | --- |
| 400 | The request target has no path that starts with `/`, for example `OPTIONS *`. |
| 401 | `allow_anonymous` is false, and the request lacks `tenant_header` (when configured) or has neither `Authorization` nor `x-api-key` (when not). |
| 404 | No route matches the host and path. |
| 405 | CONNECT: the client uses the relay as an HTTP proxy instead of a base URL. |
| 408 | The client sent no body data for `body_idle_timeout_seconds`. |
| 413 | The body is larger than `max_body_bytes`, or one request needs more than a whole relay pool (`relay_oversize`). |
| 426 | WebSocket upgrades are not supported. |

### A reload did nothing

Look at `last_reload` in `/status` or the `config reload error` log line.
`restart required: <key>` means the key needs a restart. `invalid <role>
TOML` does not say which line is wrong: look for an unknown key, a missing
required key, a wrong type, or a value out of range, using the
[configuration reference](configuration.md).

### Memory use is higher than `memory_bytes`

Expected: `memory_bytes` counts request data only, and on the outer the
handshake pool. The 128 MiB between it and the unit's limit holds the
allocator's retained memory, thread stacks, TLS state and, for the inner,
the store index and page cache ([Run under systemd](#run-under-systemd)).
The inner's `memory_bytes` is half of what is left, so a second worker
during a handover fits too. Use the
`_used_bytes` gauges to see which pool is busy.
