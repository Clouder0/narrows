[中文](zh-CN/configuration.md)

# Configuration reference

Each role reads one TOML file: `narrows relay relay.toml`, `narrows outer
outer.toml`, `narrows inner inner.toml`. Start from the files in
[examples/](../examples/). This page lists every key. A test
(`configuration_reference_matches_the_parser` in the `narrows` binary) fails
if a key the parser accepts is missing here, or if this page lists a key the
parser does not accept.

Rules that apply to every file:

- An unknown key or table is an error, and so is a value out of range. The
  process does not start, and a reload keeps the old configuration.
- Units are in the key name: `_bytes`, `_ms`, `_seconds`.
- Relative paths are relative to the working directory of the process, not
  to the TOML file.
- **Reload** says what happens when you change the key and send SIGHUP.
  *live* means the new value applies to new requests and new connections.
  *restart* means the reload is refused with `restart required: <key>` and
  the old configuration stays. See [Reload](operations.md#reload).

## Relay

The relay is an HTTP proxy. It accepts plain HTTP/1.1 and h2c (prior
knowledge) from clients. It keeps one long-lived mTLS connection to the
outer and sends all requests over it.

### Relay top level

| Key | Type | Default | Reload | Meaning |
| --- | --- | --- | --- | --- |
| `listen` | IP:port | required | restart | HTTP listener for clients. It has no TLS and no client authentication: keep it on a trusted network. |
| `outer` | host:port | required | restart | Address of the outer's `listen`. The host is also the name checked against the outer's certificate. |
| `memory_bytes` | integer | the unit's memory limit less 128 MiB | live | Memory budget for the whole relay. Set it only to override what the relay derives from its unit's limit ([Run under systemd](operations.md#run-under-systemd)). It must hold a body of `max_body_bytes` whole in `bodies` and scan it: at least 64 MiB (67108864) and four times `max_body_bytes`; the relay names the minimum when it refuses. See [Memory budgets](#memory-budgets). |
| `max_body_bytes` | integer | required | live | Largest request body, from 1 to 268435456 (256 MiB). A larger body gets HTTP 413. |
| `hints` | path | none | restart | File where the relay saves its hints (what it knows about the inner's store) every minute and on exit. Use an absolute path in a directory the relay can write, and one file per relay process. Without it, hints are lost on restart and the first request of each conversation after a restart sends more bytes. |
| `retry_after_seconds` | integer | 5 | live | Value of the `Retry-After` header on the relay's own 503 responses. |
| `body_idle_timeout_seconds` | integer ≥ 1 | 30 | live | If the client sends no body data for this long, the relay answers 408. (Separately, a connection that sends no complete request head for 30 s, including between keep-alive requests, is closed.) |
| `allow_anonymous` | boolean | false | live | When false, a request without credentials gets 401. When true, all such requests share one tenant. |
| `tenant_header` | header name | none | live | An extra header that goes into the tenant, see [Tenants](#tenants). When set, it is required: a request without it gets 401 unless `allow_anonymous` is true. |
| `session_header` | header name | none | live | The relay sends a hash of this header's value with each request. No decision in narrows 0.1.0 depends on it. |
| `[tls]` | table | required | live | The relay's client certificate for the outer. See [`[tls]` and `[wan_tls]`](#tls-and-wan_tls). |
| `[[routes]]` | array of tables | required | live | Where requests go. At least one. |
| `[admin]` | table | none | restart | Read-only HTTP for status and metrics. See [`[admin]`](#admin). |
| `[log]` | table | defaults | live | See [`[log]`](#log). |

### Relay `[[routes]]`

The relay checks routes in file order and uses the first match. A request
that matches no route gets 404. Each route needs `host`, `prefix` or both.

| Key | Type | Default | Reload | Meaning |
| --- | --- | --- | --- | --- |
| `host` | host name | none | live | Matches the request's host (from the URI or the `Host` header), ignoring case and port. Write the host without a port. Clients that use the relay as their base URL send the relay's own host name here, so most deployments route by `prefix`. |
| `prefix` | string | none | live | Matches when the request path starts with this string; it must start with `/`. It is a plain string match: `/v1` also matches `/v10`. The path is forwarded unchanged. |
| `target` | URL | required | live | Upstream that receives the request, as the inner sees it: `http://host[:port]`, `https://host[:port]`, or `IP:port`, short for `http://IP:port`. No path. The inner's `allowlist` must permit it: a target whose host is an IP address matches an entry with the same address and port; a host name matches only `["*"]`. |

The inner speaks HTTP/1.1 to the upstream and opens a new connection for
every request. It sets the `Host` header to the target's host and port and
sets `Content-Length` from the body. Hop-by-hop headers (`Connection` and
the headers it names, `Keep-Alive`, `Proxy-Connection`,
`Proxy-Authenticate`, `Proxy-Authorization`, `TE`, `Trailer`,
`Transfer-Encoding`, `Upgrade`) and `Expect` are dropped on the way. Other
headers, including credentials, pass unchanged. For `https` it verifies the
upstream's certificate against the built-in Mozilla root store.

A target with a host name, such as `https://api.anthropic.com`, works only
when the inner's `allowlist` is `["*"]`, because the allowlist holds IP
addresses. The inner then connects to whatever the routes name, so control
who can reach the outer (the relay certificates) and who can edit relay
configuration.

### Tenants

A tenant is the unit of isolation: the relay and inner reuse request bytes
only within one tenant, and the outer shares WAN capacity fairly between
tenants. The tenant is a hash of the non-empty values of these headers:
`tenant_header` (if configured), `Authorization` and `x-api-key`.

- Requests carrying the same values in these headers are one tenant.
  Requests with different API keys are always different tenants, even with
  the same `tenant_header` value.
- With `tenant_header` configured, a request must carry it; that header
  alone is enough. Without `tenant_header`, a request needs `Authorization`
  or `x-api-key`.
- A request without the required header gets 401, or joins tenant 0 if
  `allow_anonymous` is true.

The tenant is not an authorization check: the relay lets through any
request that has the headers, and the upstream decides whether the
credentials are valid.

The relay forwards all headers, including credentials, to the upstream
unchanged. It never stores or logs them.

## Outer

The outer accepts relays on `listen` and the inner's two WAN connections on
`wan_listen`. It schedules uploads onto the WAN and has no disk state.

### Outer top level

| Key | Type | Default | Reload | Meaning |
| --- | --- | --- | --- | --- |
| `listen` | IP:port | required | restart | mTLS listener for relays. |
| `wan_listen` | IP:port | required | restart | Listener for the inner. Always a specific address and port, never `0.0.0.0`, `::` or port 0. With `tunnel = true` it must also be a private address (RFC 1918, 100.64.0.0/10, link-local, loopback, or IPv6 unique-local). |
| `memory_bytes` | integer | the unit's memory limit less 128 MiB | restart | Memory budget for the whole outer. It reserves 64 KiB for each place in the handshake pool, which holds connections that have not authenticated yet. Set it only to override what the outer derives from its unit's limit ([Run under systemd](operations.md#run-under-systemd)). Below the minimum the outer computes (about 71 MiB) it refuses to start and names it. See [Memory budgets](#memory-budgets). |
| `tunnel` | boolean | false | restart | Set to true only if the WAN path is already an authenticated, encrypted tunnel; the WAN hop then runs without TLS. Set either `tunnel = true` or `[wan_tls]`, not both. |
| `[tls]` | table | required | live | Server certificate for relays, and the CA that signed the relays' client certificates. |
| `[wan_tls]` | table | none | live | Server certificate for the inner, and the CA that signed the inner's client certificate. Adding or removing the table needs a restart. |
| `[limits]` | table | defaults | live | WAN pacing and admission. |
| `[compression]` | table | level 5, window_log 20 | live | Compression of responses from the outer to each relay. New relay connections use the new value. |
| `[admin]` | table | none | restart | See [`[admin]`](#admin). |
| `[log]` | table | defaults | live | See [`[log]`](#log). |

### Outer `[limits]`

An upload is one request body on its way to the inner. It is *small* if
it is at most 64 KiB on the wire, otherwise *large*. When the outer refuses
an upload, the relay answers 503 with `Retry-After`. The outer also refuses
a large upload up front if the share of the WAN guaranteed to large uploads
cannot carry it before the request's 120-second deadline (see the time
limit in the [README](../README.md#guarantees-and-limits)). Changes to
these keys apply at once, also to uploads already queued.

| Key | Type | Default | Reload | Meaning |
| --- | --- | --- | --- | --- |
| `rate_bytes_per_second` | integer | 3750000 (30 Mbit/s) | live | Uplink capacity of the WAN that narrows may use, from 125000 to 1250000000. Set it to the link's capacity, or to narrows' share if other traffic uses the link. The outer also measures the link, and sends at 90 % of the lower of its measurement and this value. |
| `max_wait_ms` | integer | 100 | live | At most 1000. The outer refuses new uploads, small and large, while the queue of small uploads would take longer than this to send. Higher values queue more and refuse less. |
| `large_share_percent` | integer | 30 | live | From 1 to 99. Share of the WAN rate that large uploads keep when small uploads compete with them. Admission of a large upload counts only this share, so it also sets the largest upload that can cross in time. |
| `cancel_bytes` | integer | 1048576 (1 MiB) | live | When a client cancels a request, the outer may still finish its upload so the inner can store the body. It does so if the rest of the upload is at most `cancel_bytes`. |
| `cancel_ms` | integer | 1000 | live | At most 120000. It also finishes a cancelled upload if the rest can be sent within this time at the current pace. |

### Outer `[compression]`

| Key | Type | Default | Reload | Meaning |
| --- | --- | --- | --- | --- |
| `level` | integer | 5 | live | zstd level, from −5 to 5. |
| `window_log` | integer | 20 | live | zstd window as a power of two, from 10 to 23. Each relay connection reserves 6 MiB plus 2^`window_log` bytes of the outer's memory budget. |

Set both keys when you include the table.

## Inner

The inner dials the outer, rebuilds each request from its store and the
uploaded bytes, and sends it to the upstream. It runs as a parent process
and one worker process; the worker owns the store.

### Inner top level

| Key | Type | Default | Reload | Meaning |
| --- | --- | --- | --- | --- |
| `outer` | IP:port | required | restart | The outer's `wan_listen`. An IP address, not a host name. With `tunnel = true` it must be a private address, as for `wan_listen`. |
| `memory_bytes` | integer | half of the unit's memory limit less 128 MiB | restart | Memory budget for the parent and the active worker; a draining worker keeps its own beside it during a handover, hence the half. At least 38797312 (37 MiB). Set it only to override what the inner derives from its unit's limit ([Run under systemd](operations.md#run-under-systemd)). See [Memory budgets](#memory-budgets). |
| `tunnel` | boolean | false | restart | As on the outer. Set either `tunnel = true` or `[wan_tls]` with `server_name`. |
| `server_name` | DNS name or IP | none | restart | Name checked against the outer's WAN certificate. Required with `[wan_tls]`, not allowed with `tunnel = true`. |
| `[wan_tls]` | table | none | live | The inner's client certificate, and the CA that signed the outer's WAN certificate. Adding or removing the table needs a restart. |
| `[worker]` | table | required | see below | Store and upstream policy. |
| `[compression]` | table | level 3, window_log 20 | live | Compression of responses from the inner to the outer. New WAN connections use the new value. |
| `[admin]` | table | none | restart | See [`[admin]`](#admin). |
| `[log]` | table | defaults | live | See [`[log]`](#log). |

### Inner `[worker]`

| Key | Type | Default | Reload | Meaning |
| --- | --- | --- | --- | --- |
| `store` | path | required | restart | Existing directory for the store. Use a dedicated filesystem; see [Disk](#disk). The store holds request bodies, so make the directory private (mode 0700). |
| `allowlist` | list of IP:port, or `["*"]` | required | live | Upstreams the inner may connect to. A target must match an entry exactly, so a target with a host name is refused. `["*"]` alone allows any target, including host names and cloud metadata addresses; the inner logs a warning at start. An empty list does not start. |
| `upstream_write_ms` | integer ≥ 1 | 1000 | live | How long the upstream may stop reading the request body (TCP backpressure) before the inner fails the request with `inner_upstream_stall`. The same for every upstream, HTTPS or plain HTTP, public or private. It only tells a dead reader from a paused one: a paused reader holds its reader slot and window credit, which are bounded on their own. |

### Inner `[compression]`

| Key | Type | Default | Reload | Meaning |
| --- | --- | --- | --- | --- |
| `level` | integer | 3 | live | zstd level, from −5 to 5. |
| `window_log` | integer | 20 | live | zstd window as a power of two, from 10 to 23. |

Set both keys when you include the table.

## Shared tables

### `[tls]` and `[wan_tls]`

Both tables have the same three keys. All are PEM file paths and all are
required. The files are read at start and again at each reload.

| Key | Type | Default | Reload | Meaning |
| --- | --- | --- | --- | --- |
| `ca` | path | required | live | One or more CA certificates. The peer's certificate must chain to one of them. |
| `cert` | path | required | live | This process's certificate chain, leaf first. |
| `key` | path | required | live | Private key of the leaf certificate (PKCS#8, SEC1 or PKCS#1). |

There are two independent certificate pairs:

- **Relay hop.** The outer's `[tls]` has a server certificate valid for the
  host in the relay's `outer` key. The relay's `[tls]` has a client
  certificate. Each side's `ca` must have signed the other side's
  certificate.
- **WAN hop** (unless `tunnel = true`). The outer's `[wan_tls]` has a server
  certificate valid for the inner's `server_name`. The inner's `[wan_tls]`
  has a client certificate. Again each `ca` signs the other side.

### `[admin]`

Omit the table to turn the admin listener off. Each process needs its own
port. There is no authentication and nothing can be changed through it;
bind it to loopback or a management network. The endpoints are described
in [Monitor](operations.md#monitor).

| Key | Type | Default | Reload | Meaning |
| --- | --- | --- | --- | --- |
| `listen` | IP:port | required | restart | Admin HTTP listener. |

### `[log]`

Logs go to stderr. See [Logs](operations.md#logs).

| Key | Type | Default | Reload | Meaning |
| --- | --- | --- | --- | --- |
| `level` | string | `info` | live | One of `error`, `warn`, `info`, `debug`. Errors, start, stop and reload events are logged at every level. |
| `access` | boolean | false | live | Relay only: one line per HTTP request with sizes, timing and outcome, never content or headers. The outer and inner ignore it. |

## Memory budgets

Each role splits its `memory_bytes` into fixed pools when it starts (the
relay also on reload). `memory_bytes` is the unit's memory limit less
128 MiB unless the TOML sets it ([Run under systemd](operations.md#run-under-systemd)).
Work that cannot get space in its pool is refused or
waits; no pool grows past its share. The pools count what narrows allocates
for requests, not the whole process: RSS is higher, by the allocator's
retained memory, thread stacks, TLS state and the inner's store index,
which the 128 MiB is for. The *Name* column is
the pool's name in `/status` and in the `narrows_<role>_<name>_limit_bytes`
and `_used_bytes` metrics. The tables' last column is for a 1 GiB budget on the relay, a 768 MiB transfer budget on the outer and 532 MiB on the inner (where one share is then 16 MiB).

**Relay**

| Pool | Name | Share | At 1 GiB |
| --- | --- | --- | --- |
| Incoming HTTP bodies | `bodies` | 1/4 | 256 MiB |
| Accepted client sockets, 256 KiB each | `h2_windows` | 1/4 | 256 MiB, about 1,000 sockets |
| Connection to the outer | `links` | 16 MiB, taken from a quarter set aside for it | 16 MiB |
| Scans, diffs, compression, response decoding | `work` | 1/8, at most 128 MiB | 128 MiB |
| Encoded uploads | `encoded` | 13/128, at most 256 MiB | 104 MiB |
| Upload metadata | `metadata` | 1/128, at most 64 MiB | 8 MiB |
| Responses | `responses` | 1/128, at most 64 MiB | 8 MiB |
| Hints | `hints` | 1/128, at most 128 MiB | 8 MiB |

The pools add up to less than `memory_bytes`, because the connection to the
outer uses only 16 MiB of its quarter. A client socket beyond the
`h2_windows` pool is closed as soon as it is accepted.

The relay encodes a large body block by block as it sends it, and each
block holds room in `encoded` only until it is written, so the pool does
not limit the size of a body. When several uploads wait for room, each
tenant gets an equal share ([uplink.md §8](design/uplink.md)). `metadata`, which each attempt
holds until it is released, is shared the same way: an attempt beyond its
tenant's share is refused with `relay_metadata`. Large uploads are also limited by WAN time, see
[Outer `[limits]`](#outer-limits).

**Outer**. 64 KiB is reserved for each place of the handshake pool, the
connections that have not authenticated yet (see
[Network](operations.md#network)); at 1 GiB that is 4096 places and
256 MiB. The rest, the transfer budget, is split into 24 shares: the pools below take 23, and the last is slack. Below a
256 MiB transfer budget the two WAN connections keep their 32 MiB and the
other pools split what is left in the same proportions.

| Pool | Name | Share of the transfer budget | At 768 MiB |
| --- | --- | --- | --- |
| Relay connections, 6 MiB + 2^`window_log` each | `connections` | 14/24 | 448 MiB: 64 connections at `window_log` 20 |
| Upload parsers (wait for space) | `parsers` | 2/24 | 64 MiB |
| Pending upload requests (refuse when full) | `opens` | 1/24 | 32 MiB |
| Replies queued to relays, 4 MiB of it for control frames | `relay_queue` | 2/24 | 64 MiB |
| Compressed replies being sent | `packed` | 2/24 | 64 MiB |
| WAN connections, 16 MiB each | `wan` | 2/24, kept between 32 and 64 MiB | 64 MiB |

The outer accepts at most 64 relay connections; this is fixed. With a
large `window_log` or a small `memory_bytes`, the `connections` pool can
allow fewer. A relay connection beyond the limit fails its TLS handshake.

**Inner**. 4 MiB is set aside for store maintenance; the rest is split into 33 shares.

| Pool | Name | Shares | At 532 MiB |
| --- | --- | --- | --- |
| Rebuilding requests, response scratch | `rebuild` | 20 | 320 MiB |
| Replies with base suggestions | `replies` | 1 | 16 MiB |
| Uploads waiting for the worker | `uploads` | 2 | 32 MiB |
| Responses waiting for the WAN | `downlink_queue` | 4 | 64 MiB |
| Parent to worker | `ipc` | 2 | 32 MiB |
| Each of the two WAN connections, 1/16 share of each for control frames | `lane_queues` | 2 each | 64 MiB for both |

`lane_queues` reports only the lanes that are online. A share is at most
1 GiB, so on the inner memory beyond about 33 GiB stays unused.

During an inner handover the old worker keeps its memory until its last
response ends, on top of the new worker's. A derived `memory_bytes` is half of the limit less 128 MiB for that reason; one set in the TOML covers the parent and one worker, so leave room for twice it.

## Disk

Only the inner uses disk for request data (the relay's `hints` file is
small). The store writes 256 MiB files, each preallocated in full when it is
created, and creates them one at a time as it needs space. It stops creating
files at a cap computed from the size of the filesystem that holds `store`
(its total size, not its free space):

    cap = 70 % of the filesystem size − 313 MiB

The rest of the 70 % holds the store's checkpoints. The cap must allow at
least two files, so the filesystem must be at least about 1.2 GiB. Because
the store does not look at free space, other data on the same filesystem
can make its writes fail: give it its own filesystem in production.

A stored body expires one hour after it was last used, and its space is
reused. When the store is at its cap, new bodies are not stored, and
requests still reach the upstream.
