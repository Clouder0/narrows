[中文](README.zh-CN.md)

# Narrows

Narrows carries HTTP requests to LLM APIs, and their streaming responses,
across a slow or expensive network link. Coding agents and chat clients
resend the whole conversation on every turn, so most of each request body
repeats an earlier one. Narrows sends only the new bytes across the link,
rebuilds the full request on the far side, checks that it matches the
original exactly, and then forwards it. Streaming (SSE) responses come back
compressed.

```text
HTTP client → relay ── mTLS ── outer ══ WAN, two connections ══ inner → HTTP upstream
```

- The **relay** is an HTTP proxy that your clients talk to. It runs on the
  client's side of the WAN.
- The **outer** also runs on the client's side. It schedules uploads onto
  the WAN.
- The **inner** runs next to the upstream. It dials out to the outer, so it
  needs no inbound port, and it keeps recent request bodies on disk to
  rebuild later requests.

All three are the same `narrows` binary. Terms are defined in the
[glossary](docs/glossary.md).

## When to use it

Use narrows when:

- clients send LLM API requests (Anthropic, OpenAI and compatible APIs, or
  any other HTTP API) across a link where bandwidth is the bottleneck, for
  example tens of Mbit/s between regions;
- request bodies repeat earlier requests from the same API key, as agent
  conversations do.

Narrows does not help when the link is fast, or when requests do not repeat
earlier ones.

Narrows is not:

- a general proxy. The relay rejects WebSocket upgrades (426) and CONNECT
  (405), and it does not carry arbitrary TCP.
- a response cache. Every request reaches the upstream; narrows reuses
  request bytes, never responses.
- an authentication layer. The relay's HTTP listener has no TLS and no
  login. It forwards the client's credentials to the upstream unchanged.
  Keep the listener on a trusted network.
- a load balancer. Many relays can share one outer, but each relay talks
  to one outer, and an outer to one inner.
- portable. It runs on Linux only.

## Quick start: three roles on one machine

This takes about ten minutes, most of it the first build. You need Linux,
Bash, [rustup](https://rustup.rs), a C/C++ compiler, CMake, `curl` and
OpenSSL 3 or later. Run all steps in one Bash shell. The example ports 8080, 7443, 7444 and 9000 must be free.

**1. Build.** In a checkout of this repository:

```sh
cargo build --locked --release --bin narrows
export PATH="$PWD/target/release:$PATH"
cp -r examples ../narrows-demo
cd ../narrows-demo
```

**2. Make certificates.** The relay and outer always use mutual TLS. This
creates a CA, a server certificate for the outer at 127.0.0.1 and a client
certificate for the relay. (One CA is enough for a demo; production uses
separate CAs, see [Operations](docs/operations.md#certificates).)

```sh
new() {  # new NAME [openssl options]: a P-256 key and certificate
  openssl req -x509 -newkey ec -pkeyopt ec_paramgen_curve:P-256 -noenc \
    -days 30 -subj "/CN=$1" -keyout "$1.key" -out "$1.pem" "${@:2}"
}
new ca -addext basicConstraints=critical,CA:TRUE -addext keyUsage=critical,keyCertSign
new outer -CA ca.pem -CAkey ca.key -addext basicConstraints=CA:FALSE \
  -addext subjectAltName=IP:127.0.0.1
new relay -CA ca.pem -CAkey ca.key -addext basicConstraints=CA:FALSE
```

**3. Adjust the examples.** The example files already fit this demo: the
relay listens for clients on 127.0.0.1:8080; the outer listens for the
relay on 7443 and for the inner on 7444; the relay's catch-all route sends
requests to 127.0.0.1:9000, which the inner's `allowlist` permits; and the
outer and inner set `tunnel = true`, so the WAN hop on loopback needs no
certificates. Three changes remain. The examples take their memory budget
from the memory limit of the systemd unit they run in
([Run under systemd](docs/operations.md#run-under-systemd)); a plain shell
has no such limit, and a role without one refuses to start, so give each
role a `memory_bytes` of 256 MiB. The example inner stores data in
`/var/lib/narrows`; use a local directory instead. And turn on the relay's
access log so you can see what each request cost:

```sh
sed -i '1a memory_bytes = 268435456' relay.toml outer.toml inner.toml
mkdir -m 0700 store
sed -i 's|"/var/lib/narrows"|"store"|' inner.toml
sed -i 's|^access = false|access = true|' relay.toml
```

The store creates 256 MiB files as it needs them; this demo needs one, so
keep about 300 MiB free. The filesystem must be at least 1.2 GiB in size.
For a demo, a shared filesystem is fine; production gives the store its own
(see [Disk](docs/configuration.md#disk)).

**4. Start a test upstream and the three roles.** `narrows check upstream`
is a test server that answers each request with the BLAKE3 hash and length
of the body it received.

```sh
narrows check upstream 127.0.0.1:9000 > upstream.log 2>&1 & pids=$!
narrows outer outer.toml > outer.log 2>&1 & pids="$pids $!"
narrows inner inner.toml > inner.log 2>&1 & pids="$pids $!"
narrows relay relay.toml > relay.log 2>&1 & pids="$pids $!"
sleep 2; cat outer.log inner.log relay.log
```

You should see `WAN lane=0 online` and `WAN lane=1 online` from the outer
and the inner (the two WAN connections are called lanes),
`ready in ... generation=1` from the inner, and `outer connected` from the
relay.

**5. Send a request through the relay.** Clients use the relay as their
API base URL (for example `http://127.0.0.1:8080` instead of
`https://api.anthropic.com`); it is not an HTTP proxy setting. Any
credential works with the test upstream; the relay uses it to tell tenants
apart.

```sh
head -c 20000000 /dev/urandom > body.bin
curl -s http://127.0.0.1:8080/v1/test -H 'x-api-key: demo' --data-binary @body.bin; echo
curl -s http://127.0.0.1:8080/v1/test -H 'x-api-key: demo' --data-binary @body.bin; echo
tail -n 2 relay.log
```

Both answers show the same hash and `20000000`: the upstream received the
exact body twice. In the access log, `uplink_bytes` is what the request
sent towards the inner. The first request sent about 20 MB
(`outcome=BASE`: the relay asked the inner for an earlier body to reuse and
there was none). The second sent a few kilobytes (`outcome=COPY`), because
the inner rebuilt the body from its store. The first request also took a
few seconds: the example outer sends at most 27 Mbit/s (90 % of its
30 Mbit/s setting).

**6. Run the built-in check.** `narrows check relay` acts as a relay of its
own: it connects to the outer directly (with the relay's certificate), sends
5 turns of a growing synthetic conversation, one every 500 ms, to the test
upstream at 127.0.0.1:9000, and verifies every answer:

```sh
narrows check relay 127.0.0.1:7443 ca.pem relay.pem relay.key 127.0.0.1:9000 5 500
```

It prints one line per turn and exits 0 when all answers matched and later
turns reused earlier ones (`hit=1`).

**7. Stop** the four processes started in step 4 and remove the demo
directory:

```sh
kill $pids; wait $pids
cd .. && rm -r narrows-demo
```

To deploy for real, read [Operations](docs/operations.md) and the
[configuration reference](docs/configuration.md).

## Guarantees and limits

- **Exact bytes.** The upstream receives exactly the request body the
  client sent. The inner holds back the last byte of a body until the
  rebuilt body has the right length and BLAKE3 hash. If it does not, the
  inner closes the upstream connection before that byte, so the upstream
  never gets a complete wrong request, and the relay resends the whole body
  once. Response bodies reach the client byte for byte as the upstream sent
  them.
- **One upstream connection per request.** The inner never reuses an
  upstream connection.
- **Tenants are isolated.** Request bytes are reused only between requests
  with the same credentials (see [Tenants](docs/configuration.md#tenants)).
- **Bounded memory.** Each role splits its `memory_bytes` into fixed pools
  and reserves space in a pool before it allocates memory for a request.
  When a pool is full, new work is refused or waits; nothing grows without
  bound. The pools cover request data, not the whole process, so RSS is
  higher than `memory_bytes`. See
  [Memory budgets](docs/configuration.md#memory-budgets).
- **Bounded disk.** Only the inner writes request data to disk. Its store
  uses at most 70 % of its filesystem's size, and a body expires an hour
  after its last use. When the store is full, requests still go through;
  they are just not stored for reuse. See [Disk](docs/configuration.md#disk).
- **Body size.** `max_body_bytes`, at most 256 MiB. Larger bodies get 413.
  The relay's `memory_bytes` must be at least four times
  `max_body_bytes`; below that the relay refuses to start and names the
  minimum (see [Relay top level](docs/configuration.md#relay-top-level)).
- **Time.** Once the relay has read the whole request body from the
  client, the request must reach the upstream and get its response headers
  within 120 seconds; this is fixed. After that the response streams for as
  long as it takes. The outer admits a large upload (over 64 KiB on the wire) only if the share of
  the WAN that large uploads are guaranteed (`large_share_percent`, 30 % by
  default, of the paced rate) can carry it in time, and refuses it with 503
  otherwise. At the defaults that is about 120 MB of new bytes at 30 Mbit/s
  and about 40 MB at 10 Mbit/s.
- **When full or disconnected**, the relay usually answers 503 with
  `Retry-After` (`retry_after_seconds`, default 5); it never queues a
  request without bound. Not every failure is a 503: a client connection
  beyond the relay's socket pool is closed at once, and a response that
  fails after its headers ends early. A 503 does not always mean the
  upstream never saw the request: if the upstream received it and then
  failed before answering, the client also gets 503. Retry automatically
  only requests that are safe to repeat; LLM API calls usually are, but
  they cost tokens again.
- **No content in logs.** Logs and metrics never contain request or
  response content, headers or credentials. The inner's store holds request
  bodies on disk until they expire.

## Documentation

- [Configuration reference](docs/configuration.md): every key of every role.
- [Operations](docs/operations.md): deploy, reload, upgrade, monitor,
  troubleshoot.
- [Metrics reference](docs/metrics.md): every Prometheus metric.
- [Glossary](docs/glossary.md): wire and storage terms.
- [Design notes](docs/design/) record why things are the way they are.

The relay can also be embedded in a Rust program as a library
(`narrows::relay::Relay`); see the crate documentation.

## Build from source

`cargo build --locked --release --bin narrows` builds the binary with the
system allocator. Add `--features mimalloc` or `--features jemalloc` to use
one of those allocators instead.

For release builds for other Linux targets install Zig, cargo-zigbuild and
the Rust target, then run `just release <target> [system|mimalloc|jemalloc]`.
Use a `linux-gnu` target for a dynamically linked glibc binary or
`linux-musl` for a static one:

```sh
rustup target add aarch64-unknown-linux-musl
just release aarch64-unknown-linux-musl mimalloc
```

## Development

Use x86_64 Linux with rustup, a C/C++ toolchain, CMake, pkg-config, just
and cargo-deny. Tests need loopback, signals, `/proc` and a filesystem that
supports `fallocate`.

- `just check` runs rustfmt, Clippy and the tests.
- `just vectors` runs only the wire and disk format checks.
  `just vectors-tuned` repeats them with smaller queue limits and upload
  blocks, as the tests build them with `NARROWS_TEST_SMALL_QUEUES`.
- `just vectors-update` rewrites the format fixtures after an intended
  format change. Review `git diff -- tests/vectors`, then run
  `just vectors` again.
- `just audit` checks dependency sources, licenses, bans and advisories.
- `bench/README.md` covers `just bench quick`.

To cut a release, tag the tested commit `vX.Y.Z` and push the tag. The
Release workflow builds the GNU x86_64 archive and `SHA256SUMS`. To build
the same archive locally, run `scripts/package.sh X.Y.Z` at that commit
(needs Bash, Git, jq, GNU coreutils, GNU tar and gzip) and check it with
`(cd dist && sha256sum -c SHA256SUMS)`.

## License

Licensed under either of [Apache License, Version 2.0](LICENSE-APACHE) or
[MIT license](LICENSE-MIT), at your option.
