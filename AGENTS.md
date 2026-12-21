# Working on Narrows

Narrows carries HTTP requests and streaming responses over a limited WAN.
It preserves bytes while reusing verified request data and compressing SSE.
Start with [the glossary](docs/glossary.md) and the three TOML files in examples/.

## Map

- src/lib.rs defines the public API and shared byte ownership.
- src/bin/narrows/main.rs selects relay, outer, inner, dump or check.
  config/ parses one strict TOML schema per role. relay.rs runs the HTTP proxy.
- src/relay.rs owns attempts and budgets. relay/connection.rs handles h2,
  transfer.rs handles uploads and replies, traffic.rs accounts for bytes.
- src/outer.rs owns lane state, stream mapping and pacing. outer/server.rs
  accepts peers. admission.rs checks uploads against limits.rs. queue.rs
  schedules tenants across both lanes. rate.rs samples TCP.
- src/inner.rs receives frames. inner/lane.rs dials the outer. bridge.rs
  routes streams across worker generations. generation.rs handles handover.
  worker.rs runs the store owner. rebuild.rs gates writes to upstream.rs.
- src/dedup.rs chooses parts and COPY ranges. upload.rs encodes uploads.
  hints.rs holds relay metadata. store.rs and store/ own the inner journal,
  catalog, bounded reader, recovery and reclamation.
- src/transport.rs owns TLS, h2 policy and frame streams. wire.rs defines
  frame bytes. ir.rs preserves SSE bytes. deltas.rs packs response records.
  target.rs parses authorities. headers.rs handles hop-by-hop fields.
- Unit tests live beside modules. tests/ contains integration tests and
  shared fixtures. tests/vectors/ pins synthetic wire and disk examples.

## Invariants

- Withhold the last request byte until END, length and BLAKE3 all agree.
  Verify empty uploads before sending. Never reuse an upstream connection.
- Scope hints, bases and scheduling to a tenant. A hint can be wrong.
  Never share upload compression history across requests.
- Bound every buffer, queue and disk allocation. An unbounded channel needs
  a separate bound. Hold byte credits until the last slice drops.
- Keep request content, headers, keys and credentials out of logs and errors.
- Narrows is a standalone public project. Explain reasons in place; never cite
  an outside task tracker or private repository.
- Golden vectors define wire and disk bytes. Keep tuning independent of format.

## Commands

- Run `just check` for formatting, clippy, tests and the quick production-shaped
  check (bench/check.py, about 15 s; it needs unprivileged user namespaces and
  ip, tc, ethtool, nsenter, unshare, sysctl, ping, ss) on Linux.
- Run `just vectors` and `just vectors-tuned` for normal and smaller queues.
- Use `just vectors-update` only for an approved format change. Review every
  byte difference and explain derived checksum and compressed changes. A wire
  change also rewrites tests/vectors/format.hex, the HELLO fingerprint; run the
  update again so the HELLO frames carry it.
- Run `cargo test --lib relay::`, `cargo test --lib outer::`,
  `cargo test --lib inner::`, or `cargo test --lib store::` for one role or store.
  Other filters include `wire::`, `dedup::`, `ir::`, `queue::` and `transport::`.
- Run `cargo test --bin narrows` for config. Use `cargo test --test relay`,
  `cargo test --test link` and `cargo test --test handover` for whole paths.
- Run `just bench quick` on isolated cores under the host's load lock if shared.
  Compare deterministic counters separately from live timings.
- Run `just fuzz TARGET SECONDS` for wire, inner, outer, relay, store, hints,
  config, http or upstream, also under the load lock. It seeds from the vectors, keeps
  new inputs in fuzz/corpus and minimises it. `just check` only builds every
  target, and prints SKIPPED when the pinned nightly or cargo-fuzz is missing.

## Changes

- Give each source module a leading //! describing its scope and boundaries.
  Document public items. Keep tests in sibling files and use virtual time.
  Bound every wait on another task or process with `.within(stage)`,
  `wait_while` or `Lines` from tests/support/wait.rs, so a hang names its stage.
- For a frame, assign a tag and bounds in wire.rs, name it for dump, specify
  direction and stream state, and update both peers. Check worker routing,
  flow control, cancellation, accounting and the bench decoder. Test fragmented
  and malformed input and pin a multi-hop example.
- For a config field, update the owning role schema and example together.
  Use explicit units. Validate once before serving. Pass typed values to the
  consumer, including the worker if needed. Test defaults and invalid input.
