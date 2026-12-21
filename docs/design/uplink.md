# Uplink admission and scheduling

Status: implemented for 0.1.0. Base: main 15bb3fa. The reason codes used here
are those of [observability.md](observability.md) §1.1.

The workload this page is built for is an API gateway that embeds the
relay: one tenant is one account, often itself a relay with many users
behind one key. Requests up to 100 MB are interleaved with many small ones.
A load test of that workload found three failures. This page fixes them
with one scheduler and one flow control.

| Failure | Cause | Change |
|---|---|---|
| Uplink stall: one large upload stops, every new upload POST times out after 10 s | The outer polled only the oldest upload of a tenant. Each admitted upload behind it may hold up to one h2 stream window (256 KiB) of unread body on the shared relay connection window (1 MiB since 42b6fe0, 4 MiB before). Four of them leave the oldest upload no window for its own body. | Every admitted upload is polled (§1) |
| A large upload makes its own tenant's next uploads over 64 KiB fail with `Uplink` | Admission counted all of the tenant's queued bytes as ahead of the new upload | Count one frame per own upload; share the deadline budget equally between tenants (§2) |
| 100 MB fails 0.6–1.2 s into the transfer with inner FULL | A worker slower than the WAN for one upload: a 10 ms handoff wait, then the 32 MiB IPC credit | Per-upload window granted by the worker (§3) |

## 1 · Two-level deficit round robin

**What.** Within each class (small ≤ 64 KiB, large), tenants share the class
by bytes in deficit round robin, as before. Within a tenant, the turn goes to
the oldest upload that has a frame ready, and an upload that sent a frame
moves behind the tenant's other uploads. An upload whose relay body has not
arrived, or whose window is used up, is skipped.

**Why.** A stall needs an upload that waits for h2 window while the window
is held by bodies that nobody reads. Now every admitted upload is polled, so
every body that holds window is read and releases it. Whether an upload moves
depends on the WAN lane and on its own window, never on another upload's
relay body. The same rule ends head-of-line blocking inside a tenant: a 1 MB
upload behind a 100 MB upload of the same tenant gets every other frame
instead of waiting for the whole 100 MB.

**Cost.** Uploads of one tenant now finish in processor-sharing order rather
than in arrival order. Under load the oldest upload finishes later than with
FIFO. Fairness between tenants is unchanged: a tenant still gets one quantum
per round however many uploads it has. Only an upload that was woken since
its last poll (its relay body, a GRANT or ADMIT) is polled; finding the
ready one checks a flag per waiting upload, so a turn costs one poll per
ready upload however many wait.

`tests/uplink.rs` stalls on 15bb3fa (12 concurrent 1 MiB uploads of one
tenant at 20 MB/s). It passes there with the old 4 MiB connection window and
stalls again with 24 uploads, so the deadlock existed in cc58a65 and 42b6fe0
only made it reachable.

**WAN writes.** With no small backlog and a full send window, the outer
packs ready large turns on one lane into the same h2 write. Each turn still
uses its own deficit and upload credit. It stops at an OPEN or END, the
existing flush deadline or the first poll without another ready turn. The
guaranteed share under contention still takes one turn at a time.

The scheduler checks the space before polling another turn. Of the 96 KiB
send window it leaves 16 KiB for priority traffic and allows for a final
64 KiB OPEN plus 26 bytes for the widest header and an immediate CANCEL.
This bounds the batch at 80 KiB with one timing mark, inside the existing
window. There is no separate queue or change to the relay credits in §8.
Pacing charges the entire batch, so a small upload arriving just after the
write can wait for more bytes than with single-frame writes.

On five alternating pairs of the loopback `bench/profile/profile.py upload`
workload the outer's median CPU fell from 0.835 to 0.599 core-ms per MB.
The peer's h2 frame size can still split a batch into several writes.

## 2 · Admission counts turns, and shares the deadline budget

**What.** A large upload is admitted if the bytes sent before its first
frame fit `max_wait_ms` at the paced rate. Those bytes are the small backlog,
one frame per queued upload of the same tenant, each other tenant's DRR
credit plus one quantum per round this tenant needs, and one indivisible
frame. The deadline rule then admits it if either of two conditions holds:

- all admitted large bytes plus it drain at the guaranteed share by the
  earliest deadline, as before; or
- the tenant's own large bytes plus it fit an equal share of that service
  by the tenant's own earliest deadline. The service is split among the
  tenants with queued large uploads, counting this one.

**Why.** Under §1 a new upload waits for one frame of each own upload, not
for their remaining bytes. Counting the remaining bytes refused requests that
would have started at once. Without the bound on the tenant's own bytes, the
deadline budget would be the only limit, and every tenant shares it. One
account sending large requests faster than they drain would then fill it, and
every other tenant's large requests would get `outer_deadline_admit`. DRR
gives each of n waiting tenants at least 1/n of the service, so an upload
within its share is served in time whatever the others hold. A tenant
alone may still use the whole budget, and a tenant beyond its share takes
budget that nobody else uses.

**Cost.** The first condition no longer protects every admitted deadline.
Suppose a tenant took most of the budget while alone, and others then arrive
within their share. Its last uploads drain at its share of the service, and
they can reach their deadline (`outer_deadline_expired`). In total, admitted
large bytes are bounded by the budget plus one share per tenant, and the
tenants by `MAX_IN_FLIGHT` routes and the OPEN credit. The bytes they hold
at the outer are bounded by the relay connection's h2 window.

## 3 · Per-upload window, granted by the worker

**What.** Each upload starts with `INITIAL_WINDOW` (256 KiB) of piece cost:
the worker's memory for a BODY or END piece, the expanded literal plus 128
bytes (`upload::piece_cost`). The outer sends no BODY or END beyond the
upload's credit. When the worker accepts an OPEN, it reserves the upload's
whole window from its upload credit, and the upload's pieces take from that
reservation, never from the shared credit. For an upload larger than
`DIRECT_UPLOAD` it widens the window to an eighth of its upload credit
(4 MiB at the default 532 MiB) with a `GRANT` frame if two conditions
hold: all widened windows stay within half the upload credit, and the
tenant's own widened windows within an equal share of that half among the
tenants with large uploads, widened or waiting at the initial window,
counting itself. Otherwise the upload
keeps the initial window. Unlike the deadline rule of §2, the half is a hard
limit, because initial windows need the other half. As the rebuild consumes
pieces, it returns them in a `GRANT` each time a quarter of the window is
used. The worker's receive loop no longer waits for any upload: the handoff
queue per upload is unbounded and the window bounds it. So the 10 ms handoff
wait and the `inner_handoff` reason are gone.

**Why.** Without a window, a single upload is pushed at the WAN rate whatever
the worker can take, and the inner can only refuse it in the middle. With the
window, a slow worker slows only that upload. The outer skips it (§1) until
the grant arrives, and other uploads continue. The outer blocks only with less
than one piece of credit left, so at least the window minus one piece (16 KiB)
is then outstanding at the worker. The worker returns credit each quarter
window it consumes, so a blocked upload always gets a grant.

**Cost.** One upload's throughput is at most window / RTT. That is 4 MiB per
round trip between outer and worker, about 80 MB/s at 50 ms. A large upload
waits one round trip for the widening grant after its first 256 KiB. A
tenant alone widens four uploads at the default credit. A tenant that
arrives while they run keeps the initial window until one of them ends, and
then gets its share. Because a waiting tenant counts in the share, the first
tenant cannot take a freed window back ahead of it. A
tenant's fifth concurrent large upload, or its third while another tenant
has a large upload, moves at most 256 KiB per round trip. The other half of the credit
holds initial windows, and an OPEN that finds no credit for its window is
refused with `inner_uploads` before its first byte, never in the middle. There is
one `GRANT` (8 bytes on the WAN) per quarter window consumed, about 100 for a
100 MB upload. An upload that waits for a grant keeps up to one stream window
(256 KiB) of unread relay body in the relay connection's 1 MiB h2 window.
While four of them wait at once, new upload POSTs on that connection wait for
the next grant. That is a delay at the pace of the worker and its upstream,
not a stall. The grant depends only on them, and the rebuild waits for the
upstream at most its connect timeout (5 s) plus its write budget. One relay
connection carries every account of an embedding gateway, so this delay reaches
all tenants on it.

## 4 · Lanes by class

**What.** Small uploads take WAN lane 0 and large ones lane 1. Each takes the
other lane while its own is not usable. Before this change the lane was
`hash(tenant) & 1`.

**Why.** With one tenant per customer account, the hash put all of a key's
traffic on one lane, so small requests shared a socket, an h2 window and the
inner's lane reader with that key's 100 MB upload. By class, a small request
never queues behind large bytes below the scheduler, and a single-tenant
deployment uses both TCP connections.

**Cost.** A deployment with only small or only large traffic uses one lane,
as a single tenant did before. Large uploads share one TCP connection's
congestion window. Above the scheduler, small and large bodies still share
the relay connection's 1 MiB h2 window. While four or more large uploads
queue, a small request's body waits there for window at the WAN pace: the
+25 ms first byte measured for small requests during a 100 MB upload.

## 5 · Refusals carry their reason

The relay hop's `REFUSED` carries one full reason byte; every other failure
travels as `CLOSE [reason]` ([observability.md](observability.md) D4). An
upload POST that the outer refuses before its first frame is answered in the
POST body with one `REFUSED` frame on stream 0. `outer_first_frame` covers
both the parser pool and a relay that sends nothing for 10 s. The relay's
`Error` carries the reason.

## 6 · Compression levels

**What.** Relay literals (each ≤ 16 KiB with the preceding 16 KiB as prefix)
and journal records (1 MiB, no dictionary) now use zstd level 1 instead of 3.

**Why.** Measured with one core of a load slot on 67 MB of bodies: narrows'
bench transcripts (`bench/corpus`, shapes cc, codex and image, turns 0, 15
and 31) and 40 synthetic bodies sized to resemble production requests,
which are random text over 16 letters. "Ratio" is output over input bytes.

| Corpus | Relay literal level 3 → 1: ratio, ms/MB | Journal level 3 → 1: ratio, ms/MB |
|---|---|---|
| cc | 0.339 → 0.302, 2.33 → 1.51 | 0.349 → 0.311, 2.45 → 1.46 |
| codex | 0.341 → 0.304, 2.37 → 1.51 | 0.350 → 0.312, 2.49 → 1.48 |
| image | 0.657 → 0.650, 1.34 → 0.95 | 0.651 → 0.646, 1.11 → 0.87 |
| prod | 0.507 → 0.502, 2.27 → 0.71 | 0.519 → 0.502, 3.08 → 0.50 |

Level 1 is smaller and faster on every corpus. Negative levels are faster
again but lose the entropy stage: 0.54 on cc and no compression at all on
the prod text. A 4 KiB prefix saves 5–10 % of literal time at the same
ratio, but the inner decodes with a 16 KiB prefix, so the prefix stays.

The measurement compressed each body as the two sites do: literals of up
to 16,383 bytes, each with the preceding 16 KiB as `ref_prefix` and kept raw
when not smaller, and 1 MiB records with `zstd::bulk::compress`. It took the
mean of three passes.

**Cost.** None measured. The data are synthetic, and real request bodies may
rank the levels differently.

## 7 · Readers of large uploads, by tenant

**What.** The inner runs each rebuild on one of 32 readers, and a large
upload holds its reader from OPEN to END, for its whole WAN transfer. The
readers of large uploads follow the share rule of §3 with a budget of 28
readers, with one difference: the tenants counted are those holding such a
reader, counting itself and one more. A tenant alone holds at most 14, two
tenants at most 9 each, three at most 7. Small uploads and BASE queries,
which hold a reader for about one round trip, take any free reader; the
four readers outside the budget are always theirs. An upload refused a
reader gets `inner_readers`, as before.

**Why.** Without a share, one tenant's 32 concurrent large uploads held
every reader, and every other tenant's requests, small ones included, got
`inner_readers` (at 100 Mbit/s the outer admits that
many). §3 counts tenants that wait at the initial window, so a newcomer is
in the share before it holds anything. An upload cannot wait for a reader
the same way: its unread relay body would hold the relay connection's h2
window, the holders' bodies could no longer arrive, and no reader would be
freed. So a refused upload ends at once, and the rule leaves room for one
tenant that holds none instead. A newcomer always finds readers, and a
tenant above its share gets none back as its uploads end.

**Cost.** A tenant alone has 14 concurrent large uploads at the inner
instead of 32; the 15th gets `inner_readers`, which the relay reports as
full. On a 30 Mbit/s link the outer admits 11–19 of one tenant's large
uploads, so the 15th to 19th can be refused where they were not. When
tenants arrive faster than earlier ones' uploads end, those holdings exceed
the new shares until they end; meanwhile a newcomer's large upload can find
the 28 readers busy (14 + 9 + 5 for three tenants arriving in turn), while
small requests keep the other four.

## 8 · Streamed upload encoding

**What.** The relay encodes a large upload's body one block at a time
while h2 sends it, instead of the whole body before the first byte. Each
block takes its own credit from the relay's `encoded` pool and returns it
once h2 has written it, so an upload holds only the blocks in flight: one
batch not yet handed to h2 (at most the outer's 256 KiB stream window plus
one block) and h2's 32 KiB send buffer plus one block. Holdings in the pool follow the share rule of §3, counting tenants
that hold credit or wait for it; a block that finds no credit waits, which
is safe because holders release credit as h2 writes, whatever the waiter
does. A tenant that holds nothing takes a block whenever the pool has room,
so with more tenants than blocks fit in the pool, where a share is smaller
than a block, uploads still move; a waiter that leaves wakes the others.
A small upload (at most 64 KiB encoded) still encodes at once and
takes its whole bound up front, refused with `relay_encoded` beyond its
share. The relay's `metadata` pool, which every attempt holds until
release (its head, source handle, checkpoints and parts), follows the same rule:
an attempt beyond its tenant's share is refused with `relay_metadata`
(at 64 MiB of relay memory one tenant's large uploads used to take
the whole pool). Literal compression uses one zstd context per thread, reused across
literals and requests (`compress_using_dict` with the preceding output as
raw-content dictionary; a prefix that starts with the dictionary magic
number still takes a scoped context in raw prefix mode, as the inner's
decoder does). The output bytes are unchanged.

The relay-hop OPEN's two prefix fields become upper bounds: the encoded
bytes after OPEN and the frames whose stream id may widen when the outer
remaps it. After RESERVE the relay sends the RESERVE bound less the OPEN
frame, computed for the widest id, and zero frames. The outer never
credits a narrower id, accepts END before the bound is used up and
releases the rest with the job.

**Why.** Encoded credit used to be taken for the whole body at ADMIT and
held until the last block was written. On a slow link one 100 MB upload
held the pool (13/128 of the relay's memory, about 104 MiB at 1 GiB) for
the whole transfer, so other tenants' large uploads got `relay_encoded`
for about 30 s at 30 Mbit/s. A body larger than the pool could
never be sent at all.

**Request source.** The embedding application supplies a stable, re-readable
`relay::Source` in `Attempt.body` and owns its storage. The relay borrows
`Bytes` and `Vec<Bytes>` directly, including their existing literal boundaries.
The standalone HTTP proxy still pays for its incoming buffers out of
`inbound`. A file-backed source needs no body-sized allocation. The entire
request must be available before OPEN. There is no overlap with client upload.

1. Scan from offset zero on a blocking worker. Compute the whole digest,
   checkpoints and parts in one pass. For positional reads keep a full
   BLAKE3 prefix digest per 64 KiB window, including the last partial one.
   Only the usual short checkpoints travel in OPEN.
2. Read again from zero for encoding, including COPY ranges. Verify each
   window before using any byte of it. Short reads, errors and changed
   bytes fail with `relay_source` and suppress END. The inner still checks
   the final digest before releasing the last byte. A MISS starts a fresh
   literal pass from zero. READY or HEADERS ends the resend window.

**Memory.** Each positional scan takes at most 64 KiB of source data.
Each encoder takes at most 96 KiB (one window, a straddling 16 KiB literal
and its 16 KiB prefix). Both are charged to `work` before allocation.
A cancelled job keeps its own credits and source handle until it exits,
even if a resend has started. At most three encoders can overlap on one
attempt (initial plan, BASE replan and MISS resend), so source buffers
total at most 288 KiB even with blocked reads on retired streams.
The scan's full prefix digests move from
`work` to `metadata` at 32 bytes per window, at most 128 KiB. The caller's
scatter table is never cloned. The encoder's existing work allowance
(256 KiB for literals, four times the OPEN header and two blocks) and
the per-block `encoded` charges are separate.

`relay::largest_body(memory_bytes)` bounds admission by the worst scan
and metadata for one request on an idle node. It includes a 64 KiB head,
128 header fields, both kinds of checkpoints and up to 65,536 parts.
On a 64 MiB node this guarantees 865,119 bytes for arbitrary input.
At 160 MiB it reaches the wire maximum of 256 MiB. A body with fewer
parts can fit even on a smaller node (see `tests/source.rs`).
An embedding application can use the guarantee to cap its own limit.

**Cost.** The outer accounts a large upload by its bound until END, so
`pending_bytes` and the deadline rule (§2) count a few percent more than
the bytes sent. A block waiting for credit delays only its own upload.
The h2 writer still encodes in-memory bodies inline. Positional sources
pay for another read and hash pass. The writer awaits one blocking job
per batch, with no read-ahead queue: the job encodes blocks in order,
each taking its credit without waiting, until 256 KiB hold credit, END is
out or a block finds none. The writer hands every credited block to h2
before it waits for the next block's credit, since only their writes
return it (it used to switch threads for every block).

Run `python3 -B bench/source.py` under the load lock to sample relay RSS
every 10 ms during a verified 100 MB file upload over a 30 Mbit/s netlab
link. The test allows 1,280 KiB above the warmed process, covering the
96 KiB source window, 512 KiB metadata pool, 320 KiB in flight, and
352 KiB of encoder and OPEN staging for this request. RSS includes
allocator and runtime effects. Pool limits apply to live charges.

## 9 · The journal keeps the relay's literal frames

**What.** Store format NR2. A DATA record is still cut at 1 MiB of
plaintext and covered by one CRC, but it is now a sequence of literal
payloads, each with a little-endian u16 length (bit 15 marks a raw run).
The worker appends a relay `LIT_ZSTD` frame as it arrived when the frame's
whole 16 KiB wire prefix is literal bytes already in the same record. It
compresses again, at level 1 against the record's own last ≤ 16 KiB, only
where that does not hold: the frame a 1 MiB cut splits, the frame after
it (a literal is at most 16,383 bytes and its prefix 16,384, so its prefix
reaches into the previous record), a literal after COPY, and COPY bytes
materialised near the span limit. `LIT_RAW` stays raw. A reader decodes
a record alone, front to back, each payload with the last ≤ 16 KiB it has
decoded as prefix, with the function the wire uses (`upload::decompress`).
Compaction and relocation have only plaintext and compress it in 16 KiB
pieces the same way. Verification does not change: the last-byte gate
checks length and BLAKE3 on plaintext, and only a verified upload
publishes. A record that does not decode is a read error, like a bad CRC.

The magics of every log record, the volume and the checkpoints change
from NR1 to NR2. A new inner that finds an NR1 volume record or a log
whose first record is NR1 invalidates the store before announcing its
UUID; an NR1 record later in a tail invalidates and fails recovery, so the
next generation starts empty. An NR1 binary refuses an NR2 store
(operations.md, Upgrade).

**Why.** The worker spent about half of a cold upload's CPU on
re-compressing the literals the relay had just compressed (1.9 ms/MB of
3.6 ms/MB on the previous format). Measured with `bench/profile/profile.py`, three ABABAB pairs
on one load slot against 6b7b182b, worker ms/MB:

| Shape | Before | After |
|---|---|---|
| upload (cold 32 MiB) | 3.45 / 3.14 / 3.11 | 1.52 / 1.73 / 1.74 |
| hits (mostly COPY) | 1.60 / 1.44 / 1.43 | 1.49 / 1.36 / 1.51 |

With `--perf`, the worker samples under `narrows::store`, zstd compression
or `pwrite` went from 1.45 to 0.28 ms/MB on upload and stayed at
0.64–0.67 ms/MB on hits, where literals follow COPY and are compressed
again as before. The other roles did not change beyond the spread.

**Cost.** Disk: `just bench quick` writes 1.0 % fewer journal bytes
(4,109,647 → 4,068,961); a record of highly repetitive bytes is larger,
because each 16 KiB piece carries its own frame (131,073 `x`: 26 → 164
bytes). A literal after COPY is compressed on its own against at most
16 KiB, not inside a 1 MiB frame, which costs a little more CPU per byte
on hits (the zstd share of the worker rose within the spread). A record
may be up to `data::bound` (raw + 4 × raw / 256 + 2 bytes) on disk. The
writer holds one encoded record and, for based requests, a 16 KiB
plaintext tail, no longer the plaintext record, inside `REBUILD`. An
upgrade starts with an empty store.
