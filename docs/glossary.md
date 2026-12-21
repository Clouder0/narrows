[中文](zh-CN/glossary.md)

# Narrows vocabulary

A **relay** sends an HTTP request through an **outer** and an **inner** to an
**upstream**. The request travels on the **uplink**. The response travels on
the **downlink**. These directions describe the data, regardless of which
side opened the TCP connection.

## Roles and connections

| Term | Meaning |
| --- | --- |
| relay | Embedded client or standalone HTTP proxy. Chooses a base, encodes uploads and reconstructs responses. |
| outer | Admits uploads, schedules both WAN lanes, maps stream IDs and recompresses responses per relay. It has no store. |
| inner | Dials the outer, reconstructs requests from its store and sends them to the upstream. |
| upstream | HTTP service that processes a complete request. Its scheme and authority form the target. |
| relay hop | One mTLS h2 connection between a relay and the outer. Carries a control stream and upload streams. |
| WAN hop | The pair of connections between the outer and inner. Uses mTLS or runs inside an authenticated encrypted tunnel. |
| lane | One WAN connection with one bidirectional h2 stream. Small uploads use lane 0 and large ones lane 1; while one lane is down, both use the other. An admitted upload stays on its lane. |
| worker | The inner's child process. Owns the store and upstream connections. The inner parent owns the lanes. |
| bridge | The part of the inner parent that connects the lanes to the worker. |
| reader | A worker slot for rebuilding one upload from the store, 32 per worker. A large upload holds its reader for its whole WAN transfer. |
| generation | One worker lifetime. During handover a draining generation can finish responses while the next takes new uploads. |
| tenant | Isolation key for base lookup and unit of scheduling fairness. A program that embeds the relay must assign it by a consistent rule; the standalone relay derives it from request headers ([Tenants](configuration.md#tenants)). |
| session | Optional opaque OPEN field. Base selection uses content within a tenant, independently of session. |
| attempt | One call to the relay; for the standalone relay, one HTTP request. A BASE reply or MISS can cause another upload within that attempt. |
| producer | The task that yields an attempt's upload frames to h2. After a cancellation it can outlive the caller while it finishes a bounded tail (see CANCEL). |
| stream | A logical exchange identified by a hop-local ID; not an h2 stream. Several streams can share one lane. |

## Request data

| Term | Meaning |
| --- | --- |
| part | A span of exact request bytes. Its fingerprint and length are a match candidate. |
| prefix checkpoint | A hash of the request prefix at a defined byte count. Used to find the longest matching prefix. |
| base | A previously verified body used for reconstruction. Its name is its BLAKE3 digest. |
| hint | Relay metadata about a possible base. It contains no body bytes and may be stale. |
| volume | One inner store identity. A new volume ID invalidates the relay's hints. |
| version | A journal record describing a stored body and the spans that supply its bytes. |
| store checkpoint | A durable snapshot of the journal index and segment positions used during recovery. |
| COPY | BODY operation that reads a byte range from the named base. |
| LIT | BODY operation that supplies new bytes, raw or compressed using a prefix of this request. |
| last-byte gate | For a nonempty body, withhold the final byte until END, length and digest all agree. Verify an empty request before forwarding it. |

## Protocol outcomes

| Term | Meaning |
| --- | --- |
| HELLO | Establish the wire format fingerprint and peer role, plus volume identity where applicable. |
| RESERVE / ADMIT | Ask for large-upload capacity and receive the outer's grant before encoding. |
| OPEN / BODY / END | Describe a request, supply reconstruction operations and terminate the upload. An OPEN can also ask for a base. |
| BASE | The inner suggests a base and its parts, or reports none. The relay replans once. |
| MISS | Reconstruction failed. The relay can resend once using only LIT. |
| FULL | Capacity refusal. The outer sends REFUSED, with the reason, on the relay hop. The inner reports FULL, or RECOVERING while its worker starts or hands over, in a WAN CLOSE. The standalone relay returns HTTP 503. |
| GRANT | The inner widens or refills an upload's window, so the outer may send more of that upload. |
| READY / STORED | READY ends the resend window, as does HEADERS: after it the relay no longer resends the body. STORED separately reports a saved name or no new base. |
| HEADERS / EVENT / CLOSE | Response status and headers, numbered response records, then terminal status. |
| IR | Lossless response representation for SSE and raw bytes. DELTAS packs runs of short delta records on the downlink. |
| LOAD / STALL | LOAD reports inner pressure. STALL tells relays that pending uploads have stopped making progress across the WAN. |
| CANCEL | Stop work for a stream. If little of the upload is left (`cancel_bytes`, `cancel_ms`), the outer can still send it so the inner stores the body. |
