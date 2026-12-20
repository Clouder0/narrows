"""Observe v1 h2 DATA on both hops in a separate, untimed replay."""

import asyncio
import ssl
import struct
from collections import Counter, defaultdict
from compression import zstd
from contextlib import asynccontextmanager
from itertools import groupby
from pathlib import Path

from corpus import TOKENS

HELLO, OPEN, BODY, END, READY, MISS, BASE, STORED = range(1, 9)
# HELLO starts with the format fingerprint that the golden vectors pin.
FORMAT = bytes.fromhex((Path(__file__).parent.parent / "tests/vectors/format.hex").read_text())
EVENT, CLOSE, HEADERS, LOAD, DELTAS, RESERVE, ADMIT, STALL, GRANT = 10, 11, 13, 14, 15, 16, 17, 18, 19


def require(ok, message):
    if not ok:
        raise ValueError(message)


def tls(root, server):
    purpose = ssl.Purpose.CLIENT_AUTH if server else ssl.Purpose.SERVER_AUTH
    context = ssl.create_default_context(purpose, cafile=root / "ca.pem")
    context.load_cert_chain(root / "node.pem", root / "node.key")
    context.verify_mode = ssl.CERT_REQUIRED
    context.set_alpn_protocols(["h2"])
    return context


class Pacer:
    """One serialization clock per direction across both WAN connections."""

    end = 0

    def due(self, size):
        self.end = max(self.end, asyncio.get_running_loop().time()) + size / 3_750_000
        return self.end + 0.025


async def pump(reader, writer, capture, pacer):
    async def forward():
        while True:
            due, block = await queue.get()
            await asyncio.sleep(max(0, due - asyncio.get_running_loop().time()))
            writer.write(block)
            await writer.drain()

    queue = asyncio.Queue(64)
    async with asyncio.TaskGroup() as tasks:
        if pacer:
            sender = tasks.create_task(forward())
        while block := await reader.read(16384):
            if capture is not None:
                capture.extend(block)
            if pacer:
                await queue.put((pacer.due(len(block)), block))
            else:
                writer.write(block)
                await writer.drain()
        if pacer:
            sender.cancel()


@asynccontextmanager
async def tap(port, streams, certs=None, paced=False, host="127.0.0.1"):
    tasks = set()
    errors = []
    up, down = (Pacer(), Pacer()) if paced else (None, None)

    async def bridge(reader, writer):
        # Both TCP clients dial outer. Only the relay is also an h2 client.
        tasks.add(asyncio.current_task())
        back = None
        try:
            other, back = await asyncio.open_connection(
                host, port, ssl=tls(certs, False) if certs else None
            )
            upload, download = (bytearray(), bytearray()) if streams is not None else (None, None)
            if streams is not None:
                streams.append((upload, download))
            async with asyncio.TaskGroup() as pair:
                if certs:
                    pair.create_task(pump(reader, back, upload, up))
                    pair.create_task(pump(other, writer, download, down))
                else:
                    pair.create_task(pump(reader, back, download, down))
                    pair.create_task(pump(other, writer, upload, up))
        except (OSError, ExceptionGroup) as error:
            errors.append(error)
        finally:
            writer.close()
            if back is not None:
                back.close()

    async with await asyncio.start_server(
        bridge, host, 0, ssl=tls(certs, True) if certs else None
    ) as server:
        try:
            yield server.sockets[0].getsockname()[1]
            if errors:
                raise errors[0]
        finally:
            for task in tasks:
                task.cancel()
            await asyncio.gather(*tasks, return_exceptions=True)


def h2(data, client):
    # A link frame can span DATA frames. Reassemble each HTTP stream separately.
    preface = b"PRI * HTTP/2.0\r\n\r\nSM\r\n\r\n" if client else b""
    require(data.startswith(preface), "missing h2 preface")
    offset = len(preface)
    streams = defaultdict(bytearray)
    while offset < len(data):
        length = int.from_bytes(data[offset : offset + 3])
        kind, flags, stream = struct.unpack_from(">BBI", data, offset + 3)
        offset += 9
        require(offset + length <= len(data), "short h2 frame")
        if kind == 0 and length:
            require(not flags & 8, "unexpected padded DATA")
            streams[stream].extend(data[offset : offset + length])
        offset += length
    return streams.values()


def number(data, offset):
    n = 0
    for shift in range(0, 70, 7):
        b = data[offset]
        offset += 1
        n |= (b & 127) << shift
        if b < 128:
            return n, offset
    raise ValueError("bad varint")


def varint(n):
    return bytes([n]) if n < 128 else bytes([128 | (n & 127)]) + varint(n >> 7)


def frames(data):
    pos = 0
    while pos < len(data):
        tag = data[pos]
        stream, start = number(data, pos + 1)
        size, start = number(data, start)
        end = start + size
        require(end <= len(data), "short link frame")
        yield tag, stream, bytes(data[start:end]), end - pos
        pos = end


def request(data):
    # OPEN after the relay-only length/count pair (src/wire.rs): tenant,
    # attempt id, then the session flag.
    pos = 17 + 8 * data[16]
    for _ in range(3):
        n, pos = number(data, pos)
        pos += n
    size, pos = number(data, pos)
    digest = data[pos : pos + 32]
    base = data[pos + 32]
    pos += 33 + (32 if base >= 2 else 0)
    # The body size fixes the checkpoint count (dedup::point_count).
    pos += 8 * ((size >= 4096) + (size >= 16384) + size // 65536)
    headers = []
    while pos < len(data):
        n, pos = number(data, pos)
        headers.append(data[pos : pos + n])
        pos += n
    key = dict(zip(headers[::2], headers[1::2], strict=True))[b"x-bench"].decode()
    return key, size, digest, base


def unpack(payload, count):
    pos = stream = 0
    ids = []
    for _ in range(count):
        gap, pos = number(payload, pos)
        stream += gap
        ids.append(stream)
    start = pos + count
    for stream, length in zip(ids, payload[pos:start], strict=True):
        yield stream, payload[start : start + length]
        start += length
    require(start == len(payload), "bad DELTAS length")


def packed(stream, records):
    # Preserve captured EVENTs and DELTAS values. Remove time-dependent
    # multiplexing by joining adjacent runs on the same logical stream.
    out = bytearray()
    for tag, group in groupby(records, lambda r: r[0]):
        values = [v for _, v in group]
        if tag == EVENT:
            for value in values:
                out.extend(bytes([EVENT]) + varint(stream) + varint(len(value)) + value)
        else:
            ids = varint(stream) + bytes(len(values) - 1)
            body = ids + bytes(map(len, values)) + b"".join(values)
            out.extend(bytes([DELTAS]) + varint(len(values)) + varint(len(body)) + body)
    return out


def compressed(blocks, level):
    opts = {
        zstd.CompressionParameter.compression_level: level,
        zstd.CompressionParameter.window_log: 20,
    }
    encoder = zstd.ZstdCompressor(options=opts)
    return sum(len(encoder.compress(b)) + len(encoder.flush(encoder.FLUSH_BLOCK)) for b in blocks)


def verify_events(records, sse):
    # All generated events are small. Fail closed if our column decoder
    # loses/reassigns data, even when the real endpoints decode correctly.
    lines = sse.split(b"\n\n")[:-1]
    require(len(records) == len(lines), "event count differs")
    for seq, ((tag, value), line) in enumerate(zip(records, lines, strict=True)):
        if tag == EVENT:
            number_seen, start = number(value, 0)
            require(number_seen == seq, "event sequence")
            kind = value[start]
            value = value[start + 1 :]
            if kind in (0, 1):
                require(value == line + b"\n\n", "raw event mismatch")
                continue
            require(kind == 2, "unknown IR record")
        require(value and b'"' + value + b'"' in line, "delta mismatch")


def measure(streams, baseline, cases, relay):
    counts = Counter(hits=0, base=0, miss=0, full_resends=0, delta_tokens=0)
    received = set()
    live = -baseline
    for up, down in streams:
        opened = {}
        probes = set()
        copies = set()
        for body in h2(up, True):
            for tag, sid, data, n in frames(body):
                if tag == HELLO:
                    require(data[:8] == FORMAT, "unexpected wire format")
                    continue
                require(tag in (OPEN, RESERVE, BODY, END), "unexpected upload")
                if tag == OPEN:
                    info = request(data[8:] if relay else data)
                    if info[0] == "probe":
                        probes.add(sid)
                    else:
                        opened[sid] = info
                if sid in probes:
                    continue
                if tag == BODY and data[0] == 1:
                    copies.add(sid)
                counts["up_bytes"] += n
        (stream,) = h2(down, False)
        live += len(stream)
        records = defaultdict(list)
        replies = defaultdict(dict)
        if not relay:
            # The WAN downlink's HELLO precedes its zstd stream.
            tag, _, data, n = next(frames(stream))
            require(tag == HELLO and data[:8] == FORMAT, "unexpected WAN HELLO")
            stream = stream[n:]
        for tag, sid, data, _ in frames(zstd.ZstdDecompressor().decompress(stream)):
            if tag in (LOAD, HELLO, STALL, GRANT) or (tag != DELTAS and sid in probes):
                continue
            if tag == DELTAS:
                for i, value in unpack(data, sid):
                    records[i].append((tag, value))
                    counts["delta_tokens"] += 1
            elif tag == EVENT:
                records[sid].append((tag, data))
            else:
                require(
                    tag in (BASE, MISS, READY, STORED, HEADERS, CLOSE, ADMIT)
                    and tag not in replies[sid],
                    "unexpected reply",
                )
                replies[sid][tag] = data
        require(opened.keys() == replies.keys(), "missing reply")
        batches = {}
        misses = set()
        require(records.keys() <= opened.keys(), "unknown event stream")
        for sid, (key, size, digest, base) in sorted(opened.items()):
            case = cases[key]
            require(size == len(case.body), "wrong OPEN length")
            reply = replies[sid]
            if BASE in reply:
                counts["base"] += 1
                continue
            if MISS in reply:
                counts["miss"] += 1
                misses.add(key)
                continue
            if key in misses:
                require(base == 0 and sid not in copies, "MISS without full resend")
                counts["full_resends"] += 1
                misses.remove(key)
            require(
                READY in reply
                and HEADERS in reply
                and reply[CLOSE] == b"\0"
                and reply[STORED] == digest,
                "incomplete or unstored request",
            )
            require(key not in received, "duplicate reply")
            received.add(key)
            counts["hits"] += int(sid in copies)
            sse = b"".join(case.bursts)
            verify_events(records[sid], sse)
            batches[key] = (records[sid], sse)
        require(not misses, "lost full resend")
        # Fixed order and ids per connection. Both arms share flush boundaries.
        order = sorted(batches)
        level = 5 if relay else 3
        counts["ir_bytes"] += compressed(
            (packed(i, batches[k][0]) for i, k in enumerate(order, 1)), level
        )
        counts["plain_bytes"] += compressed((batches[k][1] for k in order), level)
    require(received == cases.keys() and live > 0, "missing wire data")
    tokens = TOKENS * len(cases)
    counts["up_B_req"] = counts["up_bytes"] / len(cases)
    counts["ir_B_tok"] = counts["ir_bytes"] / tokens
    counts["plain_B_tok"] = counts["plain_bytes"] / tokens
    return dict(counts), live / tokens
