"""Two HTTP/1.1 proxies for compare.py's fixed fixture only.

The edge compresses POSTs and opens a pool of persistent WAN connections.
The far side expands requests and encodes chunked SSE one burst at a time.
The driver serializes turns within each session, including dictionary updates.
"""

import asyncio
import os
import sys
from compression import zstd

from corpus import SHAPES
from machine import HOST
from wire import require

P = zstd.CompressionParameter
# Covers the previous and current bodies together even on the last Codex turn.
MATCH = {P.compression_level: 3, P.window_log: 22, P.enable_long_distance_matching: 1}


async def request(reader):
    line = await reader.readline()
    headers = {}
    while (field := await reader.readline()) != b"\r\n":
        key, value = field.split(b":", 1)
        headers[key.lower()] = value.strip()
    body = await reader.readexactly(int(headers.pop(b"content-length")))
    return line, headers, body


def post(writer, line, headers, body):
    fields = b"".join(k + b": " + v + b"\r\n" for k, v in headers.items())
    writer.write(line + fields + b"Content-Length: %d\r\n\r\n" % len(body) + body)


async def sse(reader, writer, encode):
    head = await reader.readuntil(b"\r\n\r\n")
    require(head.startswith(b"HTTP/1.1 200 "), "upstream rejected request")
    coding = b"Content-Encoding: zstd\r\n"
    close = b"Connection: close\r\n"
    if encode:
        codec = zstd.ZstdCompressor(level=3)
        head = head.replace(close, coding)
    else:
        codec = zstd.ZstdDecompressor()
        require(coding in head, "missing response coding")
        head = head.replace(coding, close)

    def chunk(data):
        nonlocal head
        if data:
            writer.write(head + b"%x\r\n" % len(data) + data + b"\r\n")
            head = b""

    while size := int(await reader.readline(), 16):
        data = await reader.readexactly(size)
        require(await reader.readexactly(2) == b"\r\n", "bad chunk")
        if encode:
            chunk(codec.compress(data) + codec.flush(codec.FLUSH_BLOCK))
        else:
            chunk(codec.decompress(data))
        await writer.drain()
    require(await reader.readexactly(2) == b"\r\n", "bad trailer")
    if encode:
        chunk(codec.flush())
    else:
        require(codec.eof and not codec.unused_data, "incomplete or extra frame")
    writer.write(b"0\r\n\r\n")
    await writer.drain()


async def proxy(side, arm, remote, port):
    previous = {}
    pool = asyncio.Queue()

    def prefix(key):
        if key in previous:
            return zstd.ZstdDict(previous[key], is_raw=True).as_prefix

    async def edge(reader, writer):
        try:
            line, headers, body = await request(reader)
            headers.pop(b"connection")
            key = headers[b"x-session"]
            base = prefix(key)
            if base:
                data = zstd.compress(body, options=MATCH, zstd_dict=base)
                headers[b"content-encoding"] = b"dcz"
            else:
                data = zstd.compress(body, level=3)
                headers[b"content-encoding"] = b"zstd"
            if arm == "dictionary":
                previous[key] = body
            incoming, outgoing = pool.get_nowait()
            post(outgoing, line, headers, data)
            await sse(incoming, writer, False)
            pool.put_nowait((incoming, outgoing))
        finally:
            writer.close()

    async def far(reader, writer):
        try:
            while not reader.at_eof():
                line, headers, data = await request(reader)
                key = headers[b"x-session"]
                base = prefix(key)
                coding = headers.pop(b"content-encoding")
                require(coding == (b"dcz" if base else b"zstd"), "dictionary mismatch")
                body = zstd.decompress(data, zstd_dict=base)
                if arm == "dictionary":
                    previous[key] = body
                upstream, target = await asyncio.open_connection(HOST, port)
                try:
                    headers[b"connection"] = b"close"
                    post(target, line, headers, body)
                    await sse(upstream, writer, True)
                    print("hit" if base else "plain", file=sys.stderr, flush=True)
                finally:
                    target.close()
        finally:
            writer.close()

    if side == "edge":

        async def connect():
            pool.put_nowait(await asyncio.open_connection(remote, port))

        width = int(os.environ.get("BENCH_POOL", len(SHAPES)))
        await asyncio.gather(*(connect() for _ in range(width)))
        server = await asyncio.start_server(edge, HOST, 0)
    else:
        server = await asyncio.start_server(far, remote, 0)
    print(server.sockets[0].getsockname()[1], flush=True)
    await server.serve_forever()


if __name__ == "__main__":
    asyncio.run(proxy(*sys.argv[1:4], int(sys.argv[4])))
