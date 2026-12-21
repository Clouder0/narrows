"""Private HTTP/1.1 fixture. Only a verified request gets an SSE response."""

import asyncio
import hashlib
import json
import sys
from pathlib import Path

from corpus import INTERVAL


async def serve(reader, writer):
    try:
        method, path, _ = (await reader.readline()).decode().split()
        headers = {}
        while (line := await reader.readline()) != b"\r\n":
            name, value = line.split(b":", 1)
            headers[name.lower()] = value.strip()
        body = await reader.readexactly(int(headers.get(b"content-length", b"0")))
        if method == "GET" and path == "/ready":
            chunks = [b"ready"]
        else:
            expected, digest, chunks = cases[headers[b"x-bench"].decode()]
            if method != "POST" or path != expected or hashlib.sha256(body).hexdigest() != digest:
                raise ValueError("unexpected upstream request")
        writer.write(
            b"HTTP/1.1 200 OK\r\nContent-Type: text/event-stream\r\nTransfer-Encoding: chunked\r\nConnection: close\r\n\r\n"
        )
        for i, data in enumerate(chunks):
            if i:
                await asyncio.sleep(INTERVAL)
            writer.write(b"%x\r\n" % len(data) + data + b"\r\n")
            await writer.drain()
        writer.write(b"0\r\n\r\n")
        await writer.drain()
    finally:
        writer.close()


async def main():
    server = await asyncio.start_server(serve, sys.argv[2] if len(sys.argv) > 2 else "127.0.0.1", 0)
    print(server.sockets[0].getsockname()[1], flush=True)
    await server.serve_forever()


if __name__ == "__main__":
    cases = json.loads(Path(sys.argv[1]).read_bytes())
    for item in cases.values():
        item[2] = [part.encode() for part in item[2]]
    asyncio.run(main())
