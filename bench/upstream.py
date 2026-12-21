"""Private HTTP/1.1 fixture. Only a verified request gets an SSE response."""

import asyncio
import hashlib
import json
import os
import ssl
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
        if headers.get(b"transfer-encoding") == b"chunked":
            parts = []
            while n := int(await reader.readline(), 16):
                parts.append(await reader.readexactly(n))
                if await reader.readexactly(2) != b"\r\n":
                    raise ValueError("bad chunk")
            body = b"".join(parts)
        else:
            body = await reader.readexactly(int(headers.get(b"content-length", b"0")))
        if audit and method == "GET" and path != "/ready":
            payload = b'{"object":"list","data":[{"id":"bench","object":"model"}]}'
            writer.write(
                b"HTTP/1.1 200 OK\r\nContent-Type: application/json\r\nConnection: close\r\nContent-Length: %d\r\n\r\n"
                % len(payload)
                + payload
            )
            await writer.drain()
            return
        if method == "GET" and path == "/ready":
            chunks = [b"ready"]
        else:
            key = headers.get(b"x-bench", b"").decode()
            actual = hashlib.sha256(body).hexdigest()
            if not key:
                key = by_digest.get(actual, "")
            if (
                key not in cases
                or method != "POST"
                or path != cases[key][0]
                or actual != cases[key][1]
            ):
                if audit:
                    print("INVALID", len(body), actual, file=sys.stderr, flush=True)
                    writer.write(
                        b"HTTP/1.1 422 Unprocessable Content\r\nContent-Length: 0\r\nConnection: close\r\n\r\n"
                    )
                    await writer.drain()
                    return
                raise ValueError("unexpected upstream request")
            if audit:
                print(key, file=sys.stderr, flush=True)
            chunks = cases[key][2]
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
    tls = None
    if os.getenv("BENCH_TLS"):
        tls = ssl.SSLContext(ssl.PROTOCOL_TLS_SERVER)
        tls.load_cert_chain("node.pem", "node.key")
    host = sys.argv[2] if len(sys.argv) > 2 else "127.0.0.1"
    server = await asyncio.start_server(serve, host, 443 if tls else 0, ssl=tls)
    print(server.sockets[0].getsockname()[1], flush=True)
    await server.serve_forever()


if __name__ == "__main__":
    cases = json.loads(Path(sys.argv[1]).read_bytes())
    audit = os.getenv("BENCH_AUDIT")
    by_digest = {item[1]: key for key, item in cases.items()} if audit else {}
    for item in cases.values():
        item[2] = [part.encode() for part in item[2]]
    asyncio.run(main())
