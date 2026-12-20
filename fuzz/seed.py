"""Write the seed inputs of one fuzz target, taken from the golden vectors."""
import pathlib
import sys

ROOT = pathlib.Path(__file__).resolve().parent.parent
VECTORS = ROOT / "tests" / "vectors"
WIRE = ["relay-control", "relay-uploads", "outer-inner-0", "outer-inner-1",
        "inner-outer-0", "inner-outer-1", "outer-relay"]
SEEDS = {
    "wire": WIRE,
    "inner": ["outer-inner-0", "outer-inner-1"],
    "outer": ["relay-uploads", "inner-outer-0", "inner-outer-1"],
    "store": ["store-written", "store-reclaimed"],
    "hints": ["hints"],
}
UPSTREAM = [
    b"\x85content-type: text/event-stream\nset-cookie: a=1\nset-cookie: b=2\n\n"
    + b"data: {\"choices\":[{\"delta\":{\"content\":\"one\"}}]}\n\n" * 3 + b"data: [DONE]\n\n",
    b"\x07content-type: application/json\n\n{ \"result\": 1.2300 }\n",
]
REQUESTS = [
    b"POST /v1/chat/completions\nhost: api.example.org\nauthorization: Bearer a\n"
    b"x-api-key: b\nx-tenant-key: t\nx-session-id: s\nconnection: keep-alive, x-drop\nx-drop: 1",
    b"GET http://api.example.org:8443/v1/models?a=1\nx-tenant-key: t",
    b"POST /\nauthorization: Bearer a\nauthorization: Bearer b\nte: trailers",
]


def main(target, out):
    out = pathlib.Path(out)
    if target in SEEDS:
        for name in SEEDS[target]:
            text = (VECTORS / f"{name}.hex").read_text().replace("\n", "")
            (out / name).write_bytes(bytes.fromhex(text))
    elif target == "relay":
        # First byte: 0 compresses the frames, 1 feeds a zstd stream as is.
        for name, select in [("outer-relay", b"\0"), ("outer-relay-zstd", b"\1")]:
            text = (VECTORS / f"{name}.hex").read_text().replace("\n", "")
            (out / name).write_bytes(select + bytes.fromhex(text))
    elif target == "config":
        for path in (ROOT / "examples").glob("*.toml"):
            (out / path.stem).write_bytes(path.read_bytes())
    elif target == "upstream":
        for i, seed in enumerate(UPSTREAM):
            (out / f"upstream-{i}").write_bytes(seed)
    elif target == "http":
        for i, request in enumerate(REQUESTS):
            (out / f"request-{i}").write_bytes(request)
    else:
        sys.exit(f"unknown fuzz target {target}")


main(*sys.argv[1:])
