"""Seeded, synthetic tool-use transcripts and matching HTTP event streams."""

import base64
import itertools
import json
import random
import struct
import zlib
from dataclasses import dataclass

# Shape targets from badjack docs/research/origin-link-2.md §0 and §1.
# Mean request KiB and new KiB/turn. Use the smaller CC image cohort.
SHAPES = {"cc": (471, 7), "codex": (1437, 27.6), "image": (1103, 43)}
PATHS = {"messages": "/v1/messages", "responses": "/v1/responses", "chat": "/v1/chat/completions"}
TURNS = 32
TOKENS = 512  # Synthetic units, one four-character text delta each.
BURST = 128
INTERVAL = 0.004


def encode(obj):
    return json.dumps(obj, separators=(",", ":")).encode()


def code(rng, size):
    # Fixed-width source lines with varying names, offsets and constants.
    return "".join(
        f"let v{rng.randbytes(4).hex()} = table[{rng.randrange(10000):04}] + 0x{rng.randbytes(6).hex()};\n"
        for _ in range(size // 40 + 1)
    )[:size]


def png(rng, width):
    # Generate RGB noise so repeated screenshots are expensive cold.
    def chunk(tag, data):
        return struct.pack(">I", len(data)) + tag + data + struct.pack(">I", zlib.crc32(tag + data))

    pixels = b"".join(b"\0" + rng.randbytes(width * 3) for _ in range(width))
    image = (
        b"\x89PNG\r\n\x1a\n"
        + chunk(b"IHDR", struct.pack(">IIBBBBB", width, width, 8, 2, 0, 0, 0))
        + chunk(b"IDAT", zlib.compress(pixels, 0))
        + chunk(b"IEND", b"")
    )
    return base64.b64encode(image).decode()


def events(protocol, key, answer):
    def event(tag, **fields):
        return b"event: " + tag.encode() + b"\ndata: " + encode(dict(type=tag, **fields)) + b"\n\n"

    def chat(delta, finish=None):
        obj = dict(
            id=key,
            object="chat.completion.chunk",
            model="bench",
            choices=[dict(index=0, delta=delta, finish_reason=finish)],
        )
        return b"data: " + encode(obj) + b"\n\n"

    if protocol == "messages":
        yield event(
            "message_start", message=dict(id=key, type="message", role="assistant", content=[])
        )
        yield event("content_block_start", index=0, content_block=dict(type="text", text=""))
    elif protocol == "responses":
        yield event(
            "response.created", sequence_number=0, response=dict(id=key, status="in_progress")
        )
    else:
        yield chat(dict(role="assistant"))
    for i in range(TOKENS):
        text = answer[4 * i : 4 * i + 4]
        if protocol == "messages":
            yield event("content_block_delta", index=0, delta=dict(type="text_delta", text=text))
        elif protocol == "responses":
            yield event(
                "response.output_text.delta",
                sequence_number=i + 1,
                item_id=key,
                output_index=0,
                content_index=0,
                delta=text,
            )
        else:
            yield chat(dict(content=text))
    if protocol == "messages":
        yield event("content_block_stop", index=0)
        yield event(
            "message_delta", delta=dict(stop_reason="end_turn"), usage=dict(output_tokens=TOKENS)
        )
        yield event("message_stop")
    elif protocol == "responses":
        yield event(
            "response.completed",
            sequence_number=TOKENS + 1,
            response=dict(id=key, status="completed", usage=dict(output_tokens=TOKENS)),
        )
    else:
        yield chat({}, "stop")
        yield b"data: [DONE]\n\n"


@dataclass(frozen=True)
class Case:
    key: str
    session: str
    path: str
    body: bytes
    bursts: tuple[bytes, ...]


def session(seed, relay, shape, *, matched=False):
    # Protocol comparisons share text. Mixed traffic never reuses answers.
    name = f"{relay}-{shape}"
    rng = random.Random(f"{seed}/{name}")
    protocol = {"cc": "messages", "image": "messages", "codex": "responses", "chat": "chat"}[shape]
    mean, growth = SHAPES["cc" if shape == "chat" else shape]
    initial = int(1024 * (mean - growth * (TURNS - 1) / 2))
    source = dict(type="string")
    schema = dict(type="object", properties=dict(path=source))
    history = []
    function = dict(name="read", parameters=schema)
    request = dict(model="bench", stream=True)
    if protocol == "responses":
        request.update(input=history, tools=[dict(type="function", **function)])
    elif protocol == "messages":
        request.update(
            messages=history, max_tokens=2048, tools=[dict(name="read", input_schema=schema)]
        )
    else:
        request.update(messages=history, tools=[dict(type="function", function=function)])
    image = png(rng, 256) if shape == "image" else ""
    prompt = "Review this module.\n" + code(rng, initial - len(image))
    content = prompt
    if image:
        content = [
            dict(type="text", text=prompt),
            dict(type="image", source=dict(type="base64", media_type="image/png", data=image)),
        ]
    history.append(dict(role="user", content=content))
    for turn in range(TURNS):
        key = f"{name}-{turn:03}"
        text_seed = relay if matched else name
        answer = code(random.Random(f"{seed}/{text_seed}/{turn}"), 4 * TOKENS)
        pieces = list(events(protocol, key, answer))
        front = 2 if protocol == "messages" else 1
        cuts = [0] + [front + i for i in range(BURST, TOKENS, BURST)] + [len(pieces)]
        bursts = tuple(b"".join(pieces[a:b]) for a, b in itertools.pairwise(cuts))
        yield Case(key, name, PATHS[protocol], encode(request), bursts)

        # A synthetic read call and its result grow the subsequent context.
        args = dict(path=f"src/mod_{turn}.rs")
        output = code(rng, int((7 if image else growth) * 1024) - len(answer) - 240)
        if image:
            output = [
                dict(type="text", text=output),
                dict(
                    type="image",
                    source=dict(type="base64", media_type="image/png", data=png(rng, 95)),
                ),
            ]
        if protocol == "messages":
            history.extend(
                [
                    dict(
                        role="assistant",
                        content=[
                            dict(type="text", text=answer),
                            dict(type="tool_use", id=key, name="read", input=args),
                        ],
                    ),
                    dict(
                        role="user",
                        content=[dict(type="tool_result", tool_use_id=key, content=output)],
                    ),
                ]
            )
        elif protocol == "responses":
            history.extend(
                [
                    dict(role="assistant", content=answer),
                    dict(
                        type="function_call",
                        call_id=key,
                        name="read",
                        arguments=encode(args).decode(),
                    ),
                    dict(type="function_call_output", call_id=key, output=output),
                ]
            )
        else:
            call = dict(
                type="function", id=key, function=dict(name="read", arguments=encode(args).decode())
            )
            history.extend(
                [
                    dict(role="assistant", content=answer, tool_calls=[call]),
                    dict(role="tool", tool_call_id=key, content=output),
                ]
            )
