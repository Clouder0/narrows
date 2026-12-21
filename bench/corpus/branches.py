"""A second, small conversation graph. A batch is one concurrency barrier."""

import random

from corpus import Case, TOKENS, code, encode, events


def branches(seed):
    rng = random.Random(f"branches/{seed}")
    system = "Review the attached modules.\n" + code(rng, 64 << 10)
    files = [f"file{i}.rs\n" + code(rng, 64 << 10) for i in range(4)]
    work = [code(rng, 48 << 10) for _ in range(6)]

    def turn(key, session, history):
        messages = [
            dict(
                role="user",
                content=[dict(type="text", text=s) for s in files]
                + [dict(type="text", text=f"Review {session}")],
            )
        ]
        for text in history:
            messages.extend(
                [
                    dict(role="assistant", content="Reading the next file."),
                    dict(role="user", content=text),
                ]
            )
        body = encode(
            dict(model="bench", stream=True, system=system, messages=messages, max_tokens=2048)
        )
        parts = list(events("messages", key, code(rng, 4 * TOKENS)))
        cuts = [0, 130, 258, 386, len(parts)]
        return Case(
            key,
            session,
            "/v1/messages",
            body,
            tuple(b"".join(parts[a:b]) for a, b in zip(cuts, cuts[1:])),
        )

    a, b, c, d, e, f = work
    # The restart is between phases. No call repeats a body exactly.
    return [
        [
            [turn("seed", "a", [])],
            [turn("shared-b", "b", [])],
            [turn("shared-c", "c", [])],
            [turn("trunk", "a", [a])],
            [turn("left", "a", [a, b, c])],
            [turn("right", "a", [a, d])],
            [turn("left-again", "a", [a, b, c, e])],
            [turn("compact", "a", [a, d, "Summary of the other branch."])],
            [turn("parallel-1", "b", [b]), turn("parallel-2", "b", [d])],
        ],
        [
            [turn("restart", "a", [a, d, "Summary of the other branch.", e])],
            [turn("continue", "a", [a, d, "Summary of the other branch.", e, f])],
            [turn("resume-b", "b", [b, c])],
            [turn("resume-c", "c", [f])],
            [turn("parallel-3", "c", [f, a]), turn("parallel-4", "c", [f, b])],
            [turn("new", "d", [])],
            [turn("extend", "d", [a])],
        ],
    ]
