"""Split each role's perf samples into stages: python3 -B bench/profile/stacks.py OUT SHAPE...

Reads OUT/SHAPE.perf.json and OUT/SHAPE.perf.data written by `profile.py
--perf`. A kernel sample is classified by the syscall, fault or scheduler
path on its stack; a user sample by its leaf symbol. Copies, allocation and
runtime helpers count as such even when a library calls them. Prints one
markdown row per role: CPU of the window and the percentage per stage, then
`--top N` leaf symbols if asked.
"""

import collections
import json
import re
import subprocess
import sys

USER = [
    ("zstd compress", r"ZSTD_compress|ZSTD_c|CCtx|ZSTD_flushStream|ZSTD_endStream|HUF_compress|FSE_(build|compress|write|normalize|optimal)|HIST_|ZSTD_(fill|row|Row|btlazy|lazy|doubleFast|fast|insert|update|encode|build|ldm|reset|selectBlock|seqToCodes|entropy|noCompress|rleCompress|getSeqStore|writeFrameHeader|loadDictionaryContent|overflow|window|count|hash)"),
    ("zstd decompress", r"ZSTD_d|ZSTD_decompress|DCtx|HUF_decompress|HUF_d|HUF_read|FSE_d|ZSTD_buildFSETable|ZSTD_execSequence|ZSTD_decode|ZSTD_safecopy|ZSTD_copy|ZSTD_getFrame|ZSTD_wildcopy"),
    ("zstd compress", r"ZSTD_|HUF_|FSE_"),
    ("TLS", r"(?i)aes|gcm|aws_lc|ghash|chacha|poly1305|rustls"),
    ("hashing", r"(?i)blake3|xxh3|xxhash|crc"),
    ("copy/alloc", r"(?i)memcpy|memmove|memset|malloc|free|realloc|calloc|_int_|tcache|__rust_alloc|__rust_dealloc|__rdl_"),
    ("h2/hyper", r"\bh2::|hyper|httparse|http_body|http::"),
    ("runtime", r"tokio::|tokio_util::|mio::|futures_|async_stream|parking_lot|std::sync|pthread_"),
    ("narrows", r"narrows::"),
]
KERNEL = [
    ("kernel net", r"nft_|nf_|conntrack|tcp_|sock_|inet_|ip_|__sys_sendto|__sys_recvfrom|sendmsg|recvmsg|skb|net_|dev_|loopback|napi|unix_|sys_(write|read|writev|readv|sendto|recvfrom)|copy_(to|from)_user|_copy_"),
    ("copy/alloc", r"exc_page_fault|handle_mm_fault|clear_page|clear_highpage|do_anonymous_page|do_mmap|munmap|madvise|mprotect|brk"),
    ("runtime", r"schedule|futex|epoll|try_to_wake_up|ttwu|wake_up|finish_task_switch|enqueue_task|dequeue_task|hrtimer|clock_nanosleep"),
    ("kernel other", r"."),
]
STAGES = ["kernel net", "runtime", "zstd compress", "zstd decompress", "TLS", "h2/hyper", "hashing", "copy/alloc", "narrows", "kernel other", "other"]
USER = [(n, re.compile(p)) for n, p in USER]
KERNEL = [(n, re.compile(p)) for n, p in KERNEL]


def classify(frames):
    if frames[0][1].startswith("[") or "kernel" in frames[0][1]:
        text = " ".join(s for s, d in frames if d.startswith("[") or "kernel" in d)
        return next(n for n, rx in KERNEL if rx.search(text))
    leaf = frames[0][0]
    if frames[0][1].endswith("libc.so.6") and leaf.startswith(("[unknown]", "0x")):
        return "copy/alloc"  # unexported libc memmove/malloc variants
    return next((n for n, rx in USER if rx.search(leaf)), "other")


def samples(path):
    perf = subprocess.Popen(
        ["perf", "script", "-i", path, "-F", "pid,ip,sym,dso"],
        stdout=subprocess.PIPE, stderr=subprocess.DEVNULL, text=True, errors="replace",
    )
    pid, frames = None, []
    for line in perf.stdout:
        line = line.rstrip("\n")
        if re.fullmatch(r"\s*\d+\s*", line):
            pid, frames = int(line), []
        elif not line and frames:
            yield pid, frames
            frames = []
        elif m := re.match(r"\s*[0-9a-f]+\s+(.*?)\s+\((.*)\)$", line):
            frames.append((re.sub(r"\+0x[0-9a-f]+$", "", m.group(1)), m.group(2)))
    if frames:
        yield pid, frames
    if perf.wait():
        raise SystemExit(f"perf script failed on {path}")


def main():
    out, shapes = sys.argv[1], [a for a in sys.argv[2:] if not a.startswith("--") and not a.isdigit()]
    top = int(sys.argv[sys.argv.index("--top") + 1]) if "--top" in sys.argv else 0
    print("| shape | role | core-ms | " + " | ".join(STAGES) + " |")
    print("|---|---|---:|" + "---:|" * len(STAGES))
    for shape in shapes:
        result = json.load(open(f"{out}/{shape}.perf.json"))
        roles = {pid: role for role, pid in result["pids"].items()}
        stages = collections.defaultdict(collections.Counter)
        leaves = collections.defaultdict(collections.Counter)
        for pid, frames in samples(f"{out}/{shape}.perf.data"):
            if role := roles.get(pid):
                stages[role][classify(frames)] += 1
                leaves[role][frames[0][0][:100]] += 1
        if missing := [r for r in ("relay0", "outer", "inner", "worker") if not stages[r]]:
            raise SystemExit(f"{shape}: no samples for {missing}")
        for role in ("relay0", "outer", "inner", "worker"):
            total = sum(stages[role].values())
            ms = result["roles"][role]["cpu_ns"] / 1e6
            shares = " | ".join(f"{100 * stages[role][s] / total:.0f}" for s in STAGES)
            print(f"| {shape} | {role} | {ms:.0f} | {shares} |")
        for role in ("relay0", "outer", "inner", "worker") if top else ():
            total = sum(stages[role].values()) or 1
            print(f"\n{shape} {role}: top leaf symbols")
            for sym, n in leaves[role].most_common(top):
                print(f"  {100 * n / total:5.1f}%  {sym}")


if __name__ == "__main__":
    main()
