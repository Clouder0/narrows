"""Run the CLI version drill with a second outer built against different vectors."""
import json
import os
from pathlib import Path
import shutil
import subprocess
import tempfile

target = json.loads(subprocess.check_output(
    ["cargo", "metadata", "--no-deps", "--format-version", "1"]
))["target_directory"]

# Reuse dependencies but give the fixture its own Cargo identity and binary.
with tempfile.TemporaryDirectory(dir=os.getenv("NARROWS_TEST_DIR", "/var/tmp")) as tmp:
    root = Path(tmp)
    shutil.copytree("src", root / "src")
    for name in ("Cargo.toml", "Cargo.lock"):
        text = Path(name).read_text().replace('name = "narrows"', 'name = "narrows-skew"')
        if name == "Cargo.toml":
            text = text.replace("[package]", "[package]\nautobins = false")
            text += """
[lib]
name = "narrows"

[[bin]]
name = "narrows-skew"
path = "src/bin/narrows/main.rs"
"""
        (root / name).write_text(text)
    vector = Path("tests/vectors/format.hex")
    (root / vector).parent.mkdir(parents=True)
    (root / vector).write_text(f"{int(vector.read_text(), 16) ^ (1 << 63):016x}\n")
    subprocess.run([
        "cargo", "build", "--locked", "--manifest-path", root / "Cargo.toml",
        "--target-dir", target, "--bin", "narrows-skew",
    ], check=True, timeout=300)
    subprocess.run([
        "cargo", "test", "--locked", "--test", "observability",
        "--", "--ignored", "--exact", "drill::version_mismatch",
    ], env=dict(os.environ, NARROWS_SKEW_BIN=str(Path(target) / "debug/narrows-skew")),
        check=True, timeout=300)
