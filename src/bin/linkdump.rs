fn main() -> std::io::Result<()> {
    narrows::cli::answer(
        "usage: linkdump < FRAMES\nReads one direction of decrypted, de-framed, decompressed link frames on stdin\nand prints type, stream id and length per frame; never the payload.",
    );
    narrows::dump(std::io::stdin().lock(), std::io::stdout().lock())
}
