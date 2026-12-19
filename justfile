check:
    cargo fmt --all --check
    cargo clippy --all-targets --locked -- -D warnings
    cargo test --locked

audit:
    cargo deny --locked check

vectors:
    cargo test --locked --lib vectors

vectors-tuned:
    NARROWS_TEST_SMALL_QUEUES=1 cargo test --locked --lib vectors

vectors-update:
    NARROWS_UPDATE_VECTORS=1 cargo test --locked --lib vectors
