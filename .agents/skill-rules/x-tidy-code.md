# MMDB code deduplication

When formatting owned Rust files in isolation, prefer
`rustfmt --edition 2024 --config skip_children=true <owned-paths>` so unrelated
modules stay untouched. Run the affected checks from `common.md` before each
cluster commit and leave crate versions and tags unchanged.
