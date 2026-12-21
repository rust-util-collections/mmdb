# MMDB tidy rules

## Documentation ownership

Keep caller-visible contracts in [usage](../../docs/usage.md) and item rustdoc,
engine invariants in the [architecture chapters](../../docs/architecture.md),
upgrades in [migration](../../docs/migration.md), and benchmark workload options
and counter units aligned with the [Criterion benchmarks](../../benches/benchmarks.rs).
Check exports and feature gates against the crate. For durability claims
identify the write mode, sync point and observed state after reopen.

## Code deduplication

When formatting owned Rust files in isolation, prefer
`rustfmt --edition 2024 --config skip_children=true <owned-paths>` so unrelated
modules stay untouched. Run the affected checks from `common.md` before each
cluster commit and leave crate versions and tags unchanged.
