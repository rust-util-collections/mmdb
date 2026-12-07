# MMDB documentation ownership

Keep caller-visible contracts in [usage](../../docs/usage.md) and item rustdoc,
engine invariants in the [architecture chapters](../../docs/architecture.md),
upgrades in [migration](../../docs/migration.md), and benchmark workload options
and counter units aligned with the [Criterion benchmarks](../../benches/benchmarks.rs).
Check exports and feature gates against the crate. For durability claims
identify the write mode, sync point and observed state after reopen.
