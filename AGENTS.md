# Working on MMDB

MMDB is an in-process embedded Rust LSM-Tree key-value library, built as the
local storage backend for [vsdb](https://github.com/rust-util-collections/vsdb).
Describe storage correctness, persistence, concurrency, and resource behavior in
terms of concrete API/file operations, invariants, and expected vs observed
results.

## What is this project?

MMDB implements leveled compaction, WAL-based recovery across interrupted
writes, MVCC snapshots, and lock-free acquisition of the read view via
`ArcSwap<SuperVersion>`.

The library runs entirely inside the caller's process on local database files
(`CURRENT`, `MANIFEST-*`, `*.wal`, `*.sst`, `LOCK`); it opens no network
sockets, exposes no RPC or daemon, and enforces no multi-tenant privilege
boundary. Reliability tests operate on isolated `tempfile` directories and
deterministic generated records. Cargo dependency downloads and Git operations
are separate developer-tooling actions with their own runtime controls.

## Supported architectures

MMDB guarantees correct behavior on 64-bit ARM (AArch64, `aarch64`) and
64-bit x86 (`x86_64`), using a 64-bit ABI. Other architectures are outside
the project’s tested correctness guarantee.
When maintaining the registry, record confirmed defects confined to other
architectures, including 32-bit targets, under `Won't Fix` in [the audit registry](docs/audit.md#wont-fix).
A defect that also affects a supported target follows normal review and fix triage.

## Build & Test

```bash
make all          # fmt + lint + test
make test         # debug/release suites, then library tests with bench-metrics
make ci           # fmt check + clippy + the CI test set (no release, no scale_profile)
make lint         # default and bench-metrics clippy, rustdoc
make bench        # cargo bench with default features
cargo test --test integration
cargo test --test crash_recovery
cargo test --test e2e_scenarios
cargo test --test proptest_db
cargo test --test grouped_reads    # bounded pinned reads and snapshot visibility
cargo test --lib --features bench-metrics  # include opt-in diagnostic counters
```

Agents use the cargo commands in [commit-protocol.md](docs/ai/commit-protocol.md) for their own checks. Run a `make` target only when the user asks for it. That includes `make fmt`, which formats the whole repository; agents format only their owned Rust files with `rustfmt --edition 2024 --config skip_children=true <paths>`. Passing paths after `cargo fmt --` still formats discovered crate targets and does not isolate ownership.

Toolchain: the host's installed Rust toolchain (edition 2024) for development, CI,
and releases, used as-is through plain `cargo`. Do not check for newer official
Rust releases, run `rustup update`, or select a channel via `+stable` /
`RUSTUP_TOOLCHAIN`. Define no compatible Rust version range or minimum
compiler; do not add `rust-version`, `rust-toolchain.toml`, numeric toolchain pins,
minimum-version CI jobs, or older-compiler compatibility shims.

The `make test` and `make ci` targets run tests through
`tools/with-test-fds.sh`. Where the shell supports soft and hard descriptor
limits, the wrapper tries to raise a low soft limit to 4,096 (or the hard
limit if lower). If it stays below 4,096, the wrapper defaults to one test
thread, preserving an explicit `RUST_TEST_THREADS` setting. For a focused
run, use `sh tools/with-test-fds.sh cargo test --lib`.

## Architecture

Use the documentation index to find the caller contract and its implementation
chapter. For a review, the subsystem map pairs each source area with its
checklist. The storage contract checks link write admission, WAL fences,
grouped reads, memory accounting, and reopen to the implementing paths and
tests. [Documentation index](docs/README.md) · [Storage architecture](docs/architecture.md) ·
[Subsystem map](docs/ai/review-core.md#subsystem-map) · [Storage contract checks](docs/ai/review-core.md#storage-contract-checks)

## Skills

Project skills live under `.agents/skills/<name>/SKILL.md` and are
listed below for explicit invocation.
Invocation arguments are plain prompt text; run the selected skill's preflight
commands explicitly. Each skill's `agents/openai.yaml` preserves explicit-only
selection with `allow_implicit_invocation: false`.

- [`$x-tidy-docs`](.agents/skills/x-tidy-docs/SKILL.md) — tidy all project documentation or the specified paths in the working tree
- [`$x-review`](.agents/skills/x-review/SKILL.md) — review a scope (default: latest commit) and report findings in the response
- [`$x-fix`](.agents/skills/x-fix/SKILL.md) — resolve Open findings, one validated commit each. No version bump
- [`$x-commit`](.agents/skills/x-commit/SKILL.md) — review and commit the current worktree. No version bump
- [`$x-overhaul`](.agents/skills/x-overhaul/SKILL.md) — same scopes as `$x-review` (empty = latest commit; `all` = full repo), then reconcile documentation, review code, prove each fix with a test that fails before it, sweep sibling variants, and create atomic local commits. When shipped library changes qualify for a patch bump, bump once and tag the version commit locally. Push or open a PR only when the user explicitly requests it.
- [`$x-tidy-code`](.agents/skills/x-tidy-code/SKILL.md) — merge duplicated and redundant code into its owner without changing behavior; no commit

Project skills follow [workflow-policy.md](docs/ai/workflow-policy.md):
specify local storage operations, invariants, and expected vs observed results,
and use the scoped handoff in [review-core.md](docs/ai/review-core.md) when
delegating read-only subsystem checks while preserving exact Rust/API
identifiers and finding severities.

Supporting docs (`docs/ai/`):

- [workflow-policy.md](docs/ai/workflow-policy.md) — scope resolution, embedded-storage specification, scoped handoffs, worktree ownership, atomic commits
- [review-core.md](docs/ai/review-core.md) — [subsystem checklists](docs/ai/review-core.md#subsystem-map), finding evidence, handoffs and [performance priorities](docs/ai/review-core.md#performance-priorities)
- [design-patterns.md](docs/ai/design-patterns.md) — cross-subsystem design checks
- [false-positive-guide.md](docs/ai/false-positive-guide.md) — check existing guarantees before recording findings
- [commit-protocol.md](docs/ai/commit-protocol.md) — validate → commit → version bump → local version tag

The [audit registry](docs/audit.md) is maintained by `$x-fix`, `$x-commit`, and `$x-overhaul`. Open is actionable; Won't Fix is an accepted defect; Rejected is a disproven claim.

## Conventions

- The default branch is `master`.
- All clippy warnings are errors (CI enforced)
- **No `#[allow(...)]`** — fix warnings at the source, never suppress them
- **Prefer imports over inline paths** — avoid `std::foo::Bar::new()` inline in function bodies when the same path appears 3+ times in a file; add `use std::foo;` at file top (or `use std::foo::Bar;`) instead. Function-body `use` statements (scoped imports) are fine and don't count as inline paths. 1-2 inline uses of common `std::` items are acceptable.
- **Grouped imports** — merge common prefixes: `use std::sync::{Arc, atomic::Ordering};`
- **Doc-code alignment** — public API changes must update corresponding docs
- `parking_lot` for all Mutex/RwLock/Condvar synchronization (non-reentrant,
  no poisoning)
- Typed errors: `Error`/`ErrorKind` in `src/error.rs` (hand-rolled, no thiserror/ruc); propagate with `.ctx()` / `.with_ctx(|| ..)` — each hop records `file:line:column` via `#[track_caller]`
- `tracing` for logging
- Tests use `tempfile` for isolated DB directories
- Feature `bench-metrics` enables per-worker write-stage timing and per-DB L0 statistics. Use the [engine workload profiles](docs/benchmarks/engine-profile/) and [L0 evidence](docs/benchmarks/l0-profile/) for benchmark configurations, controls and counter units. The [grouped read trials](docs/benchmarks/grouped-reads/) record returned-pin ownership, actual storage-read coverage and independent scalar controls.
- Feature `test-utils` exposes `DB::simulate_crash()` for durability tests and `point_table_probes()` / `PinnedSlice::sst_backing_charge()` for grouped-read attribution. Under Miri it also exposes `concurrent_arena_pins()` for `cargo +nightly miri test --test arena_miri`
- Unsafe code is confined to the arena skiplist (`src/memtable/`), group-commit/file-lock and advisory WAL writeback paths (`src/db.rs`), advisory SST readahead (`src/sst/table_reader/mod.rs`), and the `#[cfg(test)]` counting allocator (`src/test_alloc.rs`); derive the live inventory via search and follow [unsafe-audit.md](docs/ai/patterns/unsafe-audit.md)
- [The crate root](src/lib.rs) defines the public API, including re-exported types and their public methods. Check feature-gated diagnostics and test helpers in the configuration that exposes them.
- **No Co-Authored-By in commits** — never add `Co-Authored-By:` or similar trailers to commit messages; project commits are authored only by the human contributor
