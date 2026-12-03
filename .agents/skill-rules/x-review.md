# MMDB storage review

Map the diff to the [storage subsystems](../../docs/ai/review-core.md#subsystem-map).
Trace the relevant [storage contract checks](../../docs/ai/review-core.md#storage-contract-checks)
and test the candidate against the [false-positive guide](../../docs/ai/false-positive-guide.md).
Use the [design checks](../../docs/ai/design-patterns.md) for cross-subsystem changes.

Check relevant Won't Fix entries against the current code and assumptions;
for `all`, check every such entry. Record each disposition you confirm or change
in `docs/audit.md`, and report it in the response. For measured claims, report
the exercised operation, workload, feature configuration and counter scope.
For changed concurrency or unsafe
boundaries use the matching [subsystem guides](../../docs/ai/patterns/).
