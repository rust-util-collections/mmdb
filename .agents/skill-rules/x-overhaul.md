# MMDB overhaul

Prove behavior fixes with a failing regression where reproducible and check
sibling variants of the same operation. Apply the [final repository gate](../../docs/ai/commit-protocol.md#final-repository-gate)
and [version and tag rules](../../docs/ai/commit-protocol.md#version-and-tag)
once for qualifying shipped library changes.

## Establish the baseline

For `all`, run the final repository gate before the first edit and record
existing failures. Reuse that run if the state stays identical. Execute
`$x-tidy` → `$x-review-audit` → `$x-fix` → `$x-review-record` → `$x-bump-version` strictly in order:
walk the
[vertical review categories](../../docs/ai/review-core.md#2-review-priority-effort-allocation-not-automatic-severity)
sequentially inside `$x-review-audit` and `$x-fix` (documentation and non-security
storage categories `1`–`6` first; security categories `7`–`9` strictly last in
ascending adversarial order), prioritizing recent fix history and preserving
disjoint read-only coverage for large files.

## Verify historical commit claims

Compare each selected commit's stated purpose with its diff, public docs
and tests. For each fix commit, identify the changed behavior and run a
focused check at HEAD and confirm the filter ran the intended test. Follow the [revert-probe ownership rules](../../docs/ai/workflow-policy.md#2-preserve-existing-work):
reverse only the implementation or validator hunks on eligible clean paths,
retain the regression test, and run the same check. Restore the exact
hunks and verify those paths are clean. If the check still passes, inspect
whether it actually exercises the defect. Close a demonstrated coverage gap
with a focused test in its own commit that passes at HEAD and fails for
the reverted behavior. If a clean probe is impossible, give
the static evidence and the reason. Report the result per fix commit.

For performance commits verify the measured path, controls and feature flags
against the [performance guide](../../docs/ai/review-core.md#performance-priorities).
Check observable results at range bounds, direction changes, snapshot cutoffs
and errors. For refactors compare error kinds, lock scope and the ordering of
sync, MANIFEST publication, CURRENT replacement and file removal.

For every finding and reviewed fix, name the invariant and trace applicable
siblings through the [storage contract checks](../../docs/ai/review-core.md#storage-contract-checks).
Examples include forward and reverse iteration, scalar and grouped reads,
point and range-tombstone leaves, WAL modes, explicit and automatic flushes,
and read-only versus writable reopen. Record the guard on an unaffected path,
include a missed same-cause variant with the fix, and record independent
out-of-scope defects for later work. Report which paths the check exercised.
