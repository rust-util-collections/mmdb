# MMDB maintenance

Use the [workflow policy](../../docs/ai/workflow-policy.md) for ownership,
supported architectures and registry dispositions. Select checks from the
[commit protocol](../../docs/ai/commit-protocol.md) for the affected storage
operation. `$x-commit` owns any eligible version and tag finalization (run once
standalone, or once after a composing `$x-overhaul`'s final gate).

For repairs and pre-commit validation, select the affected
[storage operations and proof](../../docs/ai/review-core.md#storage-contract-checks).
Run the final repository
gate on the stable state after the last behavior commit as required by the
[commit protocol](../../docs/ai/commit-protocol.md#final-repository-gate).
