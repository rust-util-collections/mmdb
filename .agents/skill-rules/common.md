# MMDB maintenance

Use the [workflow policy](../../docs/ai/workflow-policy.md) for ownership,
supported architectures and registry dispositions. Select checks from the
[commit protocol](../../docs/ai/commit-protocol.md) for the affected storage
operation. Standalone repairs and commits leave versions and tags unchanged.

For repairs and pre-commit validation, select the affected
[storage operations and proof](../../docs/ai/review-core.md#storage-contract-checks).
For changes to benchmark drivers or validators, check their inputs, the marker
showing which path ran, and the measured output. Run the final repository
gate on the stable state after the last behavior commit as required by the
[commit protocol](../../docs/ai/commit-protocol.md#final-repository-gate).
