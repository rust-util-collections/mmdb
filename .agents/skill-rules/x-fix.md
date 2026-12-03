# Verify MMDB repairs

Use a temporary database for behavior regressions. For crash windows and
stalls, use the existing crash simulation, deterministic test gates or
channels, and give waits a deadline. Record the result on the unfixed tree
and after the repair. If only a static proof is possible, describe the
interleaving and why the test cannot force it.

Recheck the [storage contract and sibling paths](../../docs/ai/review-core.md#storage-contract-checks).
Use the [project dispositions](../../docs/ai/workflow-policy.md#5-finding-dispositions):
material disproven claims belong in Rejected, confirmed unsupported-target
defects in Won't Fix with the target and reason. Omit routine non-defects.
Report the proof and disposition for each selected finding.
