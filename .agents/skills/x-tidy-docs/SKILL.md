---
name: x-tidy-docs
description: Reconcile MMDB guides, examples and project skill instructions when consolidating duplicate material or correcting stale claims and links.
---

# Tidy MMDB documentation

Use `$x-tidy-docs [path ...]`. With no paths, inventory tracked guides, crate documentation, project skills and their UI metadata. Include intended new documents. With paths, follow those topics and their incoming references. Record the [worktree baseline](../../../docs/ai/workflow-policy.md#1-preflight) before editing. Standalone cleanup leaves edits in the working tree.

1. Start with the [documentation index](../../../docs/README.md). Put caller-visible behavior in the [usage guide](../../../docs/usage.md) or public item rustdoc, engine invariants in the [architecture chapters](../../../docs/architecture.md), and upgrade steps in the [migration guide](../../../docs/migration.md). Keep measured revisions, workloads, controls and units with their [benchmark reports](../../../docs/benchmarks/README.md).
2. Check API names and feature gates against the crate exports, manifest and tests. For a durability claim, identify the write mode, synchronization point and observable state after reopen. For benchmark changes, distinguish the measured revision from the current implementation. If the implementation contradicts an intended guarantee, report the discrepancy for review before changing the guarantee.
3. Keep each explanation with the guide that owns the topic. Replace duplicate instructions with links. Check references in Markdown, rustdoc includes, manifests, scripts and skill prompts before moving or removing a page. Preserve runnable examples, fixtures and reproduction steps. Keep shared contributor rules in `docs/ai/` and invocation-specific steps in their skill.
4. Verify changed relative links and heading anchors, check affected examples against their source, and parse changed skill metadata. Report what moved or changed and any unresolved claim.

During an overhaul, use its frozen snapshot, ownership and validation rules. Record documentation repairs in its existing ledger for the fix phase.
