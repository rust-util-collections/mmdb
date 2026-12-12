---
name: x-overhaul
description: Run a vertical category-by-category review, repair, documentation reconciliation, and atomic commit pipeline over one scope under a single ledger, keeping security categories last. Use only when the user explicitly invokes $x-overhaul; empty scope selects the latest commit and all selects the whole repository.
---

# Scoped overhaul

Before preflight, read `.agents/skill-rules/common.md` and then
`.agents/skill-rules/x-overhaul.md` from the Git root if present.
Use the skill-specific rules for repository details such as checks or release
criteria. Apply them within the selected scope and the user's authorization.
Continue with the available rules when either file is absent.

Resolve all paths from the Git top level; Markdown links are relative to this
file. Read the invocation arguments from the user prompt.

One invocation runs **vertically, one fine-grained review objective category at a
time**: settle any owned `staged`/`worktree` units first → for each category in
order (documentation and functional/storage categories first, security-related
categories last in ascending adversarial order), audit the scope for that
category and immediately repair, validate, and atomically commit each confirmed
root cause one by one before advancing → run one final gate and the
repository's owed version step. Use one baseline and ledger throughout. Never
accumulate multi-issue or multi-category edits in the working tree to classify
at the end.

For the documentation, review, repair, and commit work within each category,
read the corresponding repository rules in `.agents/skill-rules/`
(`x-tidy-docs.md`, `x-review.md`, `x-fix.md`, and `x-commit.md`) if present.
Apply their checks under the overhaul scope. The overhaul rules govern
finalization and release once.

Local commits only. Creating a branch, pushing, opening a PR, publishing,
deploying, amending, or rewriting history requires the user's explicit request.

Registry path: `docs/audit.md` unless the project instructions name another.
When the repository defines no registry, keep findings in the report and do
not create one; registry-based steps below then apply to the report only.

## Input

At most one scope token, using the same table as `$x-review` (`N`, `<rev>`,
`<a>..<b>`, `staged`, `worktree`, `all`). Empty → the latest commit; only
`all` selects the whole repository. Reject multiple scopes, unknown
options, and unresolvable revisions; never guess.

`staged` and `worktree` select changes the user intends this invocation to
commit: freeze their paths and hunks before edits, and keep unstaged work
baseline for `staged`. For a diff scope, fix only still-present defects rooted
in that diff; callers and tests are evidence, not license for unrelated work.

## Preflight, ledger, and owned worktree settlement

1. Record `git status --short --branch`, branch, starting `HEAD`, and the
   staged, unstaged, and untracked baseline. Stop on an in-progress merge,
   rebase, or cherry-pick, or on a detached `HEAD` the user did not choose.
2. Freeze the scope, the owned paths, and the in-scope `Open` / `Won't Fix`
   entries. Start one ledger covering scope, categories, units, findings,
   validation, versions, and tags; keep it outside the worktree when the run
   may outlast one context window. For `all`, keep a tracked-file coverage
   ledger with explicit gaps.
3. **Settle owned `staged`/`worktree` units first (when applicable):** Do not
   carry uncommitted owned changes into the category passes. Partition the
   frozen `staged` or `worktree` diff into coherent root-cause units and
   process them **one unit at a time**: resolve any immediate compile or test
   blocker in that unit, run its focused checks, stage exact paths/hunks, and
   create its atomic local commit immediately. Hold back only an unapproved
   breaking change or inseparable baseline overlap (recording it `Open`), and
   continue with independent units. Once settled, the overhaul scope for the
   vertical categories is the frozen `starting_HEAD..HEAD` range (plus any
   still-held owned unit paths).

## Vertical review-and-repair categories (security last)

Walk these fine-grained review objective categories **strictly in order**.
Complete each category end-to-end—audit, repair, focused validation, immediate
atomic local commits, and any registry-only dispositions for that category—so
the owned working tree is clean before entering the next category on the new
`HEAD`. If a narrow scope has no surface in a category, verify that briefly in
the ledger and advance without reordering. Always execute all security-related
categories (`7`–`9`) after non-security categories (`1`–`6`), with more
directly adversarial topics closest to the very end:

1. **Documentation, Contracts & Metadata Alignment:** Apply `$x-tidy-docs`
   rules to the frozen scope (`all`: every tracked guide, example, rustdoc
   claim, and skill metadata; diff: affected documentation). Fix, validate, and
   commit each coherent documentation topic immediately—do not defer repairs to
   a later pass. Route genuine code-vs-contract contradictions to their
   matching functional category.
2. **API Semantics, Core Domain Logic & Boundary Conditions:** Public exports,
   defaults, types, domain state machines and invariants, boundary/edge inputs
   (empty/single-entry, `[start, end)` bounds, split/merge edges), and
   reachable incomplete placeholders (`todo!`, `unimplemented!`, stubs).
3. **Persistence, Format Compatibility & Crash Recovery:** Multi-step durable
   transitions, sync and publication ordering, interrupted-write / torn-tail
   replay, reopen consistency, and persisted/wire format, handle-tag, or
   fixture compatibility.
4. **Error Handling, Failure Propagation & Resource Lifecycle:** Typed error
   classification and source preservation, fail-stop latches, post-commit error
   rules, partial-failure rollback/cleanup, bounded memory/queues/caches,
   FD/handle/temp-file/orphan cleanup, and background teardown.
5. **Concurrency, Synchronization & Ordering:** Lock acquisition order,
   deadlock/convoy avoidance, lock scope across I/O, waiter/condvar wakeup
   ordering, atomic memory orderings, and snapshot/view/collection isolation.
6. **Performance, Test Fidelity & Build/CI Gates:** Quantified hot/warm-path
   regressions, regression test coverage and assertion fidelity (including
   repository-required fix-commit revert probes), parallel-test isolation,
   `#[allow(...)]` avoidance, feature gates, and CI/build gate parity.
7. **Security I — Memory & Aliasing Safety (`unsafe` Soundness):** All in-scope
   `unsafe` blocks, raw pointers, arenas/slabs, FFI/syscall wrappers,
   `Send`/`Sync` bounds, Stacked/Tree Borrows provenance, aliasing exclusion,
   and `// SAFETY:` preconditions (fast-verify `#![deny(unsafe_code)]` /
   `#![forbid(unsafe_code)]` when no `unsafe` exists in scope).
8. **Security II — Data Storage, Decoding & Untrusted-Record Safety:**
   Hardening against corrupted, truncated, or malformed persisted/wire records
   and inputs: integer/length/offset overflow or narrowing checks before
   allocation or slicing, checksum/CRC/header/magic/tag cross-checks, bounded
   decoding without amplification or unbounded allocation, and
   hash/Merkle/cryptographic proof verification soundness.
9. **Security III — Isolation, Privilege & Adversarial Boundary Security (last):**
   Direct boundary and offensive/defensive attack surfaces where present: path
   traversal, symlink/FIFO/device-file substitution on storage or workspace
   paths, lock/file-permission boundaries, secret/credential/environment
   hygiene, and—where external processes or untrusted transcripts exist—command,
   argument, or prompt injection and sandbox/transport isolation.

### Per-category execution loop

For each category `C` in `1..9`:

1. **Focused audit (strictly single-category — zero cross-category pre-scanning):**
   At most **one** category `C` may be active at any time. Never pre-scan,
   queue, or delegate future categories (`C + 1..9`), never launch
   `run_workflow` scripts or multi-category subagent matrices (such as one
   subagent per category `1..9` or subsystem subagents auditing `2..9` at
   once), and **never inspect Security categories `7`–`9` until categories
   `1`–`6` have each completely finished and committed all their repairs on
   `HEAD`**. Map in-scope files to subsystems, contracts, callers, and tests
   for category `C` on the **current `HEAD`** directly in the main session
   (delegating at most 1–2 bounded read-only file-slice helpers scoped
   exclusively to active category `C` only when `all` genuinely exceeds one
   context window). Read full implementations; refute each candidate against
   guards, caller obligations, and existing tests; merge same-root findings
   within `C`; assess severity (`CRITICAL -> LOW`) and compatibility; and
   recheck intersecting `Open` and `Won't Fix` registry entries belonging to
   `C`. Edits and commits on the checkout are strictly sequential.
2. **Resolve and commit strictly one root cause at a time:** Do not edit
   multiple defects in the tree before committing. For each confirmed root
   cause in `C` (`CRITICAL -> LOW`):
   - Recheck the defect on current `HEAD`; for a behavior fix, reproduce the
     defect first (or record `"traced, not reproduced"` when non-deterministic).
   - Apply the minimal root-cause fix—sweeping sibling callers of the same root
     cause—together with its focused regression test, affected documentation,
     and matching `docs/audit.md` disposition.
   - Check error chains, cleanup, concurrency and global state, feature gates,
     and public or persisted compatibility. Never commit a known-defective
     unit; a break the user has not accepted leaves the unit uncommitted and
     `Open`. A blocked item never stops independent items.
   - Run the unit's focused validation, stage exact owned paths/hunks, inspect
     `git diff --cached` (including `--check`), and **create one atomic local
     commit immediately** before touching the next defect.
3. **Settle category registry dispositions:** If `C` confirmed standalone
   registry-only dispositions (`Won't Fix` under repository policy, `Rejected`,
   or pruned entries) without an accompanying code commit, update
   `docs/audit.md`, verify the disposition against source, and create one
   atomic documentation commit before leaving `C`. Never commit an unfixed
   `Open` inventory ahead of fixing actionable defects in `C`, and never clear
   the registry merely to empty `Open`.
4. **Update ledger:** Record `C`'s reviewed paths, commits, validation, and
   remaining blockers in the ledger, then advance to `C + 1`.

## Final gate and release

After Category `9` completes, re-review `starting_HEAD..HEAD` for cross-commit
interactions and missed callers. Run the repository's formatting, lint, build,
and test gates once on the stable code state; `all` runs the full gate even
when no fix was needed. Reuse checks that already passed on identical state.
Then complete the owed version step exactly as the repository's policy
requires—once, and only when the gate passed and no in-scope `Open` entry or
coverage gap remains. Never make an empty commit. If blocked, keep the
validated commits and report the owed version step for the next run.

## Report

Scope and starting `HEAD`, category-by-category coverage and gaps, commit
hashes and subjects in order, findings fixed / pruned / won't fix / still open
with blockers, decisions needed, validation run and isolation, compatibility
impact, version outcome, and the baseline left untouched.
