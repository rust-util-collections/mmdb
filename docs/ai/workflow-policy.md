# Reliability Review and Atomic Commit Policy

Shared workflow rules for project skills.
Skills must not weaken these rules.

**Hard rules:** user-invoked only · no push, PR, or history rewrite without
the user's explicit request · one independent issue per commit · at most one
eligible patch bump finalized by `$x-bump-version` (standalone or Phase 5
of `$x-overhaul`), with a local tag on the version commit.

## Skill discovery and invocation

[AGENTS.md](../../AGENTS.md) is the shared repository entrypoint. Skills live
under [`.agents/skills/`](../../.agents/skills/) and are explicitly invoked with
the names in the [skill list](../../AGENTS.md#skills). Each skill's
`agents/openai.yaml` sets `allow_implicit_invocation: false`. Ordinary tasks do
not implicitly invoke a commit or version workflow. These instructions define
workflow scope; they do not alter the runtime's tool-approval controls. Pushing
requires a separate explicit user request and is never performed automatically.

Read invocation arguments from the user's prompt. Run repository commands
from the Git root and resolve Markdown links relative to the page. Use the review evidence rules and check existing guarantees
before recording a defect. Apply the design checks to cross-subsystem or
design changes. Workflows that create commits also use the commit protocol.
[Review core](review-core.md) · [False-positive guide](false-positive-guide.md) ·
[Design checks](design-patterns.md) · [Commit protocol](commit-protocol.md)

## Scope

`$x-review` and `$x-overhaul` take one optional scope and nothing else. Read
the scope from the user's invocation text; empty means the latest commit.
Reject options, unknown revisions and multiple scopes.

| Input | Scope |
|-------|-------|
| *(empty)* | Latest commit |
| `N` | Last N commits, N a positive integer |
| `staged` | `git diff --cached` |
| `worktree` | Tracked staged/unstaged changes + user-intended untracked source/test files and explicitly requested untracked documentation |
| `all` | Full repository |
| `<rev>` | One commit; `git rev-parse --verify --quiet '<rev>^{commit}'` must succeed |
| `<rev1>..<rev2>` | Two-dot range; verify both commits (`git log <rev1>..<rev2>` and `git diff <rev1> <rev2>`), never three-dot |

Freeze resolved commits at invocation start. Quote revisions, reject option-like
tokens, and place pathspecs after `--`. Compare a single commit (including the
empty default) against its first parent, or the empty tree for a root commit.
For a positive count N, verify that the first-parent history has at least N commits.
Use the empty tree when the oldest selected commit is the root. Otherwise use
`HEAD~N` as the base; clarify if an all-digit token also
resolves as a commit hash. Reject invalid or out-of-range counts rather than
broadening scope.

Historical scopes fix only defects rooted in that diff that remain present at
`HEAD`. That includes an incomplete fix: a sibling path that breaks the same
invariant a reviewed `fix(...)` commit establishes. Report independent variants outside the frozen scope separately. A repair
workflow may record an actionable variant under `Open` for later work. Empty is never
the full repository; full repository requires `all`.

## Supported architectures

Apply the [supported architecture and ABI guarantee](../../README.md#supported-architectures)
to all project skills, including full-repository reviews and
release validation. Record a confirmed defect confined to an unsupported
architecture under `Won't Fix` with its affected target and reason. If a
supported target is also affected, use normal triage. For example, an
in-memory offset narrowed to `u32` can overflow on a 64-bit target.

## Storage-engine specification and reporting

Use the local database operations and process boundary defined in the
[project guide](../../AGENTS.md#what-is-this-project).

For each candidate, finding, test, progress update, and commit message,
name the local operation and input, the invariant, and the expected and
observed results. Use deterministic records and isolated `tempfile::TempDir`
directories for storage tests. The [evidence standard](review-core.md#3-evidence)
covers existing guards, regression tests, and documentation discrepancies.

Keep exact Rust and MMDB identifiers (`unsafe`, `ErrorKind::Corruption`,
`VersionSet::poisoned`, `ReadState::has_bg_error`, `DirSynced`, `PinnedSlice`,
`SequenceNumber`, `ArcSwap`) verbatim, while conversing in the user's language.

### Review-agent handoffs

Prefer direct in-session review on the current `HEAD` for each active vertical
category. **At most one vertical category `C` may be active at any time:**
never launch `run_workflow` or spawn multi-category subagent matrices across
categories (`1..9` or `2..9`), and never delegate Security categories (`7`–`9`)
before non-security categories (`1`–`6`) have completely finished and committed
(or logged in the `$x-review-audit` report). Spawn at most 1–2 bounded
read-only file-slice helpers scoped **exclusively to the single active category
`C`** only when `all` genuinely exceeds one context window.

Use the [scoped handoff](review-core.md#agent-handoff-and-response) for each
assignment. Keep the full coverage ledger in the coordinating session.

Derive scope and status from the current checkout and `docs/audit.md`, not from
prior session claims. If a subagent run stops early or returns incomplete
coverage, complete the remaining files locally or record the exact gap.

## 1. Preflight

Before mutating files or creating commits:

1. Run `git status --short --branch` and `git rev-parse HEAD` explicitly and
   record their output before reviewing or editing.
2. Separate staged, unstaged, and untracked baseline paths.
3. Stop on an unfinished merge/rebase/cherry-pick or detached `HEAD` unless the
   user resolves it.
4. Define this invocation's owned files/hunks; baseline changes stay untouched.
   In `worktree` mode, leave untracked design drafts or scratch notes outside the
   owned set unless the user asked to commit them.
5. **Commit workflows:** freeze owned paths and planned units before editing.
   Stage only the frozen set plus this invocation's in-unit fix/rustfmt paths —
   never paths created later by concurrent work.

A dirty worktree is permitted when ownership boundaries remain disjoint.

## 2. Preserve existing work

- Never run `git stash`, `git clean`, `git checkout --`, `git restore`, or
  destructive `git reset` to manufacture a clean tree, and do not create a
  separate worktree to hide dirty baseline files.
- Never revert, overwrite, stage, commit, or reformat unrelated baseline files.
- If a required fix overlaps dirty baseline hunks, or if `staged` scope touches
  a file that also has unstaged edits affecting worktree `cargo` validation,
  stop and report before editing.
- For the `$x-overhaul` revert probe, temporarily reverse only behavior-changing
  hunks on paths with no baseline or owned edits. Preserve regression tests in
  those files. Reapply
  the patch and confirm `git diff --quiet -- <paths>` before any other step.
- Delegated review agents are strictly read-only. Investigation and read-only
  checks may run in parallel; edits and commits on one checkout are sequential.

## 3. Atomic commit units

One independent issue, root cause, or behavior change → one commit:

- Bundle only its regression test, matching public docs, and any resolved
  `docs/audit.md` hunk.
- Group multiple symptoms only when they share one root cause.
- No drive-by refactors, unrelated lints, or whole-repo formatting churn.
- Stage exact paths/hunks (`git add -- <paths>`); never use `git add -A`, `-u`,
  `.`, or `git commit -a`. Inspect `git diff --cached` before every commit.
- Create new local commits. Do not amend, rebase, rewrite history, push, or
  open a PR unless the user explicitly requests it. Create local version tags
  only during [version finalization](commit-protocol.md#version-and-tag).
- Commit each validated root-cause fix, documentation topic, or deduplication
  cluster **immediately as work progresses** rather than accumulating edits
  across multiple issues or categories in the working tree to classify at the
  end.
- Never commit a `docs/audit.md` inventory ahead of fixing actionable defects
  in the same category. Remove pre-existing `Open` entries inside their fix
  commit; commit any remaining registry-only dispositions (`Won't Fix`,
  `Rejected`, stale-entry cleanup) for the finished category in a separate
  documentation commit before entering the next category.

## 4. Validation and failure

- Run the smallest proving checks per unit (`commit-protocol.md`); exclude
  `--release`.
- Worktree `cargo` commands compile and test all files currently on disk. If
  unrelated dirty baseline files alter compilation or test results and cannot be
  isolated, stop and report.
- Run the Final repository gate in `commit-protocol.md` once after the last
  behavior commit (or once on `all` / before an eligible version bump).
- Use explicit `cargo` commands rather than `make` targets unless the
  user named a `make` target.
- Fix unit-caused failures before committing. Report pre-existing out-of-scope
  failures with the exact command and compiler/test output; never claim a clean
  gate when a check failed or was skipped.
- Stop and report if the same failure repeats without progress. Fix post-commit
  gate regressions in a new atomic commit and re-run the gate.

### Incomplete or failed steps

If a command or delegated subagent fails or terminates early, record the
operation, the exact error message returned, and the checks or files left
incomplete. Continue independent work only when safe to do so. Keep already
validated local commits intact and report incomplete checks separately from
confirmed source-code defects; an unrun check proves neither a defect nor a
passing gate.

## 5. Finding dispositions

| State | Meaning |
|-------|---------|
| `Open` | Confirmed, actionable storage defect |
| `Won't Fix` | Confirmed defect confined to unsupported architectures, or a defect accepted during fix triage because repair has disproportionate cost or regression risk |
| `Rejected` | Material claim disproven by code or tests (no severity label; omit routine noise) |
| *omit* | Feature request, documented contract, or pure style preference |

A review reports the recommended disposition. When `$x-review-record` updates the
registry, record a defect confined to unsupported architectures under `Won't Fix`. Cost and regression-risk decisions remain with
`$x-fix` and `$x-overhaul` during fix triage. Never relabel an active defect merely to empty
`Open`. Formats and severities follow `review-core.md`, with no dates or "last
reviewed" markers.
