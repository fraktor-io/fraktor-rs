# #1009 Re-enabling Legacy TAKT Workflow Assets (Historical)

English | [日本語](./issue-1009-takt-reuse.ja.md)

> **[Historical / Retired]**: The legacy TAKT workflow assets described here were deleted in commit `35d4f952acb7`, and reusable conventions were consolidated into [docs/guides/coding-rules.md](../guides/coding-rules.md) and [docs/guides/porting-rules.md](../guides/porting-rules.md). References to `legacy-workflow/` below denote the pre-retirement layout, which can be inspected at commit `20d5607d3744`.

Since 2026-11-25, porting and fixes proceeded without TAKT, leaving `legacy-workflow/` unmaintained. This document records what was updated to make `legacy-workflow/` load cleanly on `takt 0.77.0`, along with which operational lessons learned in the meantime were incorporated or excluded. Whether to resume running TAKT is outside the scope of this document.

The verified TAKT version is the installed `0.77.0` (tag `v0.77.0` = `ea758d8c7`). Loading checks follow the `takt 0.77.0` update procedure in `docs/decisions/takt-workflow-design.md`.

## Inventory

| File | Role | Drift | Action |
|---|---|---|---|
| `legacy-workflow/.gitignore` | Allowlist controlling tracked workflow files | None | Kept as-is |
| `legacy-workflow/config.yaml` | Project config (language, concurrency, allowed system commands, rate-limit fallback, merge, manager) | Concurrency comment still referenced 2026-11-13 constraints (#34); merge comments did not distinguish Merge Queue vs. `until` | Updated comments; values unchanged |
| `legacy-workflow/runtime.yaml` | Provider profiles and assignments | Temporary assignment comment still mentioned Codex rate limit recovery (2026-11-17) | Updated comments; did not re-verify whether `opencode` model names remain active |
| `legacy-workflow/workflows/fraktor-porting-ng.yaml` | Goal-level parent repeating `fraktor-port-node` until goal completion | None; referenced scripts exist | Kept as-is |
| `legacy-workflow/workflows/fraktor-port-node.yaml` | Single-node porting workflow (triage through ledger update) | None; referenced `ledger/tools` exist and paused-Rust-build branch (#817) is present | Kept as-is |
| `legacy-workflow/workflows/merge-review-fix-simple-thread-gate.yaml` | Merge workflow copy run by `takt_merge_goal_pr` with `until: merge` | Derived from `0.75.0` builtin, diverging from `0.77.0` (review runs only when AI resolves conflicts). Budget formula changed and `max_steps` rationale was stale. `merge_pr` attempted direct merge, which on a Merge-Queue-protected `main` only enqueued and returned, commenting "TAKT merged this PR" while ending in `prepared` | Re-copied from `0.77.0` builtin; added queue submission and verification of `MERGED` plus `CLOSED` on linked issues (see "Merge Stage" below) |
| `docs/guides/coding-rules.md` | Coding rules summary injected in full as a workflow-wide rule | Missing #931 crate split, ban on test-only production logic (owner ruling), `check_src_hygiene.py`, and MBT rules; `cfg-std-forbid` still said `no_std` was undecided | Updated (see "Lessons Incorporated" below) |
| `docs/guides/porting-rules.md` | Porting rules summary (first 2,000 chars injected inline) | "Split each crate into kernel and adaptor" conflicted with #931; temporary divergence handling was missing | Replaced crate line with rule reference and added temporary divergence line (1,963 chars) |
| `legacy-workflow/facets/instructions/fraktor-triage.md` | Triage instructions | None; `pekko_baseline.py source-root` and `rollup.py --goal` exist | Kept as-is |
| `legacy-workflow/facets/instructions/fraktor-port-test.md` | `port-test` overlay (inherits `write-tests-first`) | Did not state where "target crate's `tests/`" lives after #931 crate split | Added that actor tests go under bundle `crates/fraktor-actor/tests/` (`issue-931` §9.1) |
| `legacy-workflow/facets/instructions/fraktor-classify-red.md` | Fallback judgment when `verify_red` cannot classify output | None | Kept as-is |
| `legacy-workflow/facets/instructions/fraktor-review-equivalence.md` | Equivalence review overlay (inherits `testing-review`) | None | Kept as-is |
| `legacy-workflow/facets/instructions/fraktor-ledger-update.md` | Ledger update and completion check | None; `pekko_baseline.py source-tag` and `check-ledger` exist | Kept as-is |
| `legacy-workflow/facets/instructions/fraktor-loop-judge.md` and 3 other loop judges | Rejection loop judges | None | Kept as-is |
| `legacy-workflow/facets/output-contracts/*.md` (4 files) | Output schemas | None | Kept as-is |
| `tools/merge-gate/review_threads_gate.py` | Unresolved review-thread gate | None | Parameterized PR state filter (defaults to `open` as before) |
| `tools/merge-gate/merge_queue_gate.py` (new) | Enqueue PR and verify `MERGED` plus `CLOSED` on linked issues | — | Added |

## Merge Stage

The following behavior was verified in the `takt 0.77.0` source:

- `takt_merge_goal_pr` takes `until` as an argument and selects the workflow from config (`src/features/manager/mergeGoalPr.ts`): `until: merge` uses `merge.workflow` and `until: prepare` uses `merge.prepare_workflow` (defaulting to builtin `merge-prepare`, which performs no merge effect). Calling `0.77.0` `resolveConfigValue` in this repo resolves `merge.workflow` to `merge-review-fix-simple-thread-gate`, `prepareWorkflow` to `merge-prepare`, method to `squash`, and concurrency to `2`.
- `takt_check_goal_completion` (`checkGoalCompletion` in `src/infra/goals/integration.ts`) marks a goal complete using the PR's `mergeCommit` whenever the stored PR is `MERGED` (including squash merges), and does not complete if `CLOSED`.
- After the workflow finishes, TAKT re-fetches PR status and downgrades a successful run to `prepared` if the PR is not `MERGED` (`fetchPrStatus` in `src/features/merge/index.ts`). Therefore, waiting on the merge queue must happen inside the workflow before `COMPLETE`.
- `merge_pr` runs `gh pr merge <url> --squash --match-head-commit <HEAD>` (`src/infra/github/pr.ts`). On branches requiring a Merge Queue, `gh` does not merge directly; it enables auto-merge or enqueues and returns.
- `wait` re-evaluates all `system_inputs` on every tick, so enqueueing and waiting were separated into two steps. `command` inputs cannot interpolate strings and only attach `json` on exit code 0. `when()` short-circuits `&&` and `||` but fails if a missing key is read, so `status` always exits 0 and emits JSON with all keys present.
- Because `pr_status` lacks queue state and closing-issue metadata, those fields are queried via GraphQL. Queued PRs have `autoMergeRequest: null` and a populated `mergeQueueEntry` (verified on #1005 and #1006 on 2026-12-04).

Stage flow: `wait_ci` → `check_review_threads` (0 unresolved) → `merge` (`merge_queue_gate.py enqueue`: auto-merge + squash + pinned HEAD) → `wait_merge_queue` (`merge_queue_gate.py status` every 2 minutes, up to 3 hours) → `merged` (`COMPLETE`).

| `status` phase | State | Next Action |
|---|---|---|
| `done` | `MERGED`, with at least one closing issue and all `CLOSED` | Comment merged and `COMPLETE` |
| `waiting` | In queue, auto-merge awaiting checks, or `MERGED` before closing issues reflect `CLOSED` | Keep waiting |
| `stopped` | Still `OPEN` with neither queue entry nor auto-merge (dequeued), closed unmerged, or `MERGED` with no `Closes` target | Comment and `ABORT` |
| `unknown` | Could not read state | Keep waiting (`ABORT` on limit) |
| (non-zero exit code) | Script itself failed | Immediate `ABORT` (`merge_queue_unfinished`) |

Auto-merge is never disabled on any path. If a PR merges from the queue after an `ABORT`, confirm goal completion via `takt_check_goal_completion`.

Every PR must close its target issue with `Closes`. `enqueue` refuses to queue any PR lacking a `Closes` target, comments the reason, and returns `ABORT` (maintainer decision; completing silently would leave unclosed issues behind). Goal PR bodies are generated from the `takt_complete_goal` summary (`src/infra/goals/pull-request.ts`). Because TAKT delivers no instruction or policy to the manager, the requirement to include `Closes #<issue>` in the summary is documented in the `merge` section of `config.yaml` and in design docs. Issue-targeted pipelines inject `Closes #<N>` automatically (`buildPrBody` in `src/infra/git/format.ts`).

`merge_queue_gate.py` was placed in `tools/merge-gate/` outside `legacy-workflow/`, alongside the existing `review_threads_gate.py` gate invoked from `legacy-workflow/`. This location was approved by the maintainer.

## Lessons Incorporated

Each lesson was placed in a single location: either the workflow-wide rule `fraktor-coding-rules` (injected in full) or `fraktor-porting-rules`.

| Lesson | Placement | Primary Source |
|---|---|---|
| Upstream is Pekko v2.0.0; prioritize semantics over speed; fix translatable divergences without asking | Porting rules (existing line) | `docs/decisions/pekko-semantics-first.md`, porting intake conventions |
| Track temporary divergences in an issue and add to `docs/pekko-differences.md` before merging | Porting rules | Four rules in `docs/pekko-differences.md` |
| Five-crate target architecture, four Port & Adaptor principles, `no_std` for `kernel` and `port` | Rule | "Purpose" in `docs/design/issue-931-crate-split.md` |
| No test-only logic in production code (including `cfg(test)` behavior toggles; no suppressions) | Rule (after `tests-location`) | Owner ruling 2026-12-04 (PR #995 body), #958. Permitted declarations align with `tools/syn-check/notes/tests-location.md`. `mod <name>_test;` and crate-root `extern crate std;` from #995 follow after #995 merges |
| Do not expand built-in `module-wiring` exceptions | Rule | `AGENTS.md`, `tools/syn-check/notes/module-wiring.md` |
| Ban `let _ =`, review-progress phrases, bare `#[allow]`, and `kernel` references to `adaptor` | Rule | `scripts/check_src_hygiene.py` |
| Quint and MBT for state/ordering fixes (1:1 mapping, broken-mutant counterexamples, action reachability, correspondence table, verification scope, first divergence per mutant, pre-fix failure) | Rule | Bug-fix and verification guidelines ("Quint and Model-Based Testing"), #980 |
| Reconcile the two test lists when running tests | Rule | `docs/design/ci-branch-run.md`, `issue-931` §9.7 |
| Never embed literal values resembling secrets | Rule | Porting intake conventions (secret handling) |
| Apache-2.0 headers; never write SPDX expressions containing MIT | Rule | Porting intake conventions (license headers) |
| Delete temporary files only under `mktemp`; cap heavy checks at 4 concurrent runs | Rule | Operational guidelines |
| Use PRs strictly for merging, enable auto-merge and keep it on, and confirm `MERGED` plus `CLOSED` issues before completion | Merge stage (enforced structurally) | Publishing/merging and approval guidelines |
| One branch is owned end-to-end from creation to merge | `config.yaml` merge comment (one `until: merge` task owns the branch end-to-end) | Porting intake conventions (branch ownership and parallel work) |

Discrepancy between summary and primary sources: the upstream reading command `git -C <pekko-clone> show v2.0.0:<path>` targets local developer worktrees. Because TAKT pipelines read the commit-verified upstream via `ledger/tools/pekko_baseline.py source-root` (`PEKKO_ORIGINAL_ROOT` or `pekko/`), that path was kept.

## Lessons Excluded

| Lesson | Reason |
|---|---|
| Write PR titles/headings in Japanese and include `Closes` / `Refs` in PR bodies | TAKT step agents do not create PRs; TAKT creates goal PRs from the `takt_complete_goal` summary, so PR creators (humans and managers) enforce this |
| Apply issue labels and file follow-up issues for leftovers | Step agents do not create issues; the goal owner files follow-ups from reports |
| Reference issues as `(#N)` in commits without closing keywords | TAKT creates commits (`allowGitCommit: false` in steps), so these assets cannot control commit message format |
| Run CI on `probe/<issue>-<name>` branches instead of opening probe PRs | Step agents neither push nor open PRs; gates requiring Rust builds abort with `rust_build_paused` while paused (#817) |
| Batch into one push after syncing `main`; do not edit PR body after green CI | Pushing and syncing are handled by TAKT's `sync_with_root` and `commit_and_push` |
| Split large work into MUST vs. optional, cap repeated PR reads at 3, prototype when unsure | Goal-planning decisions; rejection caps already exist in `loop_monitors` (3 for review, 5 for verify) |
| External orchestration-specific procedures (task dispatch, dedicated CLI commands, operator notifications) | Excluded from TAKT assets (by specification) |
| Inject rules into builtin `default` and `simple` workflows | `all_steps.rules` applies only to declared workflows and cannot reach builtins without copying them; kept `manager.workflows` as-is pending a decision to copy builtins |

## Verification

- All three workflows plus `merge-prepare` pass `takt workflow doctor` under an isolated global config containing only `language: ja`. `doctor` wrote only the isolated `runtime.yaml` (`version: 1`). Broken variants with nonexistent transitions or nonexistent rules were rejected by `doctor`.
- Differences between `merge-review-fix-simple-thread-gate.yaml` and the `0.77.0` builtin are limited to items (a)–(h) declared in its header, produced by applying scripted replacements to the builtin body.
- `python3 tools/merge-gate/merge_queue_gate_test.py` (22 tests) and `python3 tools/merge-gate/review_threads_gate_test.py` (6 tests) pass. All `gh` and `git` calls are mocked so no real PR is enqueued; fixtures were recorded read-only from #1003, #1005, and #995. Twelve mutations covering classification, enqueueing, HEAD matching, `Closes` verification, and resume enqueueing all failed the test suite. These two test files are not yet included in CI fast gates (#1023).
- Read-only `merge_queue_gate.py status --repo fraktor-io/fraktor-rs --pr <N>` returned `done` for #1003 and #1012, and `stopped` for #995.
- `uv run --with pyyaml python3 tools/takt-facets/knowledge_budget_test.py`, non-Cargo ledger tests reading `legacy-workflow/` (`goal_complete_gate_test.py`, `relocate_nodes_test.py`), and `pekko_baseline.py check-refs` all pass.
- End-to-end execution of a real goal (enqueue through `MERGED`) and workflows requiring Rust builds were not run.
