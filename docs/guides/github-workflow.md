# GitHub Workflow: Issues, PRs, CI, Merge Queue, and Local Verification

English | [日本語](github-workflow.ja.md)

This guide defines the shared rules for GitHub operations (Issues, PRs, reviews, CI, and the merge queue) and local verification in `fraktor-rs`.
For exact local and CI verification commands, see the [Rule-to-Enforcement Mapping](../../AGENTS.md#rule-to-enforcement-mapping).

## 1. Issue Creation and Management

- **Follow issue templates strictly**:
  - For bugs, use the exact heading names and order from [.github/ISSUE_TEMPLATE/bug_report.md](../../.github/ISSUE_TEMPLATE/bug_report.md).
  - For features, improvements, tests, design, and documentation, use the exact heading names and order from [.github/ISSUE_TEMPLATE/enhancement_request.md](../../.github/ISSUE_TEMPLATE/enhancement_request.md).
  - Do not substitute custom headings. Fill empty sections with `(none)`. After creating an issue, inspect its headings with `gh issue view`.
  - Source: Owner (2026-12-05, 2026-12-06).
- **Labels are required**:
  - Bug issues must carry `bug` plus one of `severity:critical`, `severity:major`, or `severity:minor`. Apply `regression` only when previously working behavior broke, not for initial porting discrepancies.
  - Other issues must carry appropriate existing labels such as `test` (tests, MBT, negative controls, RED), `ci`, `architecture` (crate structure, dependency direction), `enhancement`, `documentation`, `question`, or `ledger-*`.
  - Source: Owner (2026-12-04, 2026-11-29).
- **Milestones are required**:
  - `2: Classic Actor: Pekko Parity` (actor porting, bugs, MBT)
  - `3: Foundation: Crate Architecture, CI, Verification & Docs` (crate structure, CI, verification infrastructure, docs)
  - `4: Typed Actor: Pekko Parity`
  - `5: Stream: Pekko Parity`
  - `6: Remote: Pekko Parity`
  - `7: Examples & Samples`
  - `8: WebAssembly (Wasm) support`
  - `9: CI Tooling: Rust xtask, Quint, MBT & Lean 4`
  - Attach a milestone with `gh issue create --milestone <title>` or `gh issue edit <N> --milestone <title>` using the exact repository milestone title.
  - Source: Owner (2026-12-05).
- **Pre-work issue matching and splitting follow-ups**:
  - Even for CI or configuration changes, match an existing GitHub Issue before starting work (or open one) and include `Closes #<N>` in the PR body.
  - Any leftover work, out-of-scope item, deferred review comment, or unmeasured check must be tracked in a new GitHub Issue (with reproduction conditions, remaining checks, and `Refs` to the original PR) rather than left only in notes.
  - Source: Owner (2026-12-03, #711; 2026-12-04).
- **Parent/child issues**: Fetch the child issue's numeric ID with `gh api repos/fraktor-io/fraktor-rs/issues/<child-number> --jq .id`. Register it under the parent via `gh api -X POST repos/fraktor-io/fraktor-rs/issues/<parent-number>/sub_issues -F sub_issue_id=<child-id>`, and verify with a `GET` request to the same endpoint. See the [GitHub Sub-issues API](https://docs.github.com/en/rest/issues/sub-issues).
- **Clickable links**:
  - When referencing a PR or issue, include a clickable link rather than only a bare number (for example, `[fraktor-io/fraktor-rs#123](https://github.com/fraktor-io/fraktor-rs/pull/123)`).
  - Source: Owner (2026-11-25).

## 2. PR Creation, Language, and Commits

- **PR language policy**:
  - Write PR titles, headings, descriptions, drafts, comments, reviews, and replies in English per [AGENTS.md](../../AGENTS.md#repository-language-commit-and-pull-request-rules) (historically Japanese was used before the repository-wide English localization policy). Keep code identifiers, CLI commands, outputs, URLs, and upstream citations verbatim.
  - Rust doc comments (`///` and `//!`) must be written in English (`syn-check` `rustdoc`).
  - Source: Owner (2026-11-28, 2026-12-04; updated by `AGENTS.md`).
- **PR purpose and draft status**:
  - Open PRs only to merge them. Do not open PRs purely for probing, RED confirmation, benchmarking, or experiments.
  - Keep work-in-progress or unmergeable PRs in draft state; never mark them ready for review prematurely.
  - Source: Owner (2026-12-04).
- **Finalize the PR body at `gh pr create` time**:
  - Editing a PR body after creation can interfere with CI triggers or required check rollups (#1210, #1221, #1251). If edits are needed, make them before the next push, and do not edit the PR body after CI turns green. If an edit stalls CI, push a new `HEAD` commit once without touching the body again.
  - If `Bug PR MBT evidence` fails on shift-left formatting, fix the body per [Bug Shift-Left](testing-and-verification.md#4-bug-shift-left). If the PR is not in the merge queue, rerun the failed run for that `HEAD` via `gh run rerun <run> --failed`.
  - Source: Development log (2026-11-28, 2026-12-05; #785, #1210, #1221).
- **Commit messages and code comments**:
  - Reference issues in commit messages as `(#N)` without closing keywords such as `Closes` (put `Closes #<N>` in the PR body instead).
  - Never record review progress in code comments; record it in design docs or the PR discussion.
  - Source: Repository guidelines (`AGENTS.md`, `docs/guides/coding-rules.md`).
- **Push in one consolidated batch**:
  - Batch fixes and push once instead of pushing piecemeal commits. Before opening a PR or pushing, check for conflicts against the latest `origin/main` with `git merge-tree`.
  - Source: Design review (2026-11-27), development guidelines (2026-12-05).

## 3. Handling Reviews and Resolving Threads

For local verification of review replies, see the [Rule-to-Enforcement Mapping](../../AGENTS.md#rule-to-enforcement-mapping).

- **Order of operations: fix -> verify -> push -> reply and resolve**:
  - Branch protection requires all review conversations to be resolved. Resolving threads before pushing fixes lets the PR enter the merge queue on the old `HEAD` and squash without the fix (#1258, #1298, #1321). Always push first, then reply and resolve.
  - Source: Incident prevention (2026-12-06, #1340).
- **Reply format for resolved threads**:
  - When you fixed the issue, start with a fix keyword (`Fixed`, `Resolved`, `Addressed`, `Updated`, `Implemented`, `Applied`, or legacy Japanese equivalents) and cite the pushed commit SHA in the first sentence. Explain the fix and verification result in the following sentences.
  - When no code change is needed, start with an explanation keyword (`Acknowledged`, `Confirmed`, `Verified`, `Explained`, `Kept as-is`, `No change`, `Out of scope`, `Deferred`, or legacy Japanese equivalents). Cite the follow-up issue number if deferred.
  - Source: CI check introduction (2026-12-07, #1484, `scripts/check_thread_fix_commits.py`).
- **Replying to bot summaries and top-level comments**:
  - Expand review bodies and summaries from CodeRabbit, Cursor Bugbot, and other bots to verify the target `HEAD` and every finding. Even without an inline thread, reply after pushing the fix with a link to the original finding and the fix commit SHA.
  - Deleting bot comments to bypass review gates is prohibited.
  - Source: Development log, owner, and reviewers (2026-11-26, 2026-12-05, 2026-12-06; #1169, #1204).

## 4. CI, Branch CI, Probe Branches, and API Rate Limits

- **Respond immediately to required check failures**:
  - When a required check (`Fraktor CI Gate`, `Lean Verify Gate`, the `Run CI` jobs, or `PR readiness`) fails, inspect the failing job log and fix it.
  - Source: Owner (2026-11-26, PR #222).
- **Probe branches and branch CI**:
  - Do not create `probe/*` branches solely to confirm pre-fix RED failures (owner directive, 2026-12-05). Fixes touching state transitions, ordering, locking, reentrancy, or concurrency must include a Rust MBT replay and negative control (rejecting a mutated/pre-fix version) in the same PR ([docs/guides/testing-and-verification.md](testing-and-verification.md) §3). Stateless fixes use regular regression tests (see [docs/design/ci-branch-run.md](../design/ci-branch-run.md)).
  - If you must trigger branch CI before opening a PR (`gh workflow run ci.yml --ref <branch>`), avoid `jobs=all` by default; narrow it to a single job with `-f jobs=<job-name>`. When re-running the same `jobs` on the same branch, cancel older runs and keep only the latest (do not cancel runs for different `jobs`). For crate splits that compare test lists via `scripts/compare_test_runs.py`, use `jobs=all` as described in [docs/design/ci-branch-run.md](../design/ci-branch-run.md).
  - Delete working branches once their PR merges.
  - Source: Owner (2026-12-05), development log (2026-12-05), `docs/design/ci-branch-run.md`.
- **GitHub API rate limit hygiene**:
  - Use an interval of at least 120 seconds with `gh pr checks --watch` or `gh run watch` (do not use the default 10-second interval).
  - Never call `gh` in a tight polling loop. Batch reads with GraphQL where possible.
  - On HTTP 403 (rate limit), check the reset timestamp via `gh api rate_limit` and do not retry until after reset.
  - Source: Development log (2026-12-05, preventing REST 5,000/hour exhaustion).

### Changing CI Checks

- Test changes under conditions that actually exercise the modified path. When modifying merge-queue checks, verify an uncached run on the same runner type. Record the executed jobs, elapsed time, and timeout limit in the PR body. If elapsed time exceeds 80% of the limit, reconsider the check scope or time budget.
- Run newly added PR-blocking checks against diffs in the merge queue and currently open PRs. Fix affected PRs or decide how to handle them first. When removing a check, state in the PR body which path still covers it.
- Land changes to the same CI path one PR at a time. Compare 10 merge groups before and after the change and count queue-eviction reasons. Verify first that your counting tool detects known historical failures. See [Validation Plan for Doc-Diff CI Changes](../design/ci-md-only-skip-design.md#7-規則-a-の伺い経路ごとに-1-本).

## 5. Merge Queue and Auto-Merge

- **Never disable auto-merge**:
  - Enable `gh pr merge <N> --auto --squash` immediately after opening a production PR (do not wait for green CI).
  - Never run `gh pr merge --disable-auto`, even if asked to hold, wait, or pause.
  - Source: Owner (2026-12-04).
- **When to merge `main` into a PR branch**:
  - Because the merge queue runs `merge_group` CI against the combined `main` + PR state, do not merge `main` into the PR branch merely because `main` advanced. Merge `main` only when a conflict (`DIRTY` or `UNMERGEABLE`) occurs.
  - Source: Owner (2026-12-06).
- **Recovering from a merge-queue conflict (`UNMERGEABLE`)**:
  1. Check with `git merge-tree` whether `origin/main` actually conflicts, because a failing preceding PR can cause a transient `UNMERGEABLE` state.
  2. Pushes are rejected while a PR is queued, so dequeue it via GraphQL `dequeuePullRequest` (dequeuing to fix a conflict is not subject to the auto-merge prohibition).
  3. Merge the latest `origin/main` to resolve conflicts (keep `main`'s version of `docs/design/issue-206-file-origin.tsv`), run verification, and push once.
  4. Confirm the updated `HEAD` via `gh pr view <N> --json headRefOid`, then re-enable `gh pr merge <N> --auto --squash`.
  - Source: Development log (2026-12-06, #1297, #1320).
- **PR ownership**: Own the PR through CI failures, follow-up review comments, and conflicts until zero unresolved threads remain and the PR enters the merge queue. Verify either a merge-queue entry or `MERGED` status on GitHub.

## 6. Local Verification and Workspace Hygiene

- **Pre-PR local verification**: Before opening a new PR, run only light checks locally: fmt, clippy, the tests you touched, `quint test` and Apalache for changed `.qnt` files, and Lean extraction regeneration when Rust under a Lean target changes. For documentation-only changes, run `bash scripts/check_fast_gates.sh`. Heavy checks (the full `scripts/check_pr.sh`, the Lean proof check) run in PR CI: open the PR as a Draft and run `gh pr ready` once CI is green. See [Pre-PR Verification](enforcement.md#pre-pr-verification).
- **Fixing an open PR**: Before pushing, run targeted tests for the changed areas (`cargo test`, `quint test` for modified specs, Lean extraction regeneration when Rust under a Lean target changed) plus diff-scoped `check_fast_gates.sh`. Verify full PR checks in CI after pushing.
- **Heavy checks run in PR CI**:
  - Run Lean extraction regeneration (Charon, Aeneas) through `tools/lean/scripts/build.sh` or the target's `extract.sh`. It takes one machine-wide lock, so a second Lean run waits for the first. The Lean proof check (`lake build`, axiom audit) runs in Draft PR CI, not locally (#632). Run `quint verify` (Apalache) for a changed `.qnt` with a time limit (`timeout 300 ...`). Never leave heavy background processes running.
  - For long waits, detach with `nohup ... > <log> 2>&1 &`, and terminate only the specific PID you launched (`pkill -f` is prohibited because it can kill processes in other worktrees).
  - Source: Owner and reviewers (2026-12-06, 2026-12-07), incident prevention (2026-12-03).
- **`target/` and `CARGO_TARGET_DIR`**:
  - Do not use a shared `CARGO_TARGET_DIR` (`unset CARGO_TARGET_DIR`); use the worktree-local `target/` directory (a shared directory leaks into temporary crates such as `verify_green_test.py` and causes failures).
  - On macOS, `check_pr.sh` removes the worktree's build output after completion unless another `check_pr.sh` is running in the same worktree. When running `cargo test` concurrently in the same worktree, set `FRAKTOR_CHECK_PR_KEEP_TARGET=1`.
  - When build outputs are kept, delete `target/`, `tools/*/target`, and `tools/*/*/target` once all commands using them finish.
  - Source: Owner (2026-12-05, 2026-12-06).
- **Safe deletion commands**:
  - Scripts that delete temporary files during experiments, reproductions, or benchmarks must run under `set -euo pipefail`, create `T=$(mktemp -d) || exit 1`, and only delete absolute paths under that directory (e.g., `rm -rf "${T:?}/..."`).
  - Source: Design review (2026-11-29, `docs/guides/coding-rules.md`).

## 7. Verifying Performance Improvements

For Actor performance improvements, run 5 alternating before/after measurements on the same machine and conditions. `bash scripts/bench_actor_compare.sh` runs the benchmarks; run it on a machine with no other heavy work running. Include the results and conditions for `ping_pong`, `tell_throughput`, `mpsc_contention`, and `spawn_lifecycle` in the PR body. After merge, re-measure on `main` against other Actor implementations. See [Actor Comparison Benchmark Script](../../scripts/bench_actor_compare.sh).
