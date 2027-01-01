# GitHub workflow for issues, PRs, CI, and local checks

English | [日本語](github-workflow.ja.md)

This guide covers issues, PRs, reviews, CI, merges to `main`, and local checks in `fraktor-rs`.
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
- **Match work to an issue before starting.**
  - Search for an existing GitHub issue before starting any change, including CI and configuration changes. Open one if none covers the work.
  - Track unfinished work, out-of-scope items, deferred review findings, and checks still to run in an issue for the follow-up. Reuse an existing issue that covers the work. Record reproduction conditions and remaining checks, and link the original pull request with `Refs`.
  - Source: Owner (2026-12-03, #711; 2026-12-04).
- **Parent/child issues**: Fetch the child issue's numeric ID with `gh api repos/fraktor-io/fraktor-rs/issues/<child-number> --jq .id`. Register it under the parent via `gh api -X POST repos/fraktor-io/fraktor-rs/issues/<parent-number>/sub_issues -F sub_issue_id=<child-id>`, and verify with a `GET` request to the same endpoint. See the [GitHub Sub-issues API](https://docs.github.com/en/rest/issues/sub-issues).
- **Clickable links**:
  - When referencing a PR or issue, include a clickable link rather than only a bare number (for example, `[fraktor-io/fraktor-rs#123](https://github.com/fraktor-io/fraktor-rs/pull/123)`).
  - Source: Owner (2026-11-25).

### Warnings in changed areas

Contributors and bots must fix warnings in the changed area as part of each change. The rule covers existing warnings and every warning type. Examples, when reported by a check, include missing Rustdoc on public items, cyclomatic and cognitive complexity, and continuous integration or tool logic outside `xtask`.

1. Before editing, look for an issue covering the warning and reuse it. If none exists, open a focused issue for each fix that can be delivered independently. Track larger, independent cleanups in separate issues with named owners.
2. Coordinate the claim with the maintainers. In the issue body, name the contributor or bot doing the work, the affected paths and symbols or workflow steps, and the working branch.
   Add `inprogress`, then reread the issue and check other claims and reservations. Each area has one owner across warning types. If claims overlap, leave them intact and ask the maintainers to designate a single owner. Confirm sole ownership before editing.
3. After the fix, run the usual lint check that reported the warning and confirm that the warning is gone. Correct the cause and keep the existing lint checks in force. Do not suppress warnings, grant exemptions, or add a warning baseline. The rule applies to the changed area without a repository-wide zero-warning requirement. Pull requests already open when the rule takes effect do not need a new before-and-after comparison of all warnings.
4. Remove `inprogress` when the work is complete or the claim is withdrawn. For a handoff, confirm that the outgoing owner has stopped work and that any reservation to resume it has been canceled.
   Update the issue body with the incoming owner and branch. Confirm the updated claim before the new owner starts.

## 2. PR Creation, Language, and Commits

- **PR language policy**:
  - Write PR titles, headings, descriptions, drafts, comments, reviews, and replies in English per [AGENTS.md](../../AGENTS.md#repository-language-commit-and-pull-request-rules) (historically Japanese was used before the repository-wide English localization policy). Keep code identifiers, CLI commands, outputs, URLs, and upstream citations verbatim.
  - Rust doc comments (`///` and `//!`) must be written in English (`syn-check` `rustdoc`).
  - Source: Owner (2026-11-28, 2026-12-04; updated by `AGENTS.md`).
- **PR purpose and draft status**:
  - Open PRs only to merge them. Do not open PRs purely for probing, RED confirmation, benchmarking, or experiments.
  - Keep work-in-progress or unmergeable PRs in draft state; never mark them ready for review prematurely.
  - Source: Owner (2026-12-04).
- **Issue links in the pull request body.** A pull request can address multiple issues. A feature or fix can include [warning fixes in the changed area](#warnings-in-changed-areas). Link each issue the pull request addresses.
  - Use `Closes #<N>` for each issue the pull request fully resolves.
  - Use `Part of #<N>` for each issue the pull request addresses in part. Keep that issue open for the remaining work.
- **Finalize the PR body at `gh pr create` time**:
  - Editing a PR body after creation can interfere with CI triggers or required check rollups (#1210, #1221, #1251). If edits are needed, make them before the next push, and do not edit the PR body after CI turns green. If an edit stalls CI, push a new `HEAD` commit once without touching the body again.
  - If `Bug PR MBT evidence` fails on shift-left formatting, fix the body per [Bug Shift-Left](testing-and-verification.md#4-bug-shift-left). Rerun the failed jobs for the current `HEAD` with `gh run rerun <run> --failed`.
  - Source: Development log (2026-11-28, 2026-12-05; #785, #1210, #1221).
- **Rerun all jobs when `check` fails**:
  - When a run needs its `check` job again, rerun every job with `gh run rerun <run>`, not only the failed ones. `check` accepts a receipt from `check-lints`, `check-lints-build`, or a shard of `check-tools` only if it was recorded in the same run attempt. `--failed` keeps the old receipts of the jobs that passed, so `check` fails again with `incorrect producer or failed <lane> receipt`.
- **Commit messages and code comments**:
  - Reference issues in commit messages as `(#N)`. Use closing keywords only in the pull request body for fully resolved issues.
  - Never record review progress in code comments; record it in design docs or the PR discussion.
  - Source: Repository guidelines (`AGENTS.md`, `docs/guides/coding-rules.md`).
- **Push in one consolidated batch**:
  - Batch fixes and push once instead of pushing piecemeal commits. Before opening a PR or pushing, check for conflicts against the latest `origin/main` with `git merge-tree`.
  - Source: Design review (2026-11-27), development guidelines (2026-12-05).

## 3. Handling Reviews and Resolving Threads

For local verification of review replies, see the [Rule-to-Enforcement Mapping](../../AGENTS.md#rule-to-enforcement-mapping).

- **Order of operations: fix -> verify -> push -> reply and resolve**:
  - Push the fix before you reply and resolve the thread. Resolving the last thread too early can let GitHub merge the previous `HEAD` without the fix.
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
  - If a required check fails, inspect the job log and fix the failure. See [Merging to main](#5-merging-to-main) for the required checks.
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

- Test changes under conditions that actually exercise the modified path. Record the jobs, elapsed time, and timeout in the PR body. If a job takes more than 80% of its time limit, review the check scope or time budget.
- Run new blocking checks against open PRs. Fix affected PRs or decide how to handle them first. When removing a check, state in the PR body which path still covers it.
- Land changes to the same CI path one PR at a time. Compare failures before and after the change. First verify that your analysis detects known past failures.

## 5. Merging to main

Once a PR is ready for review, it can merge into `main` when all required checks pass, all review conversations are resolved, and there are no conflicts. If auto-merge is enabled on the PR, GitHub merges it automatically once it meets these conditions.

Branch protection applies to administrators and requires the following checks on the PR and, while the merge queue is enabled, on the merge group.

- `Fraktor CI Gate`
- `Lean Verify Gate`
- `Run CI / check-tests`
- `Run CI / check-lints`
- `Run CI / fast-gates`
- `PR readiness`

The `main merge queue` ruleset (`29422058`) can be enabled or disabled without changing the workflows:

- **Disabled (current default):** the required checks run on the `pull_request` event, including `ready_for_review`; `PR readiness` is published on PR heads by the five-minute reconcile sweep. Auto-merge or the merge button lands the PR directly once the checks pass.
- **Enabled:** each `merge_group` entry runs the same required checks on the queue's tree (`main` plus the queued PRs). `Main PR CI` provides `Fraktor CI Gate` and the three `Run CI` checks, `Lean Verify` provides `Lean Verify Gate`, and the `merge-group` job of `pr-readiness.yml` publishes `PR readiness` on `merge_group.head_sha`. Later `reconcile` runs (`workflow_run`, `push`, and `schedule`, from the same trusted `main` binary) also refresh `PR readiness` on active merge group heads if a review thread opens or a conflict appears while the PR waits in the queue (#1811). `Main PR CI` skips `quint-parts` and `quint` on `merge_group` (#959); PR runs still run the MBT part, and the hourly run on `main` runs the full Quint suite. Docs CI, Bug PR MBT, Requirements trace, PR readiness tests, and Merge Group Sweep also run on `merge_group`.

Branch protection does not require an up-to-date branch. Merge `main` into the PR branch only to resolve a conflict or fix a check failure caused by a change on `main`.

1. Run `git fetch origin main` and then `git merge-tree --write-tree origin/main HEAD` to check for conflicts.
2. If an update is necessary, merge `origin/main` and resolve any conflicts. For conflicts in `docs/design/issue-206-file-origin.tsv`, keep the version from `main`.
3. Run the affected checks and push once.
4. Confirm that `gh pr view <N> --json headRefOid` shows the commit you pushed.

Handle CI failures, review feedback, and conflicts until `gh pr view <N> --json state` shows `MERGED`.

## 6. Local Verification and Workspace Hygiene

- **Pre-PR local verification**: Before opening a new PR, run only light checks locally: fmt, clippy, the tests you touched, `quint test` and Apalache for changed `.qnt` files, and Lean extraction regeneration when Rust under a Lean target changes. For documentation-only changes, run `bash scripts/check_fast_gates.sh`. `bash scripts/check_pr.sh` runs this light set. Heavy checks (`scripts/check_pr.sh --full`, the Lean proof check) run in PR CI once the PR is Ready. A Draft into `main` runs only Bug PR MBT, the changed-spec Quint check, and the review checks. Open the PR as a draft and check these results before review. See [Pre-PR Verification](enforcement.md#pre-pr-verification).
- **Fixing an open PR**: Before pushing, run targeted tests for the changed areas (`cargo test`, `quint test` for modified specs, Lean extraction regeneration when Rust under a Lean target changed) plus diff-scoped `check_fast_gates.sh`. Verify full PR checks in CI after pushing.
- **Heavy checks run in PR CI**:
  - Run Lean extraction regeneration (Charon, Aeneas) through `tools/lean/scripts/build.sh` or the target's `extract.sh`. It takes one machine-wide lock, so a second Lean run waits for the first. The Lean proof check (`lake build`, axiom audit) runs in PR CI once the PR is Ready, not locally (#632). Run `quint verify` (Apalache) for a changed `.qnt` with a time limit (`timeout 300 ...`). Never leave heavy background processes running.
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
