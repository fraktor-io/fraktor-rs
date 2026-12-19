# Finding gaps between Quint specifications and Rust MBT

English | [日本語](./qnt-gap-check.ja.md)

> **Current mechanisms (`main`, 2026-12-19).** The merge queue ruleset for `main` can be enabled or disabled. When it is disabled, a pull request lands by auto-merge (`gh pr merge --auto --squash`) once its required checks are green and every conversation is resolved; when it is enabled, the `merge_group` runs this document describes check the queue's tree. Which runner each job uses for each event is rendered from the routing table by `xtask workflow-route render` (#1319). The heavy checks run on `main` once an hour (the `ci.yml` and `lean-verify.yml` schedules), and the platform jobs (Windows, `id-allocator`, and the macOS row of the link check) run only in the 03:17 UTC run; while GitHub delivers those schedules sparsely, an hourly `workflow_dispatch` run on `main` stands in (#1349). Lean Verify reads one file per target, `tools/lean/targets/<Name>.json`.
>
> **Issue numbers.** References written `legacy-N` are issue or pull request numbers from the tracker used before this repository was re-created on 2026-12-14. They do not resolve here and are kept only as labels.

## Decide required behaviors up front

Among stopping, stash, FSM, supervision, termination hooks, and dead letters, register paths whose observable outcome changes with ordering, interruption, retries, or notification counts in a small target list up front. For example, starting a termination hook and handling a stop while waiting for that hook's response belong on separate rows. Ground each row in either an upstream Pekko case or a bug issue being fixed.

| Target list source | Required details | Initial scope |
|---|---|---|
| Upstream case from a ledger node | Ledger `id`, Pekko baseline tag and case name, preconditions, operations, and expected results | Paths that map cleanly to upstream cases, such as termination callback order in `ActorSystemSpec` |
| Bug issue ID | Issue number, fixed path, preconditions, operations, and expected results | A small selection from legacy-877 category B and partially specified category A; also used for paths hard to identify by class alone, such as termination during receive or stopping while awaiting hooks |

Each row carries the expected `.qnt` path, module name, and replay ID from the mapping table. Rows checked by a named `run` also record that `run` name. A replay ID points to the Rust source, test name, and CI execution location. Expected paths and behaviors can be registered before a spec exists. When multiple targets share one model or replay test, specify the path per target ID.

| Example target | Expected spec and path | Rust replay and CI |
|---|---|---|
| legacy-708: calling `terminate` during receive so `post_stop` runs after receive returns | `terminateFromReceiveTest` in [`terminate_from_receive.qnt`](../../crates/fraktor-actor/specs/terminate_from_receive.qnt) | `terminate_from_receive_replay` in `crates/fraktor-actor/tests/terminate_from_receive_replay_test.rs`; `cargo test --workspace` in `check` |
| legacy-634: `StopChild` while `/system` awaits termination hooks | Proposal to add a dedicated `run` to [`system_termination.qnt`](../../crates/fraktor-actor/specs/system_termination.qnt) (provisionally `stopChildWhileWaitingForHooksTest`) | Proposal to add the path to `system_termination_runs_replay_on_the_system` in `crates/fraktor-actor/tests/system_termination_mbt_test.rs`; `cargo test --workspace` in `check` |
| Upstream `ActorSystemSpec.scala` lines 215-235: invoke termination callbacks once each in reverse registration order | Proposal to add `callbacksRunInReverseOrderTest` to `system_termination.qnt` | Proposal to replay the added `run` in `system_termination_runs_replay_on_the_system`; `cargo test --workspace` in `check`. [Ledger node](../../ledger/nodes.yaml#L1144), legacy-883 |

In the initial review, read expected outcomes from the upstream case or issue and pick target paths. When unsure whether modeling is needed, follow the A/B/C criteria from legacy-877. Deletions of target IDs appear in the diff against the baseline so reviewers verify any replacement target or retirement reason. legacy-708, legacy-877, legacy-882

## Existing checks and tables on `main`

Survey baseline: GitHub `main` at `3a410031dc3fe2e13c2e8a668a8536a66fc04c9e`. Running `git ls-tree -r --name-only <commit>` lists 45 files matching `crates/*/specs/*.qnt` (41 in `actor`, 4 in `testkit`), plus 6 under `docs/design/`.

| Check or record | What it detects and covers |
|---|---|
| [`scripts/quint-check-specs.sh`](../../scripts/quint-check-specs.sh) and `quint` in [`ci.yml`](../../.github/workflows/ci.yml#L128) | Checks types, `run` names and counts, and short `invariant` simulations for glob-matched specs; fails if the glob is empty. If one spec disappears and the rest pass, it cannot detect the missing behavior. |
| [`quint-verify/`](../../quint-verify) and [`quint-verify.yml`](../../.github/workflows/quint-verify.yml) | Registers 13 `.qnt` files. Apalache selects specs by diff and reverse imports on PRs, and checks all registered specs weekly and on manual dispatch. The shared action errors if a selected file is missing, while unregistered `.qnt` files or paths removed from the manifest need a separate signal. [Shared action implementation](https://github.com/j5ik2o/ci/blob/e6ce08875c4739bdb65e8cb88fa7e376c135471a/actions/quint-verify/run_verify.py) |
| [`quint_run_fixtures.py --check`](../../scripts/quint_run_fixtures.py) and fixture check in [`ci.yml`](../../.github/workflows/ci.yml#L202) | Compares regenerated JSON from fixed `run` definitions and registered mutants for each spec module in [`scripts/quint_fixtures/`](../../scripts/quint_fixtures/). Fails on missing spec paths, missing `run` definitions, missing outputs, or mismatched outputs. Separate scripts `terminate_from_receive_traces.py --check` and `execution_permit_traces.py --check` check individual specs. Removing a module from `scripts/quint_fixtures/` drops it from batch checks, and Rust test names and triggers are not inspected. |
| [Ledger and checks](../../ledger/README.md) | `nodes.yaml` tracks Pekko test classes and ported cases; `capabilities.yaml` tracks TestKit vocabulary. `report_ledger_1to1.py` checks upstream cases against Rust tests; `main` has no ledger fields or checks requiring `.qnt` or MBT. |
| Mapping table in legacy-739 and inventory in legacy-877 | legacy-739 records per-spec replays and CI jobs; legacy-877 records fixed paths and negative controls per bug issue. Prior survey `rust-build-pause.json` (`notify_on_resume`) left replays for `fsm_timing`, `test_fsm_ref`, and `console_reporter` unfinished, and `main` lacked continuous verification across all specs and bug PRs. Update (2026-12-06): those 3 replays landed on `main` in legacy-1097, legacy-1107, and legacy-1138, completing legacy-877's closing reconciliation so this PR closes legacy-877. Three items remain tracked separately: legacy-1419 (8 FSM items) and legacy-1420 lack Rust negative controls rejecting the pre-fix behavior; legacy-1421 lacks a `.qnt` spec, Rust replay, and negative control for scheduler deadline dispatch order. Bug PR declarations are checked by `scripts/bug_pr_mbt.py` in section (2) below. |

## (1) Checking replays against the mapping table

Add `mbt-replays.json` keyed by Git-tracked paths under `crates/*/specs/*.qnt`, with one row per spec. Rust MBT means a test that replays a Quint trace against the implementation and compares state or outputs. One row may list multiple replays, each carrying a stable ID, Rust source path, `package` or standalone `manifest`, test target, fully qualified test name, and CI `job` and `step`. Fixture replays also record `generator` and `fixture` paths, and named-run replays record the `run` name. The target list candidate is `ledger/mbt-targets.json`, holding target ID, rationale, expected spec and path, and replay ID.

Registry storage moved to one file per entry (`ledger/mbt-targets/`, `mbt-replays/`, `quint-verify/`) in legacy-1341, and the monolithic files were removed in legacy-1417. Read `mbt-replays.json`, `ledger/mbt-targets.json`, and `quint-verify.json` in this document as the combined view of those directories. [issue-1341-registry-split.md](issue-1341-registry-split.md)

Verification reports identify where each gap originates:

- **Spec scan vs. mapping table.** Detects unregistered specs, rows pointing to missing files, rows without a positive replay, test names missing Rust declarations, and tests not selected by the declared CI job. Deleting a `.qnt` and its row together is caught via target-list references or baseline comparison.
- **Target-list requirements.** Checks the expected `.qnt`, specified `run`, and the mapping entry replaying that `run`. Distinguishes a missing path inside an existing file from a missing file. For fixed fixtures, verifies the generated `run` or fixture key.

Initial entries come from the legacy-739 table and comments plus legacy-877 fix-path records, verified against real `main` paths and CI logs. [`Main PR CI` run 47224404671](https://github.com/fraktor-io/fraktor-rs/actions/runs/47224404671)

| CI entry point | Verified examples |
|---|---|
| Normal workspace tests in `check` | `terminate_from_receive_replay` in `tests/terminate_from_receive_replay_test.rs`, and `termination_callback_end_replay_terminate_from_a_callback` in `tests/termination_callback_end_replay_test.rs` |
| `--lib _mbt_test:: -- --ignored` in `quint` (separate runs for `actor` and `testkit`) | `kernel::executor::executor_value::tests::bounded_stash_mbt_test::bounded_stash_matches_quint_spec` in `crates/fraktor-actor/src/kernel/executor/bounded_stash_mbt_test.rs` (`ignored` in `check`, `ok` in `quint`) |
| `--test actor_selection_ask_mbt -- --ignored` in `quint` | `replies_across_clock_replacement` in `crates/fraktor-actor/tests/actor_selection_ask_mbt.rs` (generated by `#[quint_test]`) |
| Standalone manifest in `no-std-reentry` (default and `--features std`) | `same_thread_reentry_is_reused` in `tools/no-std-reentry-verify/tests/execution_permit_mbt.rs` (passes in both default and `std`) |

Local Python checks inspect source paths and declarations, reusing [`ledger_rust_source.py`](../../ledger/tools/ledger_rust_source.py) for normal `#[test]` functions. Tests generated by `#[quint_test]` or gated by features are verified against the actual test list selected by CI.

The list is captured from the test binaries built with the exact same Cargo arguments, features, and targets as test execution. Cargo `compiler-artifact` identifies package and target, and `--list` runs with the same libtest filter. Normal runs exclude names listed by `--list --ignored`; `--ignored` runs select them. Per-step lists are collected as job outputs, failing `Fraktor CI Gate` if a declared test name or list is missing. Execution and listing share identical arguments in CI. [Cargo target selection](https://doc.rust-lang.org/cargo/commands/cargo-test.html#target-selection), [libtest filters](https://doc.rust-lang.org/rustc/tests/), [`ignore` implementation](https://github.com/rust-lang/rust/blob/1.91.0/library/test/src/lib.rs#L499-L510)

[`mbt_test_selection.py`](../../scripts/mbt_test_selection.py) implements this. Relevant steps in `check`, `quint`, `no-std-reentry`, and `kernel-no-std` wrap `cargo test` with this script's `run` subcommand so arguments are written once. Each job ends with `MBT replays are selected`, checking mapping rows targeting that job against the captured lists. Each row records `package` (or `manifest` for crates outside the workspace), `target`, full libtest `test` name, `job`, and `step`. If a step builds the same target across multiple commands, all of them must select the test. Unselected rows, missing lists, or list-capture failures fail the job and `Fraktor CI Gate`. Rows carrying `selection_tracking_issue` report known gaps with their tracking issue without failing the job. Rows targeting jobs that do not collect lists (such as `windows`) are rejected up front. After splitting `fraktor-actor-kernel` (legacy-950 S10-3), kernel unit tests no longer build under `cargo test --workspace` and run only via `tools/kernel-source-tests` in `kernel-no-std`, so kernel replays (`system-replay-tail`) point to `kernel-no-std`.

Name matching proves only the link between target, declaration, and CI selection; semantic gaps remain possible if a test checks a different behavior in the same file. Update the mapping table in the same PR as any file, fully qualified name, or step rename. Report known gaps with tracking issues, enforce on new gaps and regressions of satisfied paths first, and require positive replays for all specs once existing gaps close.

### Randomized replays link target operations to observations

For each target ID, record preconditions, operation order, and the state or output Rust replay compares in `evidence.operation` and `evidence.observation` inside `ledger/mbt-targets.json`. For example, legacy-430 reads dead letters through a stopped actor's handle while another thread drives the system: the model expects the read to succeed while the drive permit stays on the other thread, and Rust replay checks the read response.

Randomized replays satisfy positive coverage when CI proves Rust executed the operation under its preconditions and compared the specified state or output. Record the reach-count assertion or reached step and comparison in `evidence.reach.detail`, and link the confirming CI job in `url`. For seed-reproducible runs, record `seed`, `samples`, and `steps` so the CI commit pins both spec and Quint versions. For fixed traces, record the file in the mapping table and the trace key in `evidence.reach.fixture_key`. Rows verified purely by randomized replay may omit `run`.

If current replay cannot set up preconditions, cannot observe the expected delta, or cannot guarantee and reproduce the path in CI, extend replay inputs or observations and verify the path with a named `run` or fixed fixture. Increasing sample counts alone does not prove the target path executed. legacy-739, legacy-1088

### Negative controls link to the target ID where divergence was observed

Store separate evidence records under each target row's `evidence`. Every record carries the target ID in `target`, the diverging step and delta in `detail`, and either a CI job URL (`https://github.com/fraktor-io/fraktor-rs/actions/runs/<run>/job/<job>`) or a commit-pinned file URL (`https://github.com/fraktor-io/fraktor-rs/blob/<40-hex-SHA>/<path>`) in `url`. Issue and PR pages do not prove results, and `scripts/mbt_registry.py check` (fast gates) rejects other URL shapes.

| Key | What to record |
|---|---|
| `quint` | Violated `invariant` plus the detecting `run` or randomized reproduction parameters. A passing `expect(not(...))` asserting that violation also qualifies. |
| `rust` | Replay ID (`replay`) of the test rejecting the mutant trace, plus `fixture_key` for fixed mutant traces. The test must check the observed delta at the target step. |
| `before_fix` | Pre-fix implementation or revert `commit` where positive replay failed with the expected delta, naming the failed test and log. When not running pre-fix code in CI, cite the negative-control `replay` (and `fixture_key` for fixed traces) that rejects a mutant modeling the pre-fix behavior; `replay` and `fixture_key` must match the target's `rust` evidence so a positive replay cannot be mistaken for a negative control. |

A passing mutant-rejection test alone does not prove the test failed on the pre-fix implementation. Rather than creating RED probe branches, PRs demonstrate bug detection via same-PR negative controls (owner decision, 2026-12-05). `before_fix` may therefore cite a negative control rejecting a mutant that models the pre-fix behavior, with `detail` explaining which pre-fix behavior the mutant represents plus the rejecting step and delta. Reports label `replay`-backed evidence as "shown via negative control" to distinguish it from pre-fix runs. Bugs whose pre-fix behavior cannot be expressed as a state delta (such as hanging indefinitely) cannot be shown with current negative controls. legacy-1353, legacy-1371

Build failures or failures before the target operation do not count as pre-fix evidence. Reports ignore evidence whose `target` ID does not match. Review verifies from the recorded delta and test code that the mutant alters the target preconditions or operation and that Rust replay checks the result. legacy-877, [Branch CI](ci-branch-run.md)

### Replace local-only evidence with post-merge CI URLs

A bug PR cannot embed its own CI run URL in the PR body or ledger because the run ID is assigned after pushing and editing the URL changes `HEAD`. At PR time, record local verification under `evidence.pending.<kind>`, then replace it after merge using these steps: legacy-1352

1. List remaining pending targets and kinds with `python3 scripts/mbt_registry.py dump | python3 -c "import json, sys; [print(k, list(v['evidence']['pending'])) for k, v in json.load(sys.stdin)['targets']['targets'].items() if v.get('evidence', {}).get('pending')]"`.
2. Select a passing run containing the merged `main` commit (`Main PR CI` for merge groups, or `CI` / `ci.yml` for pushes to `main`), and retrieve job IDs via `gh api repos/fraktor-io/fraktor-rs/actions/runs/<run>/jobs`.
3. In the log of the `job` named in the mapping table, verify `test <name> ... ok` for the replay test. For Quint mutant detection, verify `ok <run> passed` in `quint (specs)` for named runs, or confirm the CI commit's check script requires the mutant violation and the job passed for randomized runs. Tests logged as `ignored` do not count (tests run with `--ignored` that print `ok` do count). For pre-fix failure, pick an existing run where positive replay failed for the expected reason on pre-fix code (for example, a test-first PR CI run) and confirm with `gh run view <run> --log-failed`; otherwise confirm the negative-control test modeling pre-fix behavior printed `ok`.
4. Populate the corresponding key from the table above with `url` set to `https://github.com/fraktor-io/fraktor-rs/actions/runs/<run>/job/<job>`, and remove that kind from `pending`. Write the test and observed delta from that CI job (not local runs) in `detail`. For `before_fix`, record the failed test name and delta, or for negative controls copy `replay` (and `fixture_key` if fixed) from `rust` and describe the pre-fix behavior, rejecting step, and delta in `detail`.
5. Record `quint` evidence only when CI actually demonstrated the invariant violation via a named `run` or randomized parameters (`seed`, `samples`, `steps`). Holding a mutant only as a fixture or trace without running Quint in CI does not qualify; add a pre-fix action (excluded from `step`) and a `run` ending in `expect(not(<invariant>))` to the `.qnt` spec. Because fixture mutant replacements must match a unique string in the spec, do not duplicate that string in the added action. When no pre-fix CI run exists, do not create a RED probe branch (owner decision, 2026-12-05); use a negative control modeling pre-fix behavior. Leave `pending` with a reason and `tracking_issue` only for bugs expressible in neither form (such as hangs). legacy-1353

   By default, fill new `run` URLs from a run on `main` after the merge: the hourly scheduled `ci.yml` run, or a `workflow_dispatch` run on `main` while schedules are sparse (#1349). The merge queue is disabled (#1244), and `ci.yml` has no `push` trigger. Only when `pending` must be cleared in the same PR as a new `run`, push the branch before opening the PR, trigger `gh workflow run ci.yml --ref <branch> -f jobs=quint` once, and cite that `quint (specs)` job URL (as done in legacy-1353). Do not make this routine because Actions queues back up easily.
6. Run `python3 scripts/report_qnt_gaps.py --base origin/main` to confirm each filled kind now reports as recorded.

### Candidate enforcement starts with new and modified targets

Candidate enforcement requires positive replay reach, Quint mutant detection, and Rust mutant-trace rejection for every new target and every target whose preconditions, operations, observations, or replay changed. legacy-922 test lists verify that positive replays and Rust negative controls are actually selected by CI; unselected tests on new or modified targets count as candidate gaps even when `selection_tracking_issue` is set. Results are reported in CI.

When neither a pre-fix run nor a negative control modeling pre-fix behavior exists, record the reason in `evidence.pending.before_fix` and track via `tracking_issue`. Confirming bug-fix failure uses either the pre-fix implementation or an implementation-side negative control reproducing the defect; Quint mutant detection provides model-side evidence.

Candidate evaluation compares against `base.sha` on PRs or `base_sha` on `merge_group`. It reads the base mapping table, specs, Rust declarations, and fixtures: gaps unchanged from base are reported with `tracking_issue`, while newly introduced gaps or regressions of previously present evidence or specs fail candidate checks regardless of `tracking_issue`. Exemptions follow legacy-877 category C with reasons in the bug PR body. Removed target rows record their reason under `retired`. legacy-877, legacy-923

Run `python3 scripts/report_qnt_gaps.py --base origin/main --enforce` to verify exit codes on candidate gaps, adding `--selection-job <job> --lists <lists-dir>` for selection checks against the same base. CI runs without `--enforce` and publishes results to job summaries. Pass a SHA to `syn-check-base` to set the base in branch CI.

### Running the initial report

Run `python3 scripts/report_qnt_gaps.py --base origin/main` to check the working tree. In CI, the `check` job passes the baseline commit and publishes the same report to the job summary. Gaps exit 0; unreadable input JSON or missing baselines exit with a runtime error.

The initial mapping table and target list covered legacy-708 and legacy-634. legacy-708 had matching spec, Rust `#[test]`, and fixture key; legacy-634 had a missing registered `run` and displayed its tracking issue. Python scans the specified module body for `run` declarations while skipping comments and strings, leaving type and syntax checks to existing CI Quint runs. [Mapping table](../../mbt-replays/), [Target list](../../ledger/mbt-targets/)

"Matched targets" in the report lists rows with complete spec and replay references; "Per-target reach and negative controls" shows presence of each evidence kind.

| Target | Difference visible in the report |
|---|---|
| `bug-430` | Checks `readDeadLetters` response on a fixed trace. Quint catches `deadLettersAnswer` violation, Rust rejects the `Refused` mutant against `Read`, and pre-fix code failed positive replay expecting `Read`. legacy-1091, [RED CI](https://github.com/fraktor-io/fraktor-rs/actions/runs/47410591628/job/145312742876) |
| `bug-688-c8` (test input) | Normal `call` in the same model is replayed randomly and has a reentrancy-rejection mutant, but the second-stage `try_lend` on publication is a separate operation not reached by legacy-1091 tests. Tests place this row on the base to verify missing evidence and tracking issue legacy-1088 appear in the report. legacy-739, legacy-1088 |

`python3 scripts/report_qnt_gaps_test.py` confirms that attaching a legacy-688 C8 negative control to legacy-430 fails candidate checks, and that omitting reproduction parameters for a randomized `call -> REUSED` test reports a gap. CI runs `EvidencePolicyTests` using per-target evidence and real test lists.

When deleting a target, record its ID and reason under `retired` in the target list. Passing `--base` reports target IDs present only in base alongside their prior `.qnt`, `run`, and retirement reason (or "no reason recorded" if blank).

`python3 scripts/report_qnt_gaps_test.py` reproduces before/after legacy-820 checks and simultaneous deletion of a spec and its mapping row by reading historical files from Git into a temporary directory. legacy-907

## (2) Bug PRs provide evidence for fixed paths

Applies to PRs targeting the default branch that close a same-repository `bug`-labeled issue via `Closes` or equivalent. For each issue, the check matches the target ID, `run`, or test name declared in `MBT #<num>` in the PR body against the target list, requiring additions or edits to that row's `.qnt`, Rust replay, or registered replay fixture. New bugs include their target row in the diff. Unrelated specs or delete/move-only changes do not satisfy the check.

Exemptions are allowed via `MBT Exempt #<num>` when the body states an applicable legacy-877 category C reason (such as test-config-only edits with no production changes, or stateless pure-function fixes). CI checks syntax and references while review verifies alignment between reason and path. Because file-level checks can confuse edits to another `run` or comments in the same model, the PR body should also name the compared state or output. legacy-877 category C

Run a lightweight dedicated workflow on `pull_request` events (`opened`, `reopened`, `synchronize`, `edited`). Adding `edited` to `Main PR CI` would reintroduce the issue of hiding existing required check results. Because label-only edits on issues do not trigger this event, support manual re-evaluation during the reporting period. [Current `Main PR CI`](../../.github/workflows/main-pr-ci.yml), [Actions events](https://docs.github.com/en/actions/reference/workflows-and-actions/events-that-trigger-workflows#pull_request)

Fetch PR body and `head` with read-only GitHub permissions, paginating GraphQL `closingIssuesReferences(excludeUserLinked: true)` and each issue's `labels` to completion. Compute diffs directly between two checked-out Git commits rather than REST `pulls/{number}/files` to avoid the 3,000-file cap and pagination truncation. Concurrent `head` updates or API errors report as indeterminate. `GITHUB_TOKEN` uses `contents: read`, `pull-requests: read`, and `issues: read`. Pass PR body text via environment variables and data files, never interpolated into shell expressions. Sidebar manual links, commit-message-only `Fixes`, and missing `bug` labels are outside scope. [GitHub closing links](https://docs.github.com/en/issues/tracking-your-work-with-issues/using-issues/linking-a-pull-request-to-an-issue), [GraphQL PR fields](https://docs.github.com/en/graphql/reference/pulls)

### Running bug PR evaluation

[`bug_pr_mbt.py`](../../scripts/bug_pr_mbt.py) evaluates PRs, invoked by `Bug PR MBT evidence` in [`bug-pr-mbt.yml`](../../.github/workflows/bug-pr-mbt.yml) on `pull_request` (`opened`, `reopened`, `synchronize`) and `merge_group`. It does not subscribe to `edited` because review bots edit PR bodies repeatedly and would trigger redundant runs; write the full body when opening the PR. Include one of these lines per closed bug issue:

```text
MBT #708：bug-708
MBT Exempt #1068: stateless deadline overflow fix (category C of #877)
```

After `MBT #<num>`, list target IDs, `run` names, or replay test names (full name or `::`-separated suffix) separated by spaces or commas. The rest of the line is parsed as names, so put explanations on separate lines. Every referenced target must belong to that issue number. `MBT Exempt:` without an issue number reports a missing issue reference.

Place declarations at column 0 or indented up to 3 spaces (bullet lists are allowed). HTML comments and top-level fenced code blocks are ignored; fence delimiters allow up to 3 leading spaces, matching closing characters of equal or greater length, and trailing spaces or tabs.

Matching inspects path contents from merge-base to `head` on PRs, or from each commit's parent to that commit on merge queues. Because the target list and mapping table are read from the new side of the diff, new bugs add their target row in the same diff. A path is satisfied if any of the following changed or was added:

- The `run` declaration in the specified `.qnt` module, compared token-by-token (excluding comments) up to the next declaration or module end.
- The value under the `run` key in the fixture.
- The body of the Rust replay test function. For unshared tests, locates functions whose `mod` nesting and name match the full test name or `::`-separated suffix; if unique, compares body tokens excluding comments. If multiple functions match, `run` or fixture evidence still satisfies the check; otherwise multiple matches are reported as unsatisfied.

Edits to other `run`s, keys, or functions in the same file, comment-only edits, unrelated specs, moves, and deletions do not satisfy the check. Comparison reads the `run`, key, or function named by `head`'s target row on both base and `head` rather than a different `run` from base, so retargeting a row to an unchanged existing `run` does not pass. Moves follow Git rename detection back to base; if not detected as a rename and the `head` path is absent on base, comparison falls back to base's target-row path. Editing only helper definitions without changing the `run` declaration does not count as `.qnt` evidence (the regenerated fixture key provides evidence). For target rows omitting `run` (legacy-923 randomized replays), only an unshared Rust replay counts as evidence.

Body, closing references (`excludeUserLinked: true`), and labels are read twice via GraphQL (before and after evaluation). Truncated pagination, GraphQL errors, mismatches between the two reads, or a `head` differing from trigger time report as indeterminate. On merge queues, for each first-parent commit in `base_sha..head_sha`, the script matches the queue entry by `headCommit`, confirms the commit's parent is the previous commit or `base_sha`, verifies the final PR matches ref `pr-<num>`, and marks unmatched commits indeterminate. Evaluating each PR strictly on its own commit diff prevents an earlier PR's `.qnt` change from passing a later bug PR.

PR runs call `bug_pr_mbt.py triage` before full history checkout: if neither the PR's current `bug` label, any closed issue's `bug` label, nor any `MBT #` / `MBT Exempt` line is present, the job logs "out of scope" and exits early (unreadable responses or triage errors fall through to full evaluation; job-level `if` cannot read closed-issue labels, so the job still starts). `merge_group` runs skip triage. The job writes its report to the summary and exits 0 even when unsatisfied, reporting exceptions as indeterminate. Pass `--enforce` to fail with exit code 1 (unsatisfied) or 2 (indeterminate). After editing a PR body or issue labels, rerun the latest `Bug PR MBT` run to re-read them. Changing the PR base does not start a new run; entering the merge queue runs `merge_group` against current `main`. Pre-merge branches or past PRs can be evaluated via `gh workflow run ci.yml --ref <branch> -f jobs=bug-pr-mbt -f pr_numbers="820 1075"`. `python3 scripts/bug_pr_mbt_test.py` tests controls (other-path edits, other-PR edits, truncated fetches) using temporary repos and mock GitHub responses.

Initially the check runs in report-only mode on PRs. Before enforcing, verify `merge_group` re-reads issue labels and bodies and evaluates each PR's individual diff (because a combined queue diff would let one PR's `.qnt` edit pass another bug PR), test matching `MergeQueueEntry` base/head SHAs against event SHAs in CI, and verify external-fork read permissions and re-evaluation after body/label edits. [Existing queue check](../../.github/workflows/merge-line.yml), [GitHub merge queue](https://docs.github.com/en/repositories/configuring-branches-and-merges-in-your-repository/configuring-pull-request-merges/managing-a-merge-queue)

## (3) Linking ledger cases to the target list

Node names and `needs.testkit` help locate review candidates (`ActorWithBoundedStashSpec`, `FSMTimingSpec`, `SupervisorSpec`, `DeadLetterListenerShutdownSpec`). `ActorSystemSpec` mixes stopping, termination callbacks, and dead letters with name acceptance/rejection. Neither `expect-terminated` usage nor Rust test filenames determine model boundaries; reviewers read upstream cases and specify preconditions and observations. [Ledger nodes](../../ledger/nodes.yaml), [Case schema](../decisions/ledger-schema-draft.md)

| Storage option | Checking and maintenance |
|---|---|
| Add a `quint` field to `nodes.yaml` | Allows placing upstream cases and expected specs/paths under `quint`, catching missing files and mappings for registered cases. Putting one `.qnt` path per class lets another case's spec satisfy it. Requires case IDs, schema checks, and upstream-update tracking. |
| Register transitions in separate `ledger/mbt-targets.json` | Records `node id + case` or bug ID as rationale, failing when renames or upstream moves break references. Supports cross-node transitions and fraktor-specific regressions in one row. Requires review to add targets; omitted transitions remain undetected. |

Use the separate table for now. Ledger-backed rows check `node id` and case names and report broken references when upstream changes. Revisit embedding transition metadata in `nodes.yaml` once case names and target IDs stabilize. Existing ledger checks continue tracking Pekko case port counts and `green` status.

## Prototype verification results in Python

Prototyped table and test-declaration matching against Git snapshots for 2 specs and Rust integration tests. The ledger-node option modeled assigning `system_termination.qnt` to `ActorSystemSpec`; the target-list option added `terminateFromReceiveTest` for legacy-708. Rust selection was inferred from `cargo test --workspace` in `check` plus `#[test]` and `#[ignore]` attributes.

| Control | Spec scan + mapping table | Adding ledger-node paths | Adding case/bug target list | Current `quint_run_fixtures.py --check` |
|---|---|---|---|---|
| (a) Parent of legacy-820 (`a24d173845`), without legacy-708 spec or row | Passes | Passes | Missing expected spec | legacy-708 outside fixed set |
| legacy-820 (`bcf05a41e`), adding spec, replay test, and prototype row | Passes | Passes | Passes | legacy-708 outside fixed set |
| (b) Copy deleting `system_termination.qnt` and its row together | Passes | Missing expected spec | Missing expected spec | `FileNotFoundError` from fixed row |
| (c) Copy adding `#[ignore]` to `system_termination_runs_replay_on_the_system` | Not selected in `check` | Same | Same | Ignores Rust attributes |

Control (a) used the parent and merge commit of PR legacy-820; the post-merge `check` log shows `terminate_from_receive_replay ... ok`. Dropping only the mapping row detected an unregistered spec; changing only the Rust test name to a nonexistent one detected a missing declaration; adding legacy-634 as a target row detected the missing expected `run` in `main`'s `system_termination.qnt`. PR legacy-820, [Post-legacy-820 CI](https://github.com/fraktor-io/fraktor-rs/actions/runs/47192636445/job/144562011121)

Control (b) ran `quint_run_fixtures.py --check system_termination` in a temporary directory and confirmed it failed loading the spec before launching Quint. Control (c)'s fixture column was checked by reading source; the Rust prototype read source and CI definitions, with live execution verified from existing CI logs.

Bug PR inputs were also tested against legacy-820: GraphQL returned legacy-708 with the `bug` label as the closed issue, and REST returned 7 files including the `.qnt` and Rust replay. Intersecting with legacy-708's paths matched 2 files on the real diff, 0 when swapped to a `switch.qnt`-only diff, and 0 on a target-spec deletion. Actions token and event behavior remain to verify during implementation. PR legacy-820

## Proposed rollout order: (1), (2), (3)

1. **(1) Mapping table and target list (initial PR size 2).** Add the Python report listing all specs, representative replays with real paths and CI evidence, and a few target rows such as legacy-708 and legacy-634. Done criteria: distinguish unregistered specs from unsatisfied targets and reproduce controls (a), (b), and post-addition results. Backfill remaining entries from legacy-739 and legacy-877, and enforce control (c) via real CI test lists in a follow-up PR.
2. **(2) Bug PR reporting.** Connect GitHub inputs once the mapping table and target IDs exist. Test unrelated `.qnt` edits, multiple bugs, body-only edits, and label edits in report mode, then enforce. The merge queue is disabled (#1244), so enforcement no longer waits on merge-queue re-evaluation; the bug PR judge moves to xtask in #1250, and the wider stage-2b coverage gate is #1354.
3. **(3) Expand ledger-backed targets.** Start from upstream stopping and termination-hook cases, then expand to stash, FSM, supervision, and dead letters. Transitions hard to tie to a single ledger case enter via bug IDs in the separate table.

Determine initial required cases against the target-list rationale. Randomized reach criteria and negative-control scope are defined in (1). CI test-list verification landed in legacy-922; whether per-PR merge-queue information is available will be verified in (2).
