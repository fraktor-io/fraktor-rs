# GitHub Actions workflow architecture

English | [日本語版](README.ja.md) | [`.github/` overview](../index.md)

`fraktor-io/fraktor-rs` separates expensive verification from Merge Queue gating so pull requests merge quickly without weakening safety invariants.
Heavy Rust builds, model-based testing (MBT), Quint model checking, and Lean 4 proofs run on `pull_request`.
When a pull request enters GitHub's Merge Queue, each `merge_group` entry runs the checks its change selects again, against the queue's tree (`main + PR1 + ... + PRn`), so the queue builds several entries in parallel and drops only an entry that fails (#576).

## Three-layer execution model

```mermaid
flowchart TD
    subgraph L1["Layer 1: pull_request (Change-selected verification)"]
        PR_Event["pull_request to main"]
        Main_PR["main-pr-ci.yml calls ci.yml (Rust, fast-gates, Quint MBT, no_std)"]
        Docs_PR["docs-ci.yml (docs-hygiene, website-check, doc-semantic-verify)"]
        Quint_PR["quint-verify.yml (7 PR shards and full changed specs)"]
        Lean_PR["lean-verify.yml (Charon, Aeneas, Lean 4 proofs)"]
        Aux_PR["bug-pr-mbt.yml, requirements-trace.yml, security.yml, codeql.yml, codspeed.yml, ledger-domain-differential.yml"]
        Record["record-precondition (docs-ci.yml, same-repo PRs only: upload docs-ci input SHA-256 artifact)"]
        Label_PR["labeler.yml (path labels from default branch config)"]

        PR_Event --> Main_PR
        PR_Event --> Docs_PR
        PR_Event --> Quint_PR
        PR_Event --> Lean_PR
        PR_Event --> Aux_PR
        Aux_PR -->|Security requested| Label_PR
        Hourly["schedule (37 * * * *)"] --> Label_PR
        Docs_PR --> Record
    end

    subgraph L2["Layer 2: merge_group (Change-selected checks on the queue's tree)"]
        MG_Event["merge_group checks_requested"]
        MG_Main["main-pr-ci.yml calls ci.yml (jobs selected from base_sha..head_sha)"]
        MG_Docs["docs-ci.yml (verifies parents and docs-ci input SHA-256)"]
        MG_Quint["quint-verify.yml (PR shards and full budget for the changed specs and their importers)"]
        MG_Lean["lean-verify.yml (Lean proofs of the changed targets)"]
        MG_Other["bug-pr-mbt.yml, requirements-trace.yml, merge-group-sweep.yml"]
        MG_Gates["Required gates: Fraktor CI Gate, Quint Verify Gate, Lean Verify Gate"]

        MG_Event --> MG_Main
        MG_Event --> MG_Docs
        MG_Event --> MG_Quint
        MG_Event --> MG_Lean
        MG_Event --> MG_Other
        Record -. "Artifact lookup via GitHub API" .-> MG_Docs
        MG_Main --> MG_Gates
        MG_Docs --> MG_Gates
        MG_Quint --> MG_Gates
        MG_Lean --> MG_Gates
        MG_Other --> MG_Gates
    end

    subgraph L3["Layer 3: push to main and schedule (Safety net, cache population, periodic audits)"]
        Push_Main["push to main"]
        CI_Main["ci.yml (full Rust and Quint safety net; saves rust-cache on main only)"]
        Docs_Main["docs-ci.yml, lean-verify.yml, security.yml, codeql.yml, codspeed.yml, line-count.yml, and scorecard.yml"]
        Quint_Net["quint-net.yml (workflow_run on CI failure; opens tracking issue)"]
        Sched["Scheduled audits: quint-verify (weekly), lean-verify (weekly), ignored-tests (daily), security (daily), codeql (weekly), requirements-trace-daily (daily), line-count (daily), scorecard (weekly), spec-port-gaps (weekly)"]

        MG_Gates --> Push_Main
        Push_Main --> CI_Main
        Push_Main --> Docs_Main
        CI_Main --> Quint_Net
    end
```

## Complete 24-workflow inventory

The table below lists every workflow under `.github/workflows/`, verified directly against each YAML definition.

| Workflow | Triggers | Runner environment | Role | Required gate job |
|---|---|---|---|---|
| [`main-pr-ci.yml`](main-pr-ci.yml) (`Main PR CI`) | `pull_request` (`main`: `opened`, `synchronize`, `reopened`, `ready_for_review`), `merge_group` (`checks_requested`) | `gate` on `ubuntu-latest` for `pull_request` and `[self-hosted, linux, fraktor]` for `merge_group`; delegates `ci` to `ci.yml` | Main PR and merge queue entry point; runs the `ci.yml` jobs selected for the PR's change or for the merge group's `base_sha..head_sha` | `Fraktor CI Gate` |
| [`ci.yml`](ci.yml) (`CI`) | `pull_request` (`branches-ignore: [main]`; `opened`, `synchronize`, `reopened`, `ready_for_review`), `push` (`main` with docs `paths-ignore` and `!**/*.qnt`), `workflow_call`, `workflow_dispatch` | Same-repo `pull_request` runs core and heavy Linux jobs on `[self-hosted, linux, ARM64, fraktor, fraktor-pr]`, and `quint-parts` and the `specs`, `fixtures`, and `mutants` parts of `quint` on `[self-hosted, linux, fraktor, fraktor-pr]` (`merge_group` drops `fraktor-pr`); fork PRs and `push: main` fall back to `ubuntu-latest`; `windows` uses `windows-latest`; `execution-host-link-check` uses Linux, Windows, and macOS | Core Rust, fast-gates, Quint/MBT replays, `no_std`, coverage, Windows, and `docs-check` suite; writes `Swatinem/rust-cache@v2` on `push: main` | None directly (exposed through `Fraktor CI Gate` in `main-pr-ci.yml`) |
| [`docs-ci.yml`](docs-ci.yml) (`Docs CI`) | `pull_request` (`main`: `opened`, `synchronize`, `reopened`), `merge_group` (`checks_requested`), `push` (`main`), `workflow_dispatch` | `ubuntu-latest` (all jobs) | Independent docs public hygiene, website build and verification, and doc semantic verification; records and verifies `docs-ci` input-tree SHA-256 on `merge_group` | `Docs CI Gate` |
| [`quint-verify.yml`](quint-verify.yml) (`Quint Verify`) | `pull_request` (`opened`, `synchronize`, `reopened`, `ready_for_review`), `merge_group` (`checks_requested`), `schedule` (`0 18 * * 6`, weekly), `workflow_dispatch` | `ubuntu-latest` for change detection and gate; `[self-hosted, linux, fraktor, fraktor-pr]` for same-repo PR shards and full changed specs (`ubuntu-latest` for fork PRs); `[self-hosted, linux, fraktor]` for merge group shards and full changed specs, and (`max-parallel: 3`) for scheduled full runs | Apalache model checking of `.qnt` specs across 7 time-balanced PR shards plus full-budget checks on changed specs, on `pull_request` and `merge_group` | `Quint Verify Gate` |
| [`quint-result-record.yml`](quint-result-record.yml) (`Quint Result Record`) | `workflow_run` (`Quint Verify`, `completed`) | `ubuntu-latest` | Records the specs a same-repository pull request's Quint Verify run passed as Actions cache entries in the `refs/heads/main` scope (`scripts/quint_result_record.py`), so a later run with the same inputs skips them (#597) | None (post-run recorder) |
| [`lean-verify.yml`](lean-verify.yml) (`Lean Verify`) | `pull_request` (`opened`, `synchronize`, `reopened`, `ready_for_review`), `merge_group` (`checks_requested`), `push` (`main`), `workflow_dispatch`, `schedule` (`0 18 * * 0`, weekly) | `ubuntu-latest` for change detection and gate; `[self-hosted, linux, ARM64, fraktor-lean]` for `verify` on same-repo PRs, `merge_group`, `push: main`, and `schedule` (`ubuntu-24.04` fallback for fork PRs) | Charon and Aeneas extraction, Lean 4 proof and axiom verification (`tools/lean/targets/*.json`), and Rust correspondence checks for the changed targets, on `pull_request` and `merge_group` | `Lean Verify Gate` |
| [`bug-pr-mbt.yml`](bug-pr-mbt.yml) (`Bug PR MBT`) | `pull_request` (`main`: `opened`, `reopened`, `synchronize`), `merge_group` (`checks_requested`) | `ubuntu-latest` | Triages bug-closing PRs, reports MBT evidence (`scripts/bug_pr_mbt.py`), and enforces the bug shift-left section (`scripts/bug_pr_shift_left.py --enforce`) | `Bug PR MBT evidence` |
| [`requirements-trace.yml`](requirements-trace.yml) (`Requirements trace`) | `pull_request` (`main`: `opened`, `synchronize`, `reopened`, path-filtered to requirements, crates, ledger, replays, and trace tools), `merge_group` (`checks_requested`) | `ubuntu-latest` | Diff-scoped requirements traceability check ensuring the change adds no new breaks between specs, implementations, and evidence | None (`Requirements trace (changed)`, non-required) |
| [`merge-group-sweep.yml`](merge-group-sweep.yml) (`Merge Group Sweep`) | `merge_group` (`checks_requested`) | `ubuntu-latest` | Cancels unfinished `merge_group` runs whose temporary merge queue branch has been deleted (`scripts/merge_group_sweep.py`) | None (operational sweep) |
| [`merge-line.yml`](merge-line.yml) (`Merge Line`) | `check_suite` (`completed`), `workflow_run` (`Main PR CI`, `Docs CI`, `Quint Verify`, `Lean Verify`, `Bug PR MBT`, `completed`), `push` (`main`), `schedule` (`*/5 * * * *`) | `ubuntu-latest` | Moves the merge line (`scripts/merge_line.py`, `scripts/merge_line_github.py`): `bug` label first, then larger change, then oldest created; skips PRs with failed or running required checks (a required check that started before the PR last became ready for review, such as a Draft run's gate, counts as not reported yet), unresolved review threads, conflicts or the `merge-hold` label; arms auto-merge pinned to the head commit of every PR with a ready merge state and no auto-merge yet, including PRs behind `main` (the merge group tests them on `main`), and updates no branch. The owner of a conflicting PR gets one comment per head. A head the merge queue removed with a failure is skipped until a new push and carries the `queue:ejected` label meanwhile. An ejected head stays skipped even if only the PR checks are rerun on the same head; only a new push makes it eligible again. The job summary lists each pair of armed PRs that touch the same files, with the shared paths. The repository variable `MERGE_LINE_STAGE=1` restores version 1 (only the first ready PR that contains `main` is armed, the first two green PRs behind `main` get update-branch, and nothing moves while the merge queue holds a PR). Shadow mode (job summary only) unless the repository variable `MERGE_LINE_MODE` is `act`, which uses a GitHub App token | None (merge line manager) |
| [`ignored-tests.yml`](ignored-tests.yml) (`Ignored tests`) | `schedule` (`40 17 * * *`, daily), `workflow_dispatch`, `workflow_call` | `ubuntu-latest` | Audits that no `#[ignore]` reason references a closed issue and runs `cargo test -- --ignored` for the workspace and `tools/kernel-source-tests` | None (nightly audit) |
| [`security.yml`](security.yml) (`Security`) | `push` (`main`), `pull_request` (`opened`, `synchronize`, `reopened`), `schedule` (`17 3 * * *`, daily), `workflow_dispatch` | `ubuntu-latest` | Runs Trivy filesystem vulnerability, misconfiguration (`HIGH,CRITICAL`), and secret (`UNKNOWN` to `CRITICAL`) scans in one job, reporting only rule IDs and counts. A separate `cargo-audit` job (`contents: read`, 15 minutes) runs `scripts/check_cargo_audit.py` with a SHA-256-verified `cargo-audit` `v0.23.0` binary against every tracked `Cargo.lock`. It fails on any RustSec vulnerability or unreadable report and lists unmaintained and yanked crates in the job summary without failing | None (security scan) |
| [`codspeed.yml`](codspeed.yml) (`CodSpeed`) | `push` (`main`), `pull_request` (`main`: `opened`, `synchronize`, `reopened`, path-filtered to `crates/**`, `benchmarks/codspeed/**`, `Cargo.toml`, `rust-toolchain.toml`, and itself), `workflow_dispatch` | `ubuntu-latest` (same-repo PRs only; fork PRs start no job) | Builds `benchmarks/codspeed` with `cargo codspeed build` and runs it in CodSpeed CPU simulation (`CodSpeedHQ/action`, OIDC upload); CodSpeed reports the change against the `main` baseline on the PR. Each push to `main` and each manual run has its own concurrency group | None (performance report) |
| [`codeql.yml`](codeql.yml) (`CodeQL`) | `push` (`main`), `pull_request` (`main`: `opened`, `synchronize`, `reopened`, skipping docs-only paths while retaining `website/docs/assets/**/*.js`), `schedule` (`29 5 * * 1`, weekly), `workflow_dispatch` | `ubuntu-latest` | Runs GitHub CodeQL semantic code scanning across `rust`, `python`, `actions`, and `javascript-typescript` (`build-mode: none`) using 40-char SHA-pinned actions and uploads SARIF results to GitHub Code Scanning | None (security scan) |
| [`quint-net.yml`](quint-net.yml) (`Quint Net`) | `workflow_run` (`CI`, `completed`, `main`) | `ubuntu-latest` | Post-merge safety net that opens or updates a GitHub issue (`scripts/quint_net_report.py`) if a `push: main` `CI` run fails or cancels on a Quint spec or fixture part | None (post-merge reporter) |
| [`requirements-trace-daily.yml`](requirements-trace-daily.yml) (`Requirements trace daily`) | `schedule` (`0 1 * * *`, daily), `workflow_dispatch` | `ubuntu-latest` | Full-repository traceability check against the pinned Apache Pekko baseline (`tools/requirements-trace/trace_daily.py`), maintaining one tracking issue and step-summary tables | None (daily audit) |
| [`ledger-domain-differential.yml`](ledger-domain-differential.yml) (`Ledger Domain Differential`) | `pull_request` (path-filtered to `tools/ledger-domain/**`, `ledger/tools/**`, and itself), `workflow_dispatch` | `ubuntu-24.04` | Differential testing of the Rust ledger domain model against the Python ledger tools across 3 seeds (20,000 random nodes per seed) | None (path-filtered check) |
| [`spec-port-gaps.yml`](spec-port-gaps.yml) (`Spec port gaps`) | `schedule` (`0 0 * * 1`, weekly), `workflow_dispatch` | `ubuntu-latest` | Regenerates `docs/baseline/v2.0.0-spec-port-gaps.md` in a read-only `render` job and pushes a fresh `chore/spec-port-gaps-refresh-<run-id>-<attempt>` branch in an isolated `publish` job | None (scheduled refresh) |
| [`linux-coverage.yml`](linux-coverage.yml) (`Linux line coverage`) | Manual (`workflow_dispatch`). The `coverage` job runs only on the `main` branch | `ubuntu-24.04` | Measures Rust line coverage from workspace unit and integration tests and retains HTML and LCOV reports for 14 days | None |
| [`line-count.yml`](line-count.yml) (`Line count`) | `push` (`main`), `schedule` (`23 4 * * *`, daily), `workflow_dispatch` | `ubuntu-latest` | `tokei` (`v12.1.2` SHA-256-verified binary) line-of-code report respecting `.gitignore` (excluding `Cargo.lock`, `package-lock.json`, and `uv.lock`); the read-only `line-count` job writes a Markdown breakdown table to `$GITHUB_STEP_SUMMARY` and uploads `loc.json` as an artifact. On `main` only, the `publish-badges` job renders Shields.io endpoint JSON with `scripts/render_loc_badges.py` in a step without the token and force-pushes a single-commit orphan `badges` branch holding `loc.json` and `loc-rust.json`. An in-progress run is never cancelled, and a rerun whose commit is no longer the `main` head skips the push | None (observability) |
| [`scorecard.yml`](scorecard.yml) (`Scorecard`) | `branch_protection_rule`, `schedule` (`41 2 * * 1`, weekly), `push` (`main`), `workflow_dispatch` | `ubuntu-latest` | OpenSSF Scorecard (`ossf/scorecard-action` `v2.6.0`) supply-chain analysis of the default branch only; publishes signed results to the Scorecard API (`publish_results: true`), uploads `results.sarif` as a 5-day artifact, and sends it to GitHub code scanning. The job keeps to the Scorecard publish restrictions: no `env` or `defaults`, no `run` steps, and only allowlisted actions | None (supply-chain audit) |
| [`labeler.yml`](labeler.yml) (`Labeler`) | `Security` via `workflow_run` (`requested`, PRs only) and `schedule` at minute 37 of each hour | `ubuntu-latest` | Matches each PR's changed paths against [`../labeler.yml`](../labeler.yml) at the run's default branch SHA and adds missing labels | None (optional labeling) |
| [`lib-bump-version.yml`](lib-bump-version.yml) | Manual, `Cargo.toml` push to `main`, hourly at minute 17 | `ubuntu-latest` | When enabled, opens a version PR on dispatch and tags a verified squash merge | None |
| [`lib-release.yml`](lib-release.yml) | `vX.Y.Z` tag push, manual | `ubuntu-latest` | When enabled, verifies archive checksums, publishes via OIDC, then creates a GitHub Release with generated notes after all crates are confirmed | None |

Both workflows set `PUSH_RELEASE_TAG` to `'false'`. Dispatch Lib Release without a tag to check packaging, publication order, and offline tests. This skips tagging, OIDC, and publication. Cutover requires enabling both switches and configuring `RELEASE_TAG_TOKEN` with permission to push tags and trigger the release workflow.

### First release prerequisites

Keep both `PUSH_RELEASE_TAG` switches set to `'false'` until these prerequisites are complete and maintainers approve the first release.

1. Set a common `version` in the root `Cargo.toml` under `[workspace.package]`. Each library selected by Cargo metadata must inherit it with `version.workspace = true`. Align internal dependency versions in `[workspace.dependencies]` and update `Cargo.lock`. Merge this setup before the first version bump PR.
2. In a separate PR, remove `publish = false` only from the libraries intended for publication. Keep examples and other private packages unpublished.
3. For each release crate, configure a crates.io Trusted Publisher for GitHub repository `fraktor-io/fraktor-rs` and workflow `lib-release.yml`. For an unregistered crate, agree on a first-publication procedure with the maintainers. This workflow requires OIDC and has no fallback credential.

### Version bump PR checks before activation

Keep both switches off until maintainers have verified these conditions in an approved test environment.

- Check [Settings → Actions → General → Workflow permissions](https://docs.github.com/en/repositories/managing-your-repositorys-settings-and-features/enabling-features-for-your-repository/managing-github-actions-settings-for-a-repository#preventing-github-actions-from-creating-or-approving-pull-requests). Confirm that repository and organization policy allow GitHub Actions to create PRs with `GITHUB_TOKEN`. The bump job requests `contents: write` and `pull-requests: write`. Verify that its commit satisfies signing requirements and that branch protection and rulesets permit the intended operations on `release/vX.Y.Z` and `main`.
- Check [how GitHub triggers subsequent workflows](https://docs.github.com/en/actions/how-tos/write-workflows/choose-when-workflows-run/trigger-a-workflow#triggering-a-workflow-from-a-workflow). For a PR opened, synchronized or reopened using `GITHUB_TOKEN`, expect approval to be required for matching `pull_request` workflows. Identify who has write access to approve those runs. After any required approval, verify that each required CI workflow actually starts. For each run, check that `github.event.pull_request.number` matches the intended PR number and `github.event.pull_request.head.sha` matches the expected version branch tip. For a [`pull_request` event](https://docs.github.com/en/actions/reference/workflows-and-actions/events-that-trigger-workflows#pull_request), `GITHUB_SHA` normally identifies the test merge commit. Do not require it to equal the PR head SHA.

### Reusing a version bump PR

Only the first attempt of a dispatch that finds no version branch or prior PR may create the branch. Only its successful creator may submit a PR, once, after checking again for existing PRs. For an existing branch or a lost PR response, [the bump helper](../release_bump.py) performs read-only reconciliation.

Retrying the same workflow run only reconciles an existing branch and stops if the branch is missing. A new `workflow_dispatch` starts a separate run with `GITHUB_RUN_ATTEMPT` set to `1` and may create a branch. If the previous outcome is uncertain, do not start a new dispatch until maintainers have manually reconciled the records.

1. The checkout and current `main` must match the dispatch SHA. The tip of `release/vX.Y.Z` must have that SHA as its only parent. Its entire Git tree must match the prepared version change to `Cargo.toml` and any validated lockstep change to `Cargo.lock`.
2. Across all pages and states, exactly one PR for that head must exist. It must be open with a positive integer number, and its draft status must match `rehearsal`. Both repositories must be `fraktor-io/fraktor-rs`. The head branch and SHA must match the version branch and its tip. The base must be `main` at the dispatch SHA.
3. The helper verifies the same PR by number, including any number already returned, and rechecks both branch tips. An empty list during reconciliation gets three more reads after waits of 2, 4 and 8 seconds.

Stop and manually compare the dispatch, branch history, diff and PR records if the branch is orphaned, missing on retry, or associated with a closed, merged, mismatched or ambiguous PR, or if the outcome remains unknown. Do not infer failure from a missing response. The helper never resubmits a PR request, overwrites a branch or deletes one during recovery. Live API behavior and exclusion of concurrent external writers remain unverified.

### Release scope and order

The live plan selects only libraries under `crates/` that permit crates.io publication. An empty plan or a private or excluded local dependency anywhere in the normal or build dependency graph blocks release. This includes optional and target-specific dependencies and excludes dev dependencies. With publication disabled, `plan --rehearsal` can inspect all libraries. It cannot generate a release manifest.

Before activation, pin `RELEASE_BASE_SHA` to the full audited main SHA preceding the first bump. Never advance it past unfinished work. Even if a pending run is replaced, subsequent pushes and the hourly sweep scan main in first-parent order from that baseline and handle only the oldest unfinished version. A push with multiple version changes stops that run.

Tag writers serialize across versions, as do publishers. A tag reserves the version until the bot-created GitHub Release and its uploaded manifest labeled with the commit SHA after all origin and checksum confirmations are visible. Never delete, move or recreate a tag. Before activation restrict tag, release and registry writes to this path. A final check and a send are not atomic against external writers or stale references. Stop new writes and reconcile manually on conflicts or uncertain acceptance.

### Audit version gaps

1. Wait for pending runs to settle. Use a complete local history and an independently verified commit on the first-parent history of main **before** the affected pushes. Set `BASE` to that full SHA. Do not start at the newest tag, which could hide an earlier gap.
2. Save one successful, complete read-only advertisement of main and release tags, including peeled targets. Use a fresh file and run the audit only if the read succeeds.

```bash
snapshot=$(mktemp) &&
  git ls-remote origin refs/heads/main 'refs/tags/v*' > "$snapshot" &&
  python3 -B .github/release_queue.py --before "$BASE" < "$snapshot"
```

3. Exit 0 means every observed version change matches its tag in this snapshot. Exit 1 lists missing, conflicting or non-release versions for review. Exit 2 means the evidence is invalid. Stop on any error. If visibility is uncertain, repeat with a fresh snapshot and the same baseline. Compare each SHA with the merged PR and the original push run. A match proves neither who created the tag nor publication. A missing tag does not authorize a retry. Escalate unresolved cases to maintainers without dispatching, pushing, deleting or recreating tags.

### Interrupted publication

The initial tag creation run records intent bound to the tag, SHA and manifest digest. Ordinary retries and dispatches only reconcile. They check the unexpired name from the same original push run. Only the initial attempt compares the acknowledged artifact ID. Retries do not read stored contents or compare the original artifact ID.

On controlled failure, an `unsent-` artifact identifies only the trailing range never passed to Cargo. A maintainer must verify the original run, immediately preceding attempt, tag, SHA, manifest and boundary. Set the repository variable `RELEASE_RESUME` to `runID:nextAttempt:manifestSHA256:firstUnsentIndex` (zero-based), rerun only failed jobs on the original tag push, then clear the variable. A fresh dispatch cannot continue. Missing, expired or mismatched evidence never permits a send.

The prefix is reconciliation-only until every origin and checksum matches. A 404 or stale list cannot prove nonacceptance. Never resend an attempted upload after a lost response. The job limit is 15 minutes, authentication has two minutes and the 900-second budget starts before authentication and includes confirmation. Investigate manually if a hard interruption leaves no proof.

## Design deep-dives

### 1. Change-selected checks in `merge_group`

A merge queue entry is `main` plus the PRs ahead of it plus its own PR, a tree no PR run has seen. Main PR CI, Quint Verify, and Lean Verify run on that tree the checks the same selectors choose for a PR, from the diff between `merge_group.base_sha` and `merge_group.head_sha` (#576):

- **Main PR CI** calls `ci.yml`. `pr-ci-jobs` runs `scripts/select_pr_ci_jobs.py --event merge_group`, which applies the same path rules as for a PR to `main`: a docs-only change runs only `docs-check`, and any other change runs `check`, `fast-gates` (every fast gate, as `scripts/select_fast_gates.py` selects in GitHub Actions), `quint-parts` and `quint`, `id-allocator`, `windows`, and the heavy jobs its paths select. `scripts/ci_quint_parts.py` reports `specs=unchanged` for a group with no Quint input, which `Fraktor CI Gate` accepts with the reason.
- **Quint Verify** runs `scripts/quint_changes.py` and `scripts/quint_pr_shards.py` against `merge_group.base_sha`, then the 7 PR shards and `scripts/quint_full_frame.py`'s full-budget check of the changed specs and the specs that import them.
  A spec whose inputs (the manifest entry, the mode, the Quint and Apalache versions, the action commit, and the spec and every `.qnt` it imports) already passed in a pull request run is skipped and named in the log with its key (`scripts/quint_result_cache.py`, #597). Only `quint-result-record.yml`, from the default branch, writes these records: it accepts only a same-repository `pull_request` run whose head (from its merge base with `main`) and tested merge change no `.github/`, `scripts/`, dotfile or npm package file, keeps the jobs the Actions API reports as successful, and recomputes every key from the tested commit. A run whose change touches the registration, the planner, the recorded-pass scripts or either workflow ignores the records and runs every spec. A missing or unreadable record runs the spec, fork pull requests neither read nor write the records, and the weekly full run ignores them.
- **Lean Verify** runs `scripts/lean_verify_ci.py changes --event merge_group` and proves the selected targets on `fraktor-lean`.

Before selecting, each of the three workflows checks that the checkout is `merge_group.head_sha` and that `merge_group.base_sha` is on its first-parent chain (`Verify merge group parents` in `ci.yml`'s `check` and `docs-check` and in the `changes` jobs of `quint-verify.yml` and `lean-verify.yml`). Self-hosted merge group jobs use the `fraktor` pool (see [Self-hosted runner architectures](#6-self-hosted-runner-architectures)). Every gate passes a merge group on the same terms as a pull request, and every selector fails closed: an unreadable base or diff selects every job. `docs-ci.yml` still records and verifies its own `docs-ci` input-tree SHA-256 (`scripts/merge_group_precondition_hash.py`, sorted `<path>\0<blob_sha>\n` entries across `docs/`, `website/`, `tools/doc-semantic-verify/`, `*.md`, and the Docs CI scripts and workflow); `Docs CI Gate` is not a required check.

### 2. Mutual separation of Docs CI and Rust/Quint CI

Documentation, website, and semantic-verification edits should not wait for Rust toolchains or consume self-hosted ARM64 runners, while code or `.qnt` edits should not run unrelated website builds.
Two independent path selectors enforce this split with fail-closed defaults:

- **`scripts/select_pr_ci_jobs.py` (in `ci.yml`)**: inspects changed paths for `pull_request` and `merge_group` targeting `main`. When every changed file is an allowed Markdown file, under `website/`, or under `tools/doc-semantic-verify/` (and never `*.qnt`), it outputs `docs-only=true` and disables all 6 heavy jobs (`no-std-reentry`, `kernel-no-std`, `embedded-link-check`, `execution-host-link-check`, `fsm-timer-scan-coverage`, `condition-one-coverage`). `ci.yml` then runs only `docs-check` on `ubuntu-latest`.
- **Fail-closed exclusions in `select_pr_ci_jobs.py`**: Markdown files inside `.github/*`, `crates/*`, `tools/*/src/*`, and `tools/*/tests/*` are excluded from `docs-only` because Rust tests and builds can read them (for example, `include_str!` or UI test fixtures). Any diff error, empty file list, missing base SHA, or unknown path falls back to `docs-only=false` and enables every heavy job.
- **`on.push.paths-ignore` in `ci.yml`**: ignores `docs/**/*.md`, `website/**`, `tools/doc-semantic-verify/**`, and the root Markdown files `README.md`, `README.ja.md`, `AGENTS.md`, `AGENTS.ja.md`, `CLAUDE.md`, and `SECURITY.md` on `push: main` (with `!**/*.qnt` negation). Merges touching only those ignored paths skip `ci.yml` and never enter the `ci-push-main` concurrency group. Other Markdown paths allowed by `select_pr_ci_jobs.py` on pull requests, such as `scripts/issue-263/README.md`, are not ignored on push and can still enter `ci-push-main`.
- **`scripts/detect_docs_ci_changes.py` (in `docs-ci.yml`)**: independently decides whether to run `docs-hygiene`, `website-check`, and `doc-semantic-verify` on `ubuntu-latest`. On any diff error or missing base SHA, it fails closed and enables every check whose repository entrypoint exists. `Docs CI Gate` verifies that each job either succeeded when required or was skipped when not required.

### 3. Parallel merge queue entries

Open PRs do not need to be stacked. Enqueue each PR on `main`; the queue builds up to `max_entries_to_build` entries at once, each on the tree of the entries ahead of it, and removes only an entry whose checks fail. A docs-only merge on `main` no longer invalidates other PRs, because nothing is compared with a recorded tree.

### 4. Fork PR security isolation and least privilege

Self-hosted runners execute code from the checked-out branch, so untrusted fork pull requests must never reach them.
The workflows enforce isolation and least privilege across five controls:

- **Self-hosted runner guards**: `ci.yml`, `quint-verify.yml`, and `lean-verify.yml` gate self-hosted runner labels behind `github.event.pull_request.head.repo.full_name == github.repository`. Fork PRs automatically fall back to GitHub-hosted `ubuntu-latest` or `ubuntu-24.04`.
- **Same-repo precondition artifacts**: `record-precondition` in `docs-ci.yml` runs only when `head.repo.full_name == github.repository`. Fork PRs cannot forge or upload official precondition artifacts.
- **Minimal `permissions` and `persist-credentials: false`**: Workflows default to `contents: read` or `{}` and grant elevated scopes only to narrow, isolated jobs: `issues: write` in `quint-net.yml` and `requirements-trace-daily.yml`, `contents: write` in `spec-port-gaps.yml`'s `publish` job and `line-count.yml`'s `publish-badges` job (which pushes through a `GIT_ASKPASS` helper, so the token never appears in a URL or command argument), `actions: write` in `merge-group-sweep.yml`, `actions: read` plus `security-events: write` in `codeql.yml`'s `analyze` job, `pull-requests: write` in `labeler.yml`'s `label` job, `security-events: write` and `id-token: write` in `scorecard.yml`'s `analysis` job, and `id-token: write` in `codspeed.yml`'s `benchmarks` job (OIDC upload to CodSpeed). `merge-line.yml` keeps its `GITHUB_TOKEN` read-only and acts only through a GitHub App installation token that it creates in act mode. Checkouts in `codeql.yml`, `codspeed.yml`, `docs-ci.yml`, `ignored-tests.yml`, `line-count.yml`, `merge-group-sweep.yml`, `merge-line.yml`, `quint-net.yml`, `requirements-trace.yml`, `requirements-trace-daily.yml`, `scorecard.yml`, `security.yml`, `spec-port-gaps.yml`, and selected jobs in `ci.yml`, `bug-pr-mbt.yml`, and `quint-verify.yml` pass `persist-credentials: false` so Git credentials are not written to `.git/config`. Other checkouts, including `lean-verify.yml`, `ledger-domain-differential.yml`, and the remaining jobs in `ci.yml`, `bug-pr-mbt.yml`, and `quint-verify.yml`, omit `persist-credentials: false` and retain default credentials until post-job cleanup.
- **Pinned actions and binary digests**: Full commit SHA pinning is applied to specific security-sensitive, observability, and precondition actions: `actions/upload-artifact@ea165f8d...` in `docs-ci.yml`'s `record-precondition` job and in `line-count.yml` and `scorecard.yml`, `actions/checkout@11d5960a...` in `security.yml`, `codeql.yml`, `codspeed.yml`, `line-count.yml`, and `scorecard.yml`, `CodSpeedHQ/action@ca909ca8...` and `Swatinem/rust-cache@d1527c8f...` in `codspeed.yml`, `actions/download-artifact@d3f86a10...` in `line-count.yml`, `aquasecurity/trivy-action@ed142fd0...` in `security.yml`, `ossf/scorecard-action@23f22cd4...` and `github/codeql-action/upload-sarif@536ab0cf...` in `scorecard.yml`, `github/codeql-action/{init,analyze}@536ab0cf...` in `codeql.yml`, `actions/github-script@3a2844b7...` (`v9.0.0`) in `labeler.yml`, and `j5ik2o/ci/actions/quint-verify@e6ce0887...` in `quint-verify.yml`. Other artifact steps use major version tags instead of commit SHAs: `actions/upload-artifact@v7` in `ci.yml`, `actions/upload-artifact@v4` in `lean-verify.yml`'s `verify` job, and `actions/upload-artifact@v4` and `actions/download-artifact@v4` in `spec-port-gaps.yml`. Downloaded toolchains (`quint_evaluator` in `.github/actions/quint-evaluator/action.yml`, Aeneas and Lean releases in `lean-verify.yml`, `tokei` `v12.1.2` in `line-count.yml`, and `cargo-audit` `v0.23.0` in `security.yml`) are verified against hardcoded SHA-256 digests.
- **PR labels**. When opening, synchronizing or reopening a PR requests a `Security` run, `Labeler` processes only the single associated PR whose base branch and head repository ID, branch and SHA match. It reads the configuration at the default branch commit (`context.sha`) and treats changed paths as data. It never loads PR code, PR configuration or run artifacts.
- **Label recovery**. Merge conflicts or CI skip directives can prevent a `Security` run. Reruns emit no `requested` event, and fork runs can omit the PR number. At minute 37 of every hour the default branch workflow checks each open PR separately. If GitHub delays or drops a scheduled run, the next run checks again. Both paths recheck that the PR is open and its head and base are unchanged just before calling `issues.addLabels` for missing labels. Existing labels survive, and a manually removed label returns if its paths still match.

### 5. Static self-verification of workflows and cache hygiene

Workflow configuration bugs often surface only after merge or inside a busy Merge Queue.
Two local and CI test suites validate workflow YAML before it lands:

- **`scripts/check_workflows.py`**: runs in `scripts/check_fast_gates.sh` and enforces seven static rules on `.github/workflows/*.yml`:
  1. `edited`: any workflow subscribing to `pull_request` `edited` must guard every job with `github.event.changes.base` so bot body edits do not trigger redundant runs.
  2. `bot-events`: workflows triggered by `issue_comment`, `pull_request_review`, or `pull_request_review_comment` must include the PR number in `concurrency.group`.
  3. `windows-shell`: multi-line `run` steps on Windows (or dynamic matrix runners) must set `shell: bash` so intermediate command failures are not masked by PowerShell.
  4. `skipped-needs`: any job depending on a job that survives skipped ancestors (`always()` or `cancelled()`) must also declare `always()` or `cancelled()` so GitHub Actions does not silently skip the downstream job.
  5. `rust-cache-save-policy`: every `Swatinem/rust-cache` step must set `save-if: ${{ github.event_name == 'push' && github.ref == 'refs/heads/main' }}` (or `false`).
  6. `check-pr`: every step and `cargo` invocation in `ci.yml`'s `check` job must match `scripts/check_pr.sh` (or be explicitly listed as CI-only with a reason).
  7. `pull-request-target-checkout`: no step of a workflow triggered by `pull_request_target` may use `actions/checkout`, because the run holds a write token and the base repository's secrets that a checked-out PR head could use (`#501`).
- **`scripts/workflow_triggers_test.py`**: replays GitHub Actions trigger, concurrency, and gate expressions offline, including negative controls for past regressions.

**Cache save policy and architecture isolation**:
GitHub Actions enforces a 10 GiB per-repository cache limit. Saving `Swatinem/rust-cache@v2` only on `push` to `refs/heads/main` keeps warm base caches available to PRs while preventing per-PR uploads from evicting shared caches (`#230`).
Where jobs run across `X64` and `ARM64` or multiple shards, caches are isolated by key: the pinned `j5ik2o/ci/actions/quint-verify` keys its Apalache cache with `${{ runner.arch }}`, `ci.yml` keys Quint MBT Rust caches per shard (`quint-mbt-${{ matrix.shard }}`), `lean-verify.yml` keys Aeneas and Lean Layer 1 and Layer 2 caches with `${{ runner.arch }}`, and `.github/actions/quint-evaluator/action.yml` keys its cache by `${{ runner.os }}-${{ runner.arch }}` with per-architecture SHA-256 verification.

### 6. Self-hosted runner architectures

The `fraktor` pool can mix ARM64 and X64 slots (#598). Every self-hosted job picks a side in `SELF_HOSTED_RUNNERS` of `scripts/workflow_triggers_test.py`, and the test fails for a self-hosted job that picks none:

- **Architecture-independent** jobs ask for `[self-hosted, linux, fraktor]`, plus `fraktor-pr` on a same-repo `pull_request`, so a slot of either architecture takes them: `quint-parts`, the `specs`, `fixtures`, and `mutants` parts of `quint`, the `Fraktor CI Gate` merge group run, and the self-hosted jobs of `quint-verify.yml`.
- **ARM64-only** jobs keep `ARM64` in their labels because they build and run native Rust code: `check`, `fast-gates` (its python tests build Rust and `check:aislop` runs `cargo clippy`), the `mbt` part of `quint`, `no-std-reentry`, `kernel-no-std`, the Linux row of `execution-host-link-check`, `embedded-link-check`, `fsm-timer-scan-coverage`, and `condition-one-coverage`. Lean `verify` stays on its own `fraktor-lean` slot.

### 6. Draft PRs run only the GitHub-hosted checks

A Draft PR cannot be merged or enqueued, so its runs leave the self-hosted runners to the merge queue (#640). A `pull_request` run of a Draft skips every job that would take a self-hosted runner: `check`, `quint-parts`, `quint`, and the six selected heavy jobs in `ci.yml`, `quint-verify-pr` and `quint-verify-full-changed` in `quint-verify.yml`, and `verify` in `lean-verify.yml`. `fast-gates` runs on `ubuntu-latest`, as it does for a fork PR, and adds `cargo fmt --check`, beside `pr-ci-jobs`, `docs-check`, `id-allocator`, and `windows`.

Each gate requires the jobs that ran, passes, and writes a notice and a step summary line saying that the heavy checks were skipped because the PR is a Draft. Marking the PR ready (`ready_for_review`, subscribed by `main-pr-ci.yml`, `ci.yml`, `quint-verify.yml`, and `lean-verify.yml`) starts a run on the same head that runs every heavy job. That run takes the PR's concurrency group and waits for the Draft run. Its gate reports only when its heavy jobs finish, so until then the Draft-time success is still the newest required check on the head. A Draft success never means that the heavy checks ran. The merge line counts only required checks that started after the PR last became ready (#646). A re-run of a Draft-time run after the PR became ready replays `draft: true` and passes the gates without the heavy checks; #648 tracks reading the current draft state instead. The merge group runs every check in either case. Every later `synchronize` runs the heavy jobs as before. `merge_group` and `push: main` runs are unchanged. `scripts/workflow_triggers_test.py` replays these events.

## Related references

- [`.github/` directory overview](../index.md) ([日本語版](../index.ja.md))
- [GitHub workflow guide](../../docs/guides/github-workflow.md) ([日本語版](../../docs/guides/github-workflow.ja.md))
- [Pre-PR verification and enforcement](../../docs/guides/enforcement.md) ([日本語版](../../docs/guides/enforcement.ja.md))
- [PR CI path-skip design](../../docs/design/ci-pr-path-skip-design.md)
- [Markdown-only CI skip design](../../docs/design/ci-md-only-skip-design.md)
- [Formal verification mandatory gate design](../../docs/design/formal-verification-mandatory-gate.md)
