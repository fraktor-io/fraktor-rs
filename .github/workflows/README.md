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
        Label_PR["labeler.yml (path labels from default branch config)"]

        PR_Event --> Main_PR
        PR_Event --> Docs_PR
        PR_Event --> Quint_PR
        PR_Event --> Lean_PR
        PR_Event --> Aux_PR
        Aux_PR -->|Security requested| Label_PR
        Hourly["schedule (37 * * * *)"] --> Label_PR
    end

    subgraph L2["Layer 2: merge_group (Change-selected checks on the queue's tree)"]
        MG_Event["merge_group checks_requested"]
        MG_Main["main-pr-ci.yml calls ci.yml (jobs selected from base_sha..head_sha)"]
        MG_Docs["docs-ci.yml (docs jobs selected from base_sha..head_sha)"]
        MG_Quint["quint-verify.yml (PR shards and full budget for the changed specs and their importers)"]
        MG_Lean["lean-verify.yml (Lean proofs of the changed targets)"]
        MG_Other["bug-pr-mbt.yml, requirements-trace.yml, merge-group-sweep.yml"]
        MG_Gates["Required gates: Fraktor CI Gate, Quint Verify Gate, Lean Verify Gate"]

        MG_Event --> MG_Main
        MG_Event --> MG_Docs
        MG_Event --> MG_Quint
        MG_Event --> MG_Lean
        MG_Event --> MG_Other
        MG_Main --> MG_Gates
        MG_Docs --> MG_DocsGate["Docs CI Gate (optional)"]
        MG_Quint --> MG_Gates
        MG_Lean --> MG_Gates
        MG_Other --> MG_Gates
    end

    subgraph L3["Layer 3: push to main and schedule (Safety net, cache population, periodic audits)"]
        Push_Main["push to main"]
        Smoke["main-smoke.yml (build and fast gates on each push; fraktor-pr)"]
        Hourly["hourly schedule on main (17 * * * *)"]
        CI_Main["ci.yml (full Rust and Quint safety net on its hourly schedule; saves rust-cache on main only)"]
        Docs_Main["docs-ci.yml, line-count.yml, and scorecard.yml"]
        Quint_Net["quint-net.yml (workflow_run on CI failure; opens tracking issue)"]
        Sched["Scheduled audits: quint-verify (weekly), lean-verify (hourly, full), ignored-tests (daily), bench-actor-compare (daily), fuzz (daily), security (daily), codeql (weekly and daily), codspeed (daily), requirements-trace-daily (daily), line-count (daily), linux-coverage (daily), scorecard (weekly), spec-port-gaps (weekly)"]

        MG_Gates --> Push_Main
        Push_Main --> Smoke
        Hourly --> CI_Main
        Push_Main --> Docs_Main
        CI_Main --> Quint_Net
    end
```

## Complete 30-workflow inventory

The table below lists every workflow under `.github/workflows/`, verified directly against each YAML definition.

| Workflow | Triggers | Runner environment | Role | Required gate job |
|---|---|---|---|---|
| [`main-pr-ci.yml`](main-pr-ci.yml) (`Main PR CI`) | `pull_request` (`main`: `opened`, `synchronize`, `reopened`, `ready_for_review`), `merge_group` (`checks_requested`) | Both events use `ubuntu-latest` for `gate` and call `ci.yml` for `ci` | Main PR and merge queue entry point; runs the `ci.yml` jobs selected for the PR's change or for the merge group's `base_sha..head_sha` | `Fraktor CI Gate` |
| [`ci.yml`](ci.yml) (`CI`) | `pull_request` (`branches-ignore: [main]`; `opened`, `synchronize`, `reopened`, `ready_for_review`), `schedule` (`17 0-2,4-23 * * *` and `17 3 * * *`, hourly on `main`), `workflow_call`, `workflow_dispatch` | Same-repo `pull_request` runs self-hosted Linux jobs on `[self-hosted, linux, fraktor, fraktor-pr]` and `merge_group` uses `[self-hosted, linux, fraktor-mq]`; the hourly run on `main` uses `[self-hosted, linux, fraktor, fraktor-pr]` for those jobs (#1217); fork PRs fall back to `ubuntu-latest`; `id-allocator` and `quint-parts` stay on `ubuntu-latest`; `windows` uses `windows-latest`; on `main`, `windows`, `id-allocator` (armv5te under qemu-user) and the macOS row of `execution-host-link-check` run only in the daily 03:17 UTC run (`PLATFORM_SCHEDULE`), since no self-hosted Windows or macOS runner exists; `execution-host-link-check` uses Linux and macOS | Core Rust, fast-gates, Quint/MBT replays, `no_std`, coverage, Windows, and `docs-check` suite; writes `Swatinem/rust-cache@v2` on the hourly run on `main`. A push to `main` starts no heavy job (#1217) | None directly (exposed through `Fraktor CI Gate` in `main-pr-ci.yml`) |
| [`docs-ci.yml`](docs-ci.yml) (`Docs CI`) | `pull_request` (`main`: `opened`, `synchronize`, `reopened`, `ready_for_review`), `merge_group` (`checks_requested`), `push` (`main`), `workflow_dispatch` | `ubuntu-latest` (all jobs) | Independent docs public hygiene, website build and verification, and doc semantic verification, selected from the change on `pull_request` and `merge_group` | `Docs CI Gate` |
| [`quint-verify.yml`](quint-verify.yml) (`Quint Verify`) | `pull_request` (`opened`, `synchronize`, `reopened`, `ready_for_review`), `merge_group` (`checks_requested`), `schedule` (`0 18 * * 6`, weekly), `workflow_dispatch` | Detection and gate use `ubuntu-latest` on every event, so they never queue behind heavy jobs on the self-hosted pools (#1319, #853). Shards, full changed specs and time margins use `[self-hosted, linux, fraktor-mq]` for merge groups, `[self-hosted, linux, fraktor, fraktor-pr]` for same-repo PRs and `ubuntu-latest` for forks. Scheduled and manual full runs use `[self-hosted, linux, fraktor]` | Apalache model checking of `.qnt` specs across 7 time-balanced PR shards plus full-budget checks on changed specs, on `pull_request` and `merge_group` | `Quint Verify Gate` |
| [`quint-result-record.yml`](quint-result-record.yml) (`Quint Result Record`) | `workflow_run` (`Quint Verify`, `completed`, Ready PRs only) | `ubuntu-latest` | Records the specs a same-repository pull request's Quint Verify run passed as Actions cache entries in the `refs/heads/main` scope (`scripts/quint_result_record.py`), so a later run with the same inputs skips them (#597) | None (post-run recorder) |
| [`lean-verify.yml`](lean-verify.yml) (`Lean Verify`) | `pull_request` (`opened`, `synchronize`, `reopened`, `ready_for_review`), `merge_group` (`checks_requested`), `workflow_dispatch`, `schedule` (`17 * * * *`, hourly on `main`, every target; a push to `main` starts no proof, #1217) | Change detection and gate use `ubuntu-latest` on every event, so they never queue behind heavy jobs on the self-hosted pools (#1319, #853); `[self-hosted, linux, fraktor-lean]` for `verify` on same-repo PRs, `merge_group`, and `schedule` (`ubuntu-24.04` fallback for fork PRs) | Charon and Aeneas extraction, Lean 4 proof and axiom verification (`tools/lean/targets/*.json`), and Rust correspondence checks for the changed targets, on `pull_request` and `merge_group` | `Lean Verify Gate` |
| [`bug-pr-mbt.yml`](bug-pr-mbt.yml) (`Bug PR MBT`) | `pull_request` (`main`: `opened`, `reopened`, `synchronize`), `merge_group` (`checks_requested`) | `ubuntu-latest` | Triages bug-closing PRs, reports MBT evidence (`scripts/bug_pr_mbt.py`), and enforces the bug shift-left section (`scripts/bug_pr_shift_left.py --enforce`) | `Bug PR MBT evidence` |
| [`requirements-trace.yml`](requirements-trace.yml) (`Requirements trace`) | `pull_request` (`main`: `opened`, `synchronize`, `reopened`, `ready_for_review`, Ready only, path-filtered to requirements, crates, ledger, replays, and trace tools), `merge_group` (`checks_requested`) | `ubuntu-latest` | Diff-scoped requirements traceability check ensuring the change adds no new breaks between specs, implementations, and evidence | None (`Requirements trace (changed)`, non-required) |
| [`merge-group-sweep.yml`](merge-group-sweep.yml) (`Merge Group Sweep`) | `merge_group` (`checks_requested`) | `ubuntu-latest` | Cancels unfinished `merge_group` runs whose temporary merge queue branch has been deleted (`scripts/merge_group_sweep.py`) | None (operational sweep) |
| [`pr-review-signal.yml`](pr-review-signal.yml) (`PR Review Signal`) | PRs targeting main (opened, reopened, synchronize, ready_for_review, closed), reviews submitted or dismissed and review comments created or deleted on any base | `ubuntu-latest` | Runs only a fixed echo command with no token permissions, checkout, secrets or artifacts. New signals cancel earlier runs for the same PR. | None |
| [draft-ready.yml](draft-ready.yml) | Workflow and check suite completions, schedule, manual dispatch | ubuntu-latest | Reconciles draft promotion from main. | None |
| [pr-readiness.yml](pr-readiness.yml) | Completion of `PR Review Signal` via `workflow_run`, main pushes and a five-minute schedule | ubuntu-latest | Base changes do not trigger an immediate run. The five-minute sweep picks up moves into and out of main. A read-only build from main supplies the status writer. One status per SHA covers open PRs targeting main. A paginated all-clear returns error because separate pages can hide alternating unresolved threads. Failed confirmation triggers best-effort correction of newly published successes. | None |
| [pr-readiness-tests.yml](pr-readiness-tests.yml) | Ready PRs (including `ready_for_review`), merge group and main push | ubuntu-latest | Runs Rust CLI regressions and Quint traces without path selection. | None |
| [`merge-line.yml`](merge-line.yml) (`Merge Line`) | `check_suite` (`completed`), `workflow_run` (`Main PR CI`, `Docs CI`, `Quint Verify`, `Lean Verify`, `Bug PR MBT`, `completed`), `schedule` (`*/5 * * * *`) | `ubuntu-latest` | Moves the merge line (`scripts/merge_line.py`, `scripts/merge_line_github.py`): `bug` label first, then larger change, then oldest created; skips PRs with failed or running required checks (a required check that started before the PR last became ready for review, such as a Draft run's gate, counts as not reported yet), unresolved review threads, conflicts or the `merge-hold` label; arms auto-merge pinned to the head commit of every PR with a ready merge state and no auto-merge yet, including PRs behind `main` (the merge group tests them on `main`), and updates no branch. The owner of a conflicting PR gets one comment per head. A head the merge queue removed with a failure is skipped until a new push and carries the `queue:ejected` label meanwhile. An ejected head stays skipped even if only the PR checks are rerun on the same head; only a new push makes it eligible again. The job summary lists each pair of armed PRs that touch the same files, with the shared paths. The repository variable `MERGE_LINE_STAGE=1` restores version 1 (only the first ready PR that contains `main` is armed, the first two green PRs behind `main` get update-branch, and nothing moves while the merge queue holds a PR). Shadow mode (job summary only) unless the repository variable `MERGE_LINE_MODE` is `act`, which uses a GitHub App token | None (merge line manager) |
| [`ignored-tests.yml`](ignored-tests.yml) (`Ignored tests`) | `schedule` (`40 17 * * *`, daily), `workflow_dispatch`, `workflow_call` | `ubuntu-latest` | Audits that no `#[ignore]` reason references a closed issue and runs `cargo test -- --ignored` for the workspace and `tools/kernel-source-tests` | None (nightly audit) |
| [`fuzz.yml`](fuzz.yml) (`Fuzz`) | `schedule` (`13 19 * * *`, daily), `workflow_dispatch` | `ubuntu-latest` (matrix, one job per target) | Lists the `[[bin]]` targets of `fuzz/Cargo.toml` with `cargo metadata`, so a new target needs no workflow change. Runs each `cargo-fuzz` target of the standalone `fuzz/` workspace for 15 minutes on a pinned nightly with `cargo-fuzz` `0.13.2`, and uploads the crashing input as a 14-day artifact when a target fails ([`fuzz/README.md`](../../fuzz/README.md)) | None (nightly fuzzing; never runs on `pull_request`, `merge_group`, or `push`) |
| [`security.yml`](security.yml) (`Security`) | `pull_request` (`opened`, `synchronize`, `reopened`), `schedule` (`17 3 * * *`, daily; a push to `main` starts no scan, #1217), `workflow_dispatch` | `ubuntu-latest` | Runs Trivy filesystem vulnerability, misconfiguration (`HIGH,CRITICAL`), and secret (`UNKNOWN` to `CRITICAL`) scans in one job, reporting only rule IDs and counts. A separate `cargo-audit` job (`contents: read`, 15 minutes) runs `scripts/check_cargo_audit.py` with a SHA-256-verified `cargo-audit` `v0.23.0` binary against every tracked `Cargo.lock`. It fails on any RustSec vulnerability or unreadable report and lists unmaintained and yanked crates in the job summary without failing | None (security scan) |
| [`codspeed.yml`](codspeed.yml) (`CodSpeed`) | `pull_request` (`main`: `opened`, `synchronize`, `reopened`, path-filtered to `crates/**`, `benchmarks/codspeed/**`, `Cargo.toml`, `rust-toolchain.toml`, and itself), `schedule` (`43 4 * * *`, daily on `main`; a push to `main` starts no run, #1217), `workflow_dispatch` | `ubuntu-latest` (same-repo PRs only; fork PRs start no job) | Builds `benchmarks/codspeed` with `cargo codspeed build` and runs it in CodSpeed CPU simulation (`CodSpeedHQ/action`, OIDC upload); CodSpeed reports the change against the `main` baseline, which the daily run records, on the PR. Each scheduled and manual run has its own concurrency group | None (performance report) |
| [`bench-actor-compare.yml`](bench-actor-compare.yml) (`Actor Compare Benchmarks`) | `schedule` (`19 18 * * *`, daily), `workflow_dispatch` | `ubuntu-latest` | Runs `benchmarks/actor-compare` with `--locked -- --test` to detect compile or runtime bit-rot and checks `benchmarks/actor-compare/Cargo.lock` with `cargo deny` against `deny.toml` | None (scheduled smoke check) |
| [`codeql.yml`](codeql.yml) (`CodeQL`) | `pull_request` to `main` (`opened`, `synchronize`, `reopened`, `ready_for_review`), weekly and daily `schedule` (`29 5 * * 1`, `11 6 * * *`; a push to `main` starts no analysis, #1217), `workflow_dispatch` | `ubuntu-latest` | PRs with no matching paths start neither the workflow nor the selector. Drafts run no jobs. On matching ready PRs, `dorny/paths-filter` selects affected languages. CodeQL configuration changes and non-PR runs scan all four languages (Rust, Python, Actions, JavaScript/TypeScript). | None (security scan) |
| [`main-smoke.yml`](main-smoke.yml) (`Main Smoke`) | `push` (`main`) | `[self-hosted, linux, fraktor, fraktor-pr]` (`SMOKE_RUNNER`) | The light test of each push to `main` (#1217): `build` runs `cargo test --locked --workspace --no-run`, the test build of PR CI's check-inventory (`cargo build --all-targets` would also build libraries with `test = false` as benches and fail to link, #1344), and `fast-gates` runs the same steps as `ci.yml`'s `fast-gates`. Each push takes the `main-smoke-<sha>` group and is never cancelled. `check-workflows` keeps exactly these two jobs on the `fraktor-pr` pool, never on GitHub's runners | None |
| [`quint-net.yml`](quint-net.yml) (`Quint Net`) | `workflow_run` (`CI`, `completed`, `main`) | `ubuntu-latest` | Post-merge safety net that opens or updates a GitHub issue (`scripts/quint_net_report.py`) if the hourly `CI` run on `main` fails or cancels on a Quint spec or fixture part | None (post-merge reporter) |
| [`requirements-trace-daily.yml`](requirements-trace-daily.yml) (`Requirements trace daily`) | `schedule` (`0 1 * * *`, daily), `workflow_dispatch` | `ubuntu-latest` | Full-repository traceability check against the pinned Apache Pekko baseline (`tools/requirements-trace/trace_daily.py`), maintaining one tracking issue and step-summary tables | None (daily audit) |
| [`ledger-domain-differential.yml`](ledger-domain-differential.yml) (`Ledger Domain Differential`) | `pull_request` (Ready only, including `ready_for_review`, path-filtered to `tools/ledger-domain/**`, `ledger/tools/**`, and itself), `workflow_dispatch` | `ubuntu-24.04` | Differential testing of the Rust ledger domain model against the Python ledger tools across 3 seeds (20,000 random nodes per seed) | None (path-filtered check) |
| [`spec-port-gaps.yml`](spec-port-gaps.yml) (`Spec port gaps`) | `schedule` (`0 0 * * 1`, weekly), `workflow_dispatch` | `ubuntu-latest` | Regenerates `docs/baseline/v2.0.0-spec-port-gaps.md` in a read-only `render` job and pushes a fresh `chore/spec-port-gaps-refresh-<run-id>-<attempt>` branch in an isolated `publish` job | None (scheduled refresh) |
| [`linux-coverage.yml`](linux-coverage.yml) (`Linux line coverage`) | `schedule` (`30 3 * * *`, daily), `workflow_dispatch`. The `coverage` job runs only on the `main` branch | `ubuntu-24.04` (`coverage`), `ubuntu-latest` (`publish-badge`) | Measures Rust line coverage from workspace unit and integration tests and retains HTML and LCOV reports for 14 days. The Rust `coverage-badge` binary in `tools/xtask` turns the verified `llvm.info` into Shields.io endpoint JSON `coverage.json` and writes a Markdown table to `$GITHUB_STEP_SUMMARY`; it exits non-zero without writing the badge on a malformed or inconsistent LCOV input or `LF == 0`. On `main` `schedule` and `workflow_dispatch` runs only, the `publish-badge` job pushes `coverage.json` to the single-commit orphan `badges` branch, keeping every other file there (`loc.json`, `loc-rust.json`). An in-progress run is never cancelled | None (observability) |
| [`sonarqube-cloud.yml`](sonarqube-cloud.yml) (`SonarQube Cloud`) | Push to `main`, daily at 02:47 UTC, or manual dispatch on `main` | `ubuntu-latest` | Scans production Rust sources for quality issues and duplication. Other refs skip with a notice. Without `SONAR_TOKEN` on `main`, automatic runs skip analysis and manual runs fail. | None |
| [`line-count.yml`](line-count.yml) (`Line count`) | `push` (`main`), `schedule` (`23 4 * * *`, daily), `workflow_dispatch` | `ubuntu-latest` | `tokei` (`v12.1.2` SHA-256-verified binary) line-of-code report respecting `.gitignore` (excluding `Cargo.lock`, `package-lock.json`, and `uv.lock`); the read-only `line-count` job writes a Markdown breakdown table to `$GITHUB_STEP_SUMMARY` and uploads `loc.json` as an artifact. On `main` only, the `publish-badges` job renders Shields.io endpoint JSON with the `loc-badges` binary of `tools/xtask` in a step without the token (`loc-rust.json` counts only Rust product code: `crates/*/src/**` outside testkit crates and test modules), appends its Total, Rust product, and excluded-category breakdown to `$GITHUB_STEP_SUMMARY`, and pushes them to the single-commit orphan `badges` branch, keeping every other file there (`coverage.json` from `linux-coverage.yml`). An in-progress run is never cancelled, and a rerun whose commit is no longer the `main` head skips the push | None (observability) |
| [`scorecard.yml`](scorecard.yml) (`Scorecard`) | `branch_protection_rule`, `schedule` (`41 2 * * 1`, weekly), `push` (`main`), `workflow_dispatch` | `ubuntu-latest` | OpenSSF Scorecard (`ossf/scorecard-action` `v2.6.0`) supply-chain analysis of the default branch only; publishes signed results to the Scorecard API (`publish_results: true`), uploads `results.sarif` as a 5-day artifact, and sends it to GitHub code scanning. The job keeps to the Scorecard publish restrictions: no `env` or `defaults`, no `run` steps, and only allowlisted actions | None (supply-chain audit) |
| [`labeler.yml`](labeler.yml) (`Labeler`) | `Security` via `workflow_run` (`requested`, Ready PRs only) and `schedule` at minute 37 of each hour | `ubuntu-latest` | Matches each PR's changed paths against [`../labeler.yml`](../labeler.yml) at the run's default branch SHA and adds missing labels | None (optional labeling) |

## Design deep-dives

### 1. Change-selected checks in `merge_group`

A merge queue entry is `main` plus the PRs ahead of it plus its own PR, a tree no PR run has seen. Main PR CI, Quint Verify, Lean Verify, and Docs CI apply their PR selection rules to the diff between `merge_group.base_sha` and `merge_group.head_sha` (#576, #637).

- **Main PR CI** calls `ci.yml`. `pr-ci-jobs` runs `scripts/select_pr_ci_jobs.py --event merge_group`, which applies the same path rules as for a PR to `main`: a docs-only change runs only `docs-check`, and any other change runs `check`, `fast-gates` (every fast gate, as `scripts/select_fast_gates.py` selects in GitHub Actions), `quint-parts` and `quint`, `id-allocator`, `windows`, and the heavy jobs its paths select. `scripts/ci_quint_parts.py` reports `specs=unchanged` for a group with no Quint input, which `Fraktor CI Gate` accepts with the reason.
- **Quint Verify** runs `scripts/quint_changes.py` and `scripts/quint_pr_shards.py` against `merge_group.base_sha`, then the 7 PR shards and `scripts/quint_full_frame.py`'s full-budget check of the changed specs and the specs that import them.
  A spec whose inputs (the manifest entry, the mode, the Quint and Apalache versions, the action commit, and the spec and every `.qnt` it imports) already passed in a pull request run is skipped and named in the log with its key (`scripts/quint_result_cache.py`, #597). Only `quint-result-record.yml`, from the default branch, writes these records: it accepts only a same-repository `pull_request` run whose head (from its merge base with `main`) and tested merge change no `.github/`, `scripts/`, dotfile or npm package file, keeps the jobs the Actions API reports as successful, and recomputes every key from the tested commit. A run whose change touches the registration, the planner, the recorded-pass scripts or either workflow ignores the records and runs every spec. A missing or unreadable record runs the spec, fork pull requests neither read nor write the records, and the weekly full run ignores them.
- **Lean Verify** runs `scripts/lean_verify_ci.py changes --event merge_group` and proves the selected targets on `fraktor-lean`.
- **Docs CI** uses `detect-doc-changes` to compare `HEAD^1..HEAD` on a PR. For a merge group, it compares `merge_group.base_sha` with `HEAD` so changes from earlier commits in the group also count (#637).

Each workflow runs `Verify merge group parents`. The job fails unless the checkout matches `merge_group.head_sha` and its first-parent history contains `merge_group.base_sha`. CI and Quint Verify use `fraktor-mq` for self-hosted merge group jobs (see [Self-hosted runner architectures](#6-self-hosted-runner-architectures)).

- **Main PR CI** selects jobs in `pr-ci-jobs` before checking parents. A missing base, failed fetch, or unreadable diff sets `docs-only=false` and enables all six heavy jobs. The selected `check` or `docs-check` job then verifies the parents.
- **Quint Verify** and **Lean Verify** check parents first in `changes`. A failed base fetch or diff fails `changes` and its corresponding `Quint Verify Gate` or `Lean Verify Gate`. Lean's `base_commit` stops on an empty base or a failed fetch.
- **Docs CI** checks parents first in `detect-doc-changes`. If the subsequent diff fails, the selector enables public hygiene and each website or semantic check whose entry point exists.

### 2. Mutual separation of Docs CI and Rust/Quint CI

Documentation, website, and semantic-verification edits should not wait for Rust toolchains or consume self-hosted runners, while code or `.qnt` edits should not run unrelated website builds.
Two independent path selectors enforce this split with fail-closed defaults:

- **`scripts/select_pr_ci_jobs.py` (in `ci.yml`)**: inspects changed paths for `pull_request` and `merge_group` targeting `main`. When every changed file is an allowed Markdown file, under `website/`, or under `tools/doc-semantic-verify/` (and never `*.qnt`), it outputs `docs-only=true` and disables all 6 heavy jobs (`no-std-reentry`, `kernel-no-std`, `embedded-link-check`, `execution-host-link-check`, `fsm-timer-scan-coverage`, `condition-one-coverage`). `ci.yml` then runs only `docs-check` on `ubuntu-latest`.
- **Fail-closed exclusions in `select_pr_ci_jobs.py`**: Markdown files inside `.github/*`, `crates/*`, `tools/*/src/*`, and `tools/*/tests/*` are excluded from `docs-only` because Rust tests and builds can read them (for example, `include_str!` or UI test fixtures). Any diff error, empty file list, missing base SHA, or unknown path falls back to `docs-only=false` and enables every heavy job.
- **Hourly heavy checks in `ci.yml`**: `ci.yml` has no `push` trigger. It asks GitHub to start a run on `main` at minute 17 of every hour (`schedule`, pinned as `HEAVY_SCHEDULE` and `PLATFORM_SCHEDULE` by `check-workflows`; the run requested for 03:17 UTC alone also runs `windows`, `id-allocator` and the macOS link row), and a push to `main` runs only `main-smoke.yml`. GitHub may delay or drop scheduled runs, so the cron requests a cadence and does not guarantee one; each delivered run checks one snapshot of `main`. The 23 hosted jobs belong to the old setup, which ran the heavy checks on every push to `main`: about 31 minutes and 23 hosted jobs per push, projected above the 20 concurrent hosted jobs of the Free plan for 21% of a 15-hour window (33% of its last 5 hours) if every push had run (#1217). The jobs that route same-repository PRs to self-hosted runners take `[self-hosted, linux, fraktor, fraktor-pr]` on the hourly run as well, so it does not wait behind the hosted-runner limit. Each run takes a group of its own and is never cancelled.
- **`scripts/detect_docs_ci_changes.py` in `docs-ci.yml`** selects `docs-hygiene`, `website-check`, and `doc-semantic-verify` independently. After detection succeeds, only selected jobs run on `ubuntu-latest`. Unless the run is cancelled, `Docs CI Gate` requires successful detection, success for each selected job, and a skipped result for each unselected job. Branch protection does not require this gate.

### 3. Parallel merge queue entries

Open PRs do not need to be stacked. Enqueue each PR on `main`; the queue builds up to `max_entries_to_build` entries at once, each on the tree of the entries ahead of it, and removes only an entry whose checks fail.

### 4. Fork PR security isolation and least privilege

Self-hosted runners execute code from the checked-out branch, so untrusted fork pull requests must never reach them.
The workflows enforce isolation and least privilege across five controls:

- **Self-hosted runner guards**: `ci.yml`, `quint-verify.yml`, and `lean-verify.yml` gate self-hosted runner labels behind `github.event.pull_request.head.repo.full_name == github.repository`. Fork PRs automatically fall back to GitHub-hosted `ubuntu-latest` or `ubuntu-24.04`. Every job of these three workflows that can take a self-hosted runner gets its `runs-on` from the routing table in `tools/xtask/workflows-domain/src/routing.rs` (#1319). A pull request reaches a self-hosted pool only when it is Ready and from this repository. `cargo run --manifest-path tools/xtask/Cargo.toml -p xtask -- workflow-route render <kind>` prints a job's expression, and `check-workflows` rejects any other text. The routing properties are proven in `tools/lean/WorkflowsPolicy.lean` and replayed against `tools/xtask/specs/workflow_routing.qnt`.
- **Minimal `permissions` and `persist-credentials: false`**: Workflows default to `contents: read` or `{}` and grant elevated scopes only to narrow, isolated jobs: `issues: write` in `quint-net.yml` and `requirements-trace-daily.yml`, `contents: write` in `spec-port-gaps.yml`'s `publish` job, `line-count.yml`'s `publish-badges` job, and `linux-coverage.yml`'s `publish-badge` job (the badge jobs push through a `GIT_ASKPASS` helper, so the token never appears in a URL or command argument, and rebuild the `badges` commit and retry when `--force-with-lease` finds that another publisher moved the branch), `actions: write` in `merge-group-sweep.yml`, `actions: read` plus `security-events: write` in `codeql.yml`'s `analyze` job, `pull-requests: write` in `labeler.yml`'s `label` job, `security-events: write` and `id-token: write` in `scorecard.yml`'s `analysis` job, and `id-token: write` in `codspeed.yml`'s `benchmarks` job (OIDC upload to CodSpeed). `merge-line.yml` keeps its `GITHUB_TOKEN` read-only and acts only through a GitHub App installation token that it creates in act mode. Checkouts in `bench-actor-compare.yml`, `codeql.yml`, `codspeed.yml`, `docs-ci.yml`, `fuzz.yml`, `ignored-tests.yml`, `line-count.yml`, `merge-group-sweep.yml`, `merge-line.yml`, `quint-net.yml`, `requirements-trace.yml`, `requirements-trace-daily.yml`, `scorecard.yml`, `security.yml`, `spec-port-gaps.yml`, and selected jobs in `ci.yml`, `bug-pr-mbt.yml`, and `quint-verify.yml` pass `persist-credentials: false` so Git credentials are not written to `.git/config`. Other checkouts, including `lean-verify.yml`, `ledger-domain-differential.yml`, and the remaining jobs in `ci.yml`, `bug-pr-mbt.yml`, and `quint-verify.yml`, omit `persist-credentials: false` and retain default credentials until post-job cleanup.
- **Pinned actions and binary digests**: Full commit SHA pinning is applied to specific security-sensitive and observability actions: `actions/upload-artifact@ea165f8d...` in `fuzz.yml`, `line-count.yml`, `linux-coverage.yml`, and `scorecard.yml`, `actions/checkout@11d5960a...` in `bench-actor-compare.yml`, `security.yml`, `codeql.yml`, `codspeed.yml`, `line-count.yml`, and `scorecard.yml`, `CodSpeedHQ/action@ca909ca8...` in `codspeed.yml`, `Swatinem/rust-cache@d1527c8f...` in `bench-actor-compare.yml` and `codspeed.yml`, `actions/download-artifact@d3f86a10...` in `line-count.yml` and `linux-coverage.yml`, `aquasecurity/trivy-action@ed142fd0...` in `security.yml`, `ossf/scorecard-action@23f22cd4...` and `github/codeql-action/upload-sarif@536ab0cf...` in `scorecard.yml`, `github/codeql-action/{init,analyze}@536ab0cf...` in `codeql.yml`, `actions/github-script@3a2844b7...` (`v9.0.0`) in `labeler.yml`, and `j5ik2o/ci/actions/quint-verify@e6ce0887...` in `quint-verify.yml`. Other artifact steps use major version tags instead of commit SHAs: `actions/upload-artifact@v7` in `ci.yml`, `actions/upload-artifact@v4` in `lean-verify.yml`'s `verify` job, and `actions/upload-artifact@v4` and `actions/download-artifact@v4` in `spec-port-gaps.yml`. Downloaded toolchains (`quint_evaluator` in `.github/actions/quint-evaluator/action.yml`, Aeneas and Lean releases in `lean-verify.yml`, `tokei` `v12.1.2` in `line-count.yml`, and `cargo-audit` `v0.23.0` in `security.yml`) are verified against hardcoded SHA-256 digests.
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

On a self-hosted runner, the `Lean proofs` job of `lean-verify.yml` first looks for Lean Layer 1 on the runner host, mounted read-only at `/opt/lean-layer1/<key>`. It uses that copy only when the key, derived from the architecture, the Aeneas pins, `lean-toolchain` and `lake-manifest.json`, and the content digest both match, and otherwise restores the Layer 1 cache as before (#1336).

The `Lean proofs` job of `lean-verify.yml` sets `LEAN_NUM_THREADS` to the whole CPUs of its cgroup quota, and leaves it unset when the job has no quota (#1336).

### 6. Self-hosted runner architectures

Assign `fraktor-mq` only to dedicated fast merge-queue runners and confirm they are online before switching over. CI and Quint Verify request this label only for `merge_group`. Keep existing `fraktor` and `fraktor-pr` labels so open PRs can run without rebasing.

The `fraktor` and `fraktor-lean` pools can mix ARM64 and X64 slots (#598, #845). Every self-hosted job picks a side in `SELF_HOSTED_RUNNERS` of `scripts/workflow_triggers_test.py`, and the test fails for a self-hosted job that picks none:

- **Architecture-independent** jobs ask for no CPU architecture label (`[self-hosted, linux, fraktor]`, plus `fraktor-pr` on a same-repo `pull_request`, or `[self-hosted, linux, fraktor-lean]` for Lean `verify`), so a slot of either architecture takes them. All self-hosted jobs in `ci.yml`, `main-pr-ci.yml`, `quint-verify.yml`, and `lean-verify.yml` are architecture-independent.
- **ARM64-only** jobs (none currently) would keep `ARM64` in their labels if a future job genuinely required ARM64 hardware.

### 6. Checks at Draft and Ready

Drafts skip self-hosted jobs to leave capacity for the merge queue (#640). CodeRabbit reviews Drafts outside GitHub Actions, so authors can address feedback before promotion (#1107).

On a Draft, `pr-ci-jobs` selects checks and runs the `pr-readiness-domain` and `xtask-domain` tests plus the full `pr_readiness` CLI target in the same job. Code changes run `fast-gates`, `id-allocator` and `windows`. Docs-only changes run `docs-check`. Both paths check public hygiene and Markdown links, so Docs CI skips its duplicate hygiene job on Drafts. Docs CI Gate, Lean and Quint detection and gates, Bug PR MBT, review signals and the `PR readiness` publisher remain active.

At `ready_for_review` and on later `synchronize` events, CI runs the selected heavy checks on the current head. Docs CI resumes normal selection and PR readiness tests run separately. Requirements trace and Ledger Domain Differential run on matching paths. Labeler and Quint Result Record allocate runners for PR events only when the upstream run title ends in ` Ready`. The hourly Labeler sweep also excludes Drafts. A green Draft gate does not establish that Ready checks finished.

The merge line counts only required checks that started after the PR most recently became Ready (#646). A rerun of a Draft event still carries `draft: true` (#648). Main PR CI, Lean Verify and Quint Verify check the live Draft state before accepting such a rerun.

## Related references

- [`.github/` directory overview](../index.md)
- [GitHub workflow guide](../../docs/guides/github-workflow.md)
- [Pre-PR verification and enforcement](../../docs/guides/enforcement.md)
- [PR CI path-skip design](../../docs/design/ci-pr-path-skip-design.md)
- [Markdown-only CI skip design](../../docs/design/ci-md-only-skip-design.md)
- [Formal verification mandatory gate design](../../docs/design/formal-verification-mandatory-gate.md)

### PR readiness display limits

Keep the `PR readiness` context optional. Never add it to required checks or use it to arm Merge Line, promote a draft, or approve a merge group. Merge Line reads its own review evidence. The display aggregates all open PRs to main with the same head SHA. A blocker or incomplete evidence on one can affect every sibling.

A scan with 101 or more threads spans requests. Alternating unresolved threads can escape repeated reads. A clear result spanning pages therefore remains an error, even after all threads are resolved. Resolving a thread does not reduce the thread count. A push alone does not restore success. Recovery requires a complete, verifiable single-page result on that PR, a change in which PRs share the SHA, or a future snapshot guarantee. Inspect the actual review conversations and required checks in the meantime. A rejected correction can leave an older success visible until a later sweep.

The writer separates observations from acknowledged publications in its summary. It builds from a resolved main commit in a read-only job and verifies the binary digest from that job before executing it. No artifact from a review event is used.

The writer reserves enough time and requests for the largest observed read pass and a corrective status for every success or unconfirmed write. Each REST page is requested separately. A status write has a three-second timeout and a four-second planning slot. A read has a 12-second timeout, and a timed-out read is repeated at most twice, after 1 and then 2 seconds. Each attempt is admitted against its own slot, so a retry never uses the reserved corrections. Ordinary work ends at 160 requests or 400 seconds. Corrections can use up to 200 requests and 480 seconds in total. Deferred writes are reported as unsent and reconsidered on the next sweep. If a larger reread cannot fit, the writer stops reading and attempts the reserved corrections. These limits cannot ensure delivery during an outage or runner termination.

A writer-only rerun uses the original build job's artifact ID, producing attempt, main SHA and digest from the same workflow run. Rerun all jobs if the build failed, its outputs are missing, or the artifact expired or failed verification. A full rerun builds from the newly resolved main SHA and emits a new identity. Never substitute an artifact from another run.
