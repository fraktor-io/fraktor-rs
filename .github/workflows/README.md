# GitHub Actions workflow architecture

English | [日本語版](README.ja.md) | [`.github/` overview](../index.md)

`fraktor-io/fraktor-rs` separates expensive verification from Merge Queue gating so pull requests merge quickly without weakening safety invariants.
Heavy Rust builds, model-based testing (MBT), Quint model checking, and Lean 4 proofs run on `pull_request` and publish deterministic precondition artifacts.
When a pull request enters GitHub's Merge Queue, `merge_group` runs only lightweight, fail-closed fingerprint verification on `ubuntu-latest` and consumes zero self-hosted runners.

## Three-layer execution model

```mermaid
flowchart TD
    subgraph L1["Layer 1: pull_request (Full verification and fingerprint recording)"]
        PR_Event["pull_request to main"]
        Main_PR["main-pr-ci.yml calls ci.yml (Rust, fast-gates, Quint MBT, no_std)"]
        Docs_PR["docs-ci.yml (docs-hygiene, website-check, doc-semantic-verify)"]
        Quint_PR["quint-verify.yml (7 PR shards and full changed specs)"]
        Lean_PR["lean-verify.yml (Charon, Aeneas, Lean 4 proofs)"]
        Aux_PR["bug-pr-mbt.yml, requirements-trace.yml, security.yml, ledger-domain-differential.yml"]
        Record["record-precondition (same-repo PRs only: upload tree or input SHA-256 artifact)"]

        PR_Event --> Main_PR
        PR_Event --> Docs_PR
        PR_Event --> Quint_PR
        PR_Event --> Lean_PR
        PR_Event --> Aux_PR
        Main_PR --> Record
        Docs_PR --> Record
        Quint_PR --> Record
        Lean_PR --> Record
    end

    subgraph L2["Layer 2: merge_group (Fail-closed verification on ubuntu-latest only)"]
        MG_Event["merge_group checks_requested"]
        MG_Main["main-pr-ci.yml (skips ci.yml; verifies parents and exact HEAD tree)"]
        MG_Docs["docs-ci.yml (verifies parents and docs-ci input SHA-256)"]
        MG_Quint["quint-verify.yml (verifies quint input SHA-256 if changed)"]
        MG_Lean["lean-verify.yml (verifies lean input SHA-256 if changed)"]
        MG_Other["bug-pr-mbt.yml, requirements-trace.yml, merge-group-sweep.yml"]
        MG_Gates["Required gates: Fraktor CI Gate, Docs CI Gate, Quint Verify Gate, Lean Verify Gate, Bug PR MBT evidence"]

        MG_Event --> MG_Main
        MG_Event --> MG_Docs
        MG_Event --> MG_Quint
        MG_Event --> MG_Lean
        MG_Event --> MG_Other
        Record -. "Artifact lookup via GitHub API" .-> MG_Main
        Record -. "Artifact lookup via GitHub API" .-> MG_Docs
        Record -. "Artifact lookup via GitHub API" .-> MG_Quint
        Record -. "Artifact lookup via GitHub API" .-> MG_Lean
        MG_Main --> MG_Gates
        MG_Docs --> MG_Gates
        MG_Quint --> MG_Gates
        MG_Lean --> MG_Gates
        MG_Other --> MG_Gates
    end

    subgraph L3["Layer 3: push to main and schedule (Safety net, cache population, periodic audits)"]
        Push_Main["push to main"]
        CI_Main["ci.yml (full Rust and Quint safety net; saves rust-cache on main only)"]
        Docs_Main["docs-ci.yml, lean-verify.yml, security.yml, and line-count.yml"]
        Quint_Net["quint-net.yml (workflow_run on CI failure; opens tracking issue)"]
        Sched["Scheduled audits: quint-verify (weekly), lean-verify (weekly), ignored-tests (daily), security (daily), requirements-trace-daily (daily), line-count (daily), spec-port-gaps (weekly)"]

        MG_Gates --> Push_Main
        Push_Main --> CI_Main
        Push_Main --> Docs_Main
        CI_Main --> Quint_Net
    end
```

## Complete 16-workflow inventory

The table below lists every workflow under `.github/workflows/`, verified directly against each YAML definition.

| Workflow | Triggers | Runner environment | Role | Required gate job |
|---|---|---|---|---|
| [`main-pr-ci.yml`](main-pr-ci.yml) (`Main PR CI`) | `pull_request` (`main`: `opened`, `synchronize`, `reopened`), `merge_group` (`checks_requested`) | `ubuntu-latest` for `merge-group-precondition`, `record-precondition`, and `gate`; delegates `ci` to `ci.yml` on `pull_request` only | Main PR entry point; runs `ci.yml` and records `main-pr-ci` precondition on same-repo PRs, then verifies `HEAD^{tree}` on `merge_group` without re-running `ci.yml` | `Fraktor CI Gate` |
| [`ci.yml`](ci.yml) (`CI`) | `pull_request` (`branches-ignore: [main]`), `push` (`main` with docs `paths-ignore` and `!**/*.qnt`), `workflow_call`, `workflow_dispatch` | Same-repo `pull_request` runs core and heavy Linux jobs on `[self-hosted, linux, ARM64, fraktor, fraktor-pr]`; fork PRs and `push: main` fall back to `ubuntu-latest`; `windows` uses `windows-latest`; `execution-host-link-check` uses Linux, Windows, and macOS | Core Rust, fast-gates, Quint/MBT replays, `no_std`, coverage, Windows, and `docs-check` suite; writes `Swatinem/rust-cache@v2` on `push: main` | None directly (exposed through `Fraktor CI Gate` in `main-pr-ci.yml`) |
| [`docs-ci.yml`](docs-ci.yml) (`Docs CI`) | `pull_request` (`main`: `opened`, `synchronize`, `reopened`), `merge_group` (`checks_requested`), `push` (`main`), `workflow_dispatch` | `ubuntu-latest` (all jobs) | Independent docs public hygiene, website build and verification, and doc semantic verification; records and verifies `docs-ci` input-tree SHA-256 on `merge_group` | `Docs CI Gate` |
| [`quint-verify.yml`](quint-verify.yml) (`Quint Verify`) | `pull_request`, `merge_group` (`checks_requested`), `schedule` (`0 18 * * 6`, weekly), `workflow_dispatch` | `ubuntu-latest` for change detection, precondition jobs, and gate; `[self-hosted, linux, ARM64, fraktor, fraktor-pr]` for same-repo PR shards and full changed specs (`ubuntu-latest` for fork PRs); `[self-hosted, linux, ARM64, fraktor]` (`max-parallel: 3`) for scheduled full runs | Apalache model checking of `.qnt` specs across 7 time-balanced PR shards plus full-budget checks on changed specs; verifies `quint` input SHA-256 on `merge_group` | `Quint Verify Gate` |
| [`lean-verify.yml`](lean-verify.yml) (`Lean Verify`) | `pull_request`, `merge_group` (`checks_requested`), `push` (`main`), `workflow_dispatch`, `schedule` (`0 18 * * 0`, weekly) | `ubuntu-latest` for change detection, precondition jobs, and gate; `[self-hosted, linux, ARM64, fraktor-lean]` for `verify` on same-repo PRs, `push: main`, and `schedule` (`ubuntu-24.04` fallback for fork PRs) | Charon and Aeneas extraction, Lean 4 proof and axiom verification (`tools/lean/targets/*.json`), and Rust correspondence checks; verifies `lean` input SHA-256 on `merge_group` | `Lean Verify Gate` |
| [`bug-pr-mbt.yml`](bug-pr-mbt.yml) (`Bug PR MBT`) | `pull_request` (`main`: `opened`, `reopened`, `synchronize`), `merge_group` (`checks_requested`) | `ubuntu-latest` | Triages bug-closing PRs, reports MBT evidence (`scripts/bug_pr_mbt.py`), and enforces the bug shift-left section (`scripts/bug_pr_shift_left.py --enforce`) | `Bug PR MBT evidence` |
| [`requirements-trace.yml`](requirements-trace.yml) (`Requirements trace`) | `pull_request` (`main`: `opened`, `synchronize`, `reopened`, path-filtered to requirements, crates, ledger, replays, and trace tools), `merge_group` (`checks_requested`) | `ubuntu-latest` | Diff-scoped requirements traceability check ensuring the change adds no new breaks between specs, implementations, and evidence | None (`Requirements trace (changed)`, non-required) |
| [`merge-group-sweep.yml`](merge-group-sweep.yml) (`Merge Group Sweep`) | `merge_group` (`checks_requested`) | `ubuntu-latest` | Cancels unfinished `merge_group` runs whose temporary merge queue branch has been deleted (`scripts/merge_group_sweep.py`) | None (operational sweep) |
| [`merge-line.yml`](merge-line.yml) (`Merge Line`) | `check_suite` (`completed`), `workflow_run` (`Main PR CI`, `Docs CI`, `Quint Verify`, `Lean Verify`, `Bug PR MBT`, `completed`), `push` (`main`), `schedule` (`*/5 * * * *`) | `ubuntu-latest` | Moves the merge line (`scripts/merge_line.py`, `scripts/merge_line_github.py`): `bug` label first, then larger change, then oldest created; skips PRs with failed or running required checks, unresolved review threads, conflicts or the `merge-hold` label; arms auto-merge pinned to the head commit of the first PR that contains `main` with a clean merge state, and update-branches the first two green PRs behind `main`; nothing moves while the merge queue holds a PR. Shadow mode (job summary only) unless the repository variable `MERGE_LINE_MODE` is `act`, which uses a GitHub App token | None (merge line manager) |
| [`ignored-tests.yml`](ignored-tests.yml) (`Ignored tests`) | `schedule` (`40 17 * * *`, daily), `workflow_dispatch`, `workflow_call` | `ubuntu-latest` | Audits that no `#[ignore]` reason references a closed issue and runs `cargo test -- --ignored` for the workspace and `tools/kernel-source-tests` | None (nightly audit) |
| [`security.yml`](security.yml) (`Security`) | `push` (`main`), `pull_request` (`opened`, `synchronize`, `reopened`), `schedule` (`17 3 * * *`, daily), `workflow_dispatch` | `ubuntu-latest` | Runs Trivy filesystem vulnerability, misconfiguration (`HIGH,CRITICAL`), and secret (`UNKNOWN` to `CRITICAL`) scans in one job, reporting only rule IDs and counts | None (security scan) |
| [`quint-net.yml`](quint-net.yml) (`Quint Net`) | `workflow_run` (`CI`, `completed`, `main`) | `ubuntu-latest` | Post-merge safety net that opens or updates a GitHub issue (`scripts/quint_net_report.py`) if a `push: main` `CI` run fails or cancels on a Quint spec or fixture part | None (post-merge reporter) |
| [`requirements-trace-daily.yml`](requirements-trace-daily.yml) (`Requirements trace daily`) | `schedule` (`0 1 * * *`, daily), `workflow_dispatch` | `ubuntu-latest` | Full-repository traceability check against the pinned Apache Pekko baseline (`tools/requirements-trace/trace_daily.py`), maintaining one tracking issue and step-summary tables | None (daily audit) |
| [`ledger-domain-differential.yml`](ledger-domain-differential.yml) (`Ledger Domain Differential`) | `pull_request` (path-filtered to `tools/ledger-domain/**`, `ledger/tools/**`, and itself), `workflow_dispatch` | `ubuntu-24.04` | Differential testing of the Rust ledger domain model against the Python ledger tools across 3 seeds (20,000 random nodes per seed) | None (path-filtered check) |
| [`spec-port-gaps.yml`](spec-port-gaps.yml) (`Spec port gaps`) | `schedule` (`0 0 * * 1`, weekly), `workflow_dispatch` | `ubuntu-latest` | Regenerates `docs/baseline/v2.0.0-spec-port-gaps.md` in a read-only `render` job and pushes a fresh `chore/spec-port-gaps-refresh-<run-id>-<attempt>` branch in an isolated `publish` job | None (scheduled refresh) |
| [`line-count.yml`](line-count.yml) (`Line count`) | `push` (`main`), `schedule` (`23 4 * * *`, daily), `workflow_dispatch` | `ubuntu-latest` | Read-only `tokei` (`v12.1.2` SHA-256-verified binary) line-of-code report respecting `.gitignore` (excluding `Cargo.lock`, `package-lock.json`, and `uv.lock`); writes a Markdown breakdown table to `$GITHUB_STEP_SUMMARY` and uploads `loc.json` as an artifact | None (read-only observability) |

## Design deep-dives

### 1. Fail-closed `merge_group` fingerprint verification

Re-running full Rust compilation, Quint model checking, and Lean 4 proofs inside `merge_group` doubles runner load and stalls the Merge Queue.
At the same time, skipping verification blindly on `merge_group` is unsafe if `main` moved or if a merge group combines commits that were never verified together.

`fraktor-rs` resolves this tradeoff by turning `merge_group` into a cryptographic precondition check on `ubuntu-latest`:

- In `main-pr-ci.yml`, the reusable `ci` job has `if: ${{ github.event_name != 'merge_group' }}`.
- On `pull_request`, after `ci` passes on a same-repo branch (`github.event.pull_request.head.repo.full_name == github.repository`), `record-precondition` runs `scripts/check_merge_group_precondition.py record --kind main-pr-ci` and uploads `main-pr-ci-precondition-pr-<number>-<head_sha>` containing the exact Git tree hash (`HEAD^{tree}`).
- On `merge_group`, `merge-group-precondition` runs on `ubuntu-latest`, checks that `HEAD` equals `merge_group.head_sha` and that `merge_group.base_sha` is on the first-parent chain (`Verify merge group parents`), and runs `scripts/check_merge_group_precondition.py verify --kind main-pr-ci`.
- The verifier discovers every PR in the merge group via Git history and the GitHub REST API, locates an official completed `pull_request` run for that workflow and `head_sha`, downloads its precondition artifact, and confirms an exact match against the current tree.

The same script supports scoped input-tree SHA-256 verification (`scripts/merge_group_precondition_hash.py`) for three specialized workflows:

- `--kind docs-ci` (`docs-ci.yml`): hashes sorted `<path>\0<blob_sha>\n` entries across `docs/`, `website/`, `tools/doc-semantic-verify/`, `*.md`, and the Docs CI scripts and workflow. It also checks `Verify merge group parents` and rejects symlinks outside closed `docs-ci` targets.
- `--kind quint` (`quint-verify.yml`): hashes `*.qnt`, `quint-verify.json`, `quint-verify/`, `scripts/quint_*.py`, `scripts/mbt_registry.py`, precondition scripts, and `quint-verify.yml`.
- `--kind lean` (`lean-verify.yml`): hashes `tools/lean/`, root `Cargo.toml`, `Cargo.lock`, `rust-toolchain.toml`, `scripts/lean_*`, precondition scripts, `lean-verify.yml`, every `rust_paths` and `lean_paths` declared in `tools/lean/targets/*.json`, and all transitive local Cargo `path` dependencies parsed directly from Git tree blobs.

Every check fails closed. Parent-chain errors, disallowed symlinks (mode `120000`), or GitHub API failures abort verification immediately with exit code 1. For candidate PR artifacts, `scripts/check_merge_group_precondition.py` inspects every discovered PR in the merge group, skips missing, ineligible (such as fork PRs), corrupt, or hash-mismatched artifacts, and passes if any official same-repo artifact matches the current merge-group tree. Only when no candidate matches after all PRs are checked does verification exit with code 1. For same-repo PRs, the author recovers by rebasing onto `main` and re-running PR CI. For fork PRs, rebasing and re-running CI cannot record an official precondition artifact, so a merge group containing only a fork PR still fails verification. A maintainer recovers by opening or mirroring the change in a same-repository PR.

### 2. Mutual separation of Docs CI and Rust/Quint CI

Documentation, website, and semantic-verification edits should not wait for Rust toolchains or consume self-hosted ARM64 runners, while code or `.qnt` edits should not run unrelated website builds.
Two independent path selectors enforce this split with fail-closed defaults:

- **`scripts/select_pr_ci_jobs.py` (in `ci.yml`)**: inspects changed paths for `pull_request` and `merge_group` targeting `main`. When every changed file is an allowed Markdown file, under `website/`, or under `tools/doc-semantic-verify/` (and never `*.qnt`), it outputs `docs-only=true` and disables all 6 heavy jobs (`no-std-reentry`, `kernel-no-std`, `embedded-link-check`, `execution-host-link-check`, `fsm-timer-scan-coverage`, `condition-one-coverage`). `ci.yml` then runs only `docs-check` on `ubuntu-latest`.
- **Fail-closed exclusions in `select_pr_ci_jobs.py`**: Markdown files inside `.github/*`, `crates/*`, `tools/*/src/*`, and `tools/*/tests/*` are excluded from `docs-only` because Rust tests and builds can read them (for example, `include_str!` or UI test fixtures). Any diff error, empty file list, missing base SHA, or unknown path falls back to `docs-only=false` and enables every heavy job.
- **`on.push.paths-ignore` in `ci.yml`**: ignores `docs/**/*.md`, `website/**`, `tools/doc-semantic-verify/**`, and the root Markdown files `README.md`, `README.ja.md`, `AGENTS.md`, `AGENTS.ja.md`, `CLAUDE.md`, `CHANGELOG.md`, `CHANGELOG.ja.md`, and `SECURITY.md` on `push: main` (with `!**/*.qnt` negation). Merges touching only those ignored paths skip `ci.yml` and never enter the `ci-push-main` concurrency group. Other Markdown paths allowed by `select_pr_ci_jobs.py` on pull requests, such as `scripts/issue-263/README.md`, are not ignored on push and can still enter `ci-push-main`.
- **`scripts/detect_docs_ci_changes.py` (in `docs-ci.yml`)**: independently decides whether to run `docs-hygiene`, `website-check`, and `doc-semantic-verify` on `ubuntu-latest`. On any diff error or missing base SHA, it fails closed and enables every check whose repository entrypoint exists. `Docs CI Gate` verifies that each job either succeeded when required or was skipped when not required.

### 3. Serial speculative rebase stacking

When several PRs are ready at the same time, merging them one by one normally forces each remaining PR to rebase and wait for another full CI cycle.
With `merge_group` fingerprint verification, contributors can stack open PRs linearly instead:

1. Order the PRs in descending diff size so the largest change sits directly on `main` and smaller changes sit above it, each targeting `main`.
2. Push all stacked branches at once so their `pull_request` workflows execute in parallel across available runners and upload their precondition artifacts.
3. Enqueue the bottom PR first. When it squash-merges onto `main`, its `merge_group` tree matches its already-verified `HEAD^{tree}` artifact and passes in seconds.
4. Proceed up the stack. Because each subsequent PR was already verified against the exact tree resulting from the PRs beneath it, every `merge_group` check verifies the precondition artifact without re-running Rust, Quint, or Lean builds.

If an unrelated PR lands on `main` out of order, the `merge_group` tree hash no longer matches the recorded artifact, and the fail-closed check stops the merge until the branch is rebased and re-verified.

### 4. Fork PR security isolation and least privilege

Self-hosted ARM64 runners execute code from the checked-out branch, so untrusted fork pull requests must never reach them.
The workflows enforce isolation and least privilege across four controls:

- **Self-hosted runner guards**: `ci.yml`, `quint-verify.yml`, and `lean-verify.yml` gate self-hosted runner labels behind `github.event.pull_request.head.repo.full_name == github.repository`. Fork PRs automatically fall back to GitHub-hosted `ubuntu-latest` or `ubuntu-24.04`.
- **Same-repo precondition artifacts**: `record-precondition` in `main-pr-ci.yml`, `docs-ci.yml`, `quint-verify.yml`, and `lean-verify.yml` runs only when `head.repo.full_name == github.repository`. Fork PRs cannot forge or upload official precondition artifacts.
- **Minimal `permissions` and `persist-credentials: false`**: Workflows default to `contents: read` or `{}` and grant elevated scopes only to narrow, isolated jobs: `issues: write` in `quint-net.yml` and `requirements-trace-daily.yml`, `contents: write` in `spec-port-gaps.yml`'s `publish` job, and `actions: write` in `merge-group-sweep.yml`. `merge-line.yml` keeps its `GITHUB_TOKEN` read-only and acts only through a GitHub App installation token that it creates in act mode. Checkouts in `docs-ci.yml`, `ignored-tests.yml`, `line-count.yml`, `merge-group-sweep.yml`, `merge-line.yml`, `quint-net.yml`, `requirements-trace.yml`, `requirements-trace-daily.yml`, `security.yml`, `spec-port-gaps.yml`, and selected jobs in `ci.yml`, `bug-pr-mbt.yml`, and `quint-verify.yml` pass `persist-credentials: false` so Git credentials are not written to `.git/config`. Other checkouts, including `main-pr-ci.yml` (`merge-group-precondition` and `record-precondition`), `lean-verify.yml`, `ledger-domain-differential.yml`, and the remaining jobs in `ci.yml`, `bug-pr-mbt.yml`, and `quint-verify.yml`, omit `persist-credentials: false` and retain default credentials until post-job cleanup.
- **Pinned actions and binary digests**: Full commit SHA pinning is applied to specific security-sensitive, observability, and precondition actions: `actions/upload-artifact@ea165f8d...` in the four `record-precondition` jobs (`main-pr-ci.yml`, `docs-ci.yml`, `quint-verify.yml`, and `lean-verify.yml`) and `line-count.yml`, `actions/checkout@11d5960a...` in `security.yml` and `line-count.yml`, `aquasecurity/trivy-action@ed142fd0...` in `security.yml`, and `j5ik2o/ci/actions/quint-verify@e6ce0887...` in `quint-verify.yml`. Other artifact steps use major version tags instead of commit SHAs: `actions/upload-artifact@v7` in `ci.yml`, `actions/upload-artifact@v4` in `lean-verify.yml`'s `verify` job, and `actions/upload-artifact@v4` and `actions/download-artifact@v4` in `spec-port-gaps.yml`. Downloaded toolchains (`quint_evaluator` in `.github/actions/quint-evaluator/action.yml`, Aeneas and Lean releases in `lean-verify.yml`, and `tokei` `v12.1.2` in `line-count.yml`) are verified against hardcoded SHA-256 digests.

### 5. Static self-verification of workflows and cache hygiene

Workflow configuration bugs often surface only after merge or inside a busy Merge Queue.
Two local and CI test suites validate workflow YAML before it lands:

- **`scripts/check_workflows.py`**: runs in `scripts/check_fast_gates.sh` and enforces six static rules on `.github/workflows/*.yml`:
  1. `edited`: any workflow subscribing to `pull_request` `edited` must guard every job with `github.event.changes.base` so bot body edits do not trigger redundant runs.
  2. `bot-events`: workflows triggered by `issue_comment`, `pull_request_review`, or `pull_request_review_comment` must include the PR number in `concurrency.group`.
  3. `windows-shell`: multi-line `run` steps on Windows (or dynamic matrix runners) must set `shell: bash` so intermediate command failures are not masked by PowerShell.
  4. `skipped-needs`: any job depending on a job that survives skipped ancestors (`always()` or `cancelled()`) must also declare `always()` or `cancelled()` so GitHub Actions does not silently skip the downstream job.
  5. `rust-cache-save-policy`: every `Swatinem/rust-cache` step must set `save-if: ${{ github.event_name == 'push' && github.ref == 'refs/heads/main' }}` (or `false`).
  6. `check-pr`: every step and `cargo` invocation in `ci.yml`'s `check` job must match `scripts/check_pr.sh` (or be explicitly listed as CI-only with a reason).
- **`scripts/workflow_triggers_test.py`**: replays GitHub Actions trigger, concurrency, and gate expressions offline, including negative controls for past regressions.

**Cache save policy and architecture isolation**:
GitHub Actions enforces a 10 GiB per-repository cache limit. Saving `Swatinem/rust-cache@v2` only on `push` to `refs/heads/main` keeps warm base caches available to PRs while preventing per-PR uploads from evicting shared caches (`#230`).
Where jobs run across `X64` and `ARM64` or multiple shards, caches are isolated by key: `ci.yml` keys Quint MBT Rust caches per shard (`quint-mbt-${{ matrix.shard }}`), `lean-verify.yml` keys Aeneas and Lean Layer 1 and Layer 2 caches with `${{ runner.arch }}`, and `.github/actions/quint-evaluator/action.yml` keys its cache by `${{ runner.os }}-${{ runner.arch }}` with per-architecture SHA-256 verification.

## Related references

- [`.github/` directory overview](../index.md) ([日本語版](../index.ja.md))
- [GitHub workflow guide](../../docs/guides/github-workflow.md) ([日本語版](../../docs/guides/github-workflow.ja.md))
- [Pre-PR verification and enforcement](../../docs/guides/enforcement.md) ([日本語版](../../docs/guides/enforcement.ja.md))
- [PR CI path-skip design](../../docs/design/ci-pr-path-skip-design.md)
- [Markdown-only CI skip design](../../docs/design/ci-md-only-skip-design.md)
- [Formal verification mandatory gate design](../../docs/design/formal-verification-mandatory-gate.md)
