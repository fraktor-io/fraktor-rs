# `.github` directory overview

English | [日本語版](index.ja.md)

The `.github/` directory holds the GitHub Actions workflows, issue templates, composite actions, and release automation scripts for `fraktor-io/fraktor-rs`.
CI checks two merge queue preconditions. The checkout must match `merge_group.head_sha`, and its first-parent history must include `merge_group.base_sha`. CI uses the diff between those commits to select checks for the combined tree.
The release gate and publisher use `cargo metadata` from the workspace root to select all publishable crates. They include libraries under `crates/` and exclude examples and tools. Offline tests check dependency order and version alignment even while publishing is disabled.

For the workflow catalog, architecture diagram, and design rationale, read [GitHub Actions workflow architecture](workflows/README.md).

## Directory and file inventory

| Path | Type | Purpose |
|---|---|---|
| [`workflows/`](workflows/README.md) | Directory | 45 GitHub Actions workflow definitions covering PR CI, Merge Queue preconditions, Docs CI, Quint and Lean formal verification, security scans (Trivy and `cargo-audit`), OpenSSF Scorecard analysis, PR and issue path labeling, CodSpeed benchmarks, [Linux line coverage](workflows/linux-coverage.yml) (manual runs on `main`), observability, scheduled audits, and lockstep release pipelines ([`lib-bump-version.yml`](workflows/lib-bump-version.yml) and [`lib-release.yml`](workflows/lib-release.yml), which push `vX.Y.Z` tags and create GitHub Releases, and [`nightly-release.yml`](workflows/nightly-release.yml), which creates nightly pre-releases, with crates.io uploads by `lib-release.yml` through Trusted Publishing). See [workflows/README.md](workflows/README.md). |
| [`actions/quint-evaluator/`](actions/quint-evaluator/action.yml) | Directory | Composite action that caches and fetches the pinned `quint_evaluator` Rust binary for Linux `X64` and `ARM64` with SHA-256 verification for both the archive and executable. |
| [`ISSUE_TEMPLATE/`](ISSUE_TEMPLATE/) | Directory | Structured issue forms (`bug_report.md`, `enhancement_request.md`) and `config.yml` (`blank_issues_enabled: false`). |
| [`tests/`](tests/) | Directory | Offline unit and regression tests for release scripts and workflow contracts: `release_test_support.py`, `test_crates_io.py`, `test_crates_io_hardening.py`, `test_crates_io_token.py`, `test_release_gate.py`, `test_release_standalone_locks.py`, and `test_release_workflow_shape.py`. |
| [`CODEOWNERS`](CODEOWNERS) | Config | Default GitHub code ownership rule (`* @j5ik2o`) requesting review from `@j5ik2o` when a pull request is ready for review (not while in draft). |
| [`crates-io.py`](crates-io.py) | Script | Publishes all publishable crates in dependency order with SHA-256 verification and retries. |
| [`crates_io_decide.py`](crates_io_decide.py) | Module | Pure domain logic for `crates-io.py`: SemVer validation, topological publish ordering, retryable HTTP status handling, and fail-closed `Stop` checks. |
| [`crates_io_files.py`](crates_io_files.py) | Module | Safe file I/O (rejecting symlinks via `O_NOFOLLOW`), manifest recording, and Cargo or Git subprocess helpers for `crates-io.py`. |
| [`crates_io_http.py`](crates_io_http.py) | Module | HTTPS client for `crates-io.py` with a size limit, retries, and an overall deadline. |
| [`crates_io_token.py`](crates_io_token.py) | Module | Trusted Publishing tokens for `crates-io.py`: exchanges the OIDC token, masks and replaces the crates.io token, and revokes what is left. |
| [`index.md`](index.md) / [`index.ja.md`](index.ja.md) | Doc | Directory overview for `.github/` (English and Japanese). Named `index.md` instead of `README.md` so it does not override the repository root `README.md` on GitHub. |
| [`labeler.yml`](labeler.yml) | Config | Maps changed paths to labels in the JSON subset of YAML. [`workflows/labeler.yml`](workflows/labeler.yml) (PRs) and [`workflows/issue-labeler.yml`](workflows/issue-labeler.yml) (issues) share this file from `main` and add missing labels without replacing existing or concurrently added labels. |
| [`release-gate.py`](release-gate.py) | Script | Checks that all publishable crates share the release version before tagging or publishing. For a version bump, `update-lockfiles` rewrites the root `Cargo.lock` and every standalone one that records a released crate, and `verify-bump` refuses any other change. `tag-candidates` lists the commits of a push that change the root `Cargo.toml`, for the tag check. |
| [`release_gate_manifest.py`](release_gate_manifest.py) | Module | `Cargo.toml` and `Cargo.lock` parsing, discovery and rewriting of the lockfiles in a version bump, lockfile delta verification, and workspace metadata checks for `release-gate.py`. |
| [`release_workspace.py`](release_workspace.py) | Module | Selects workspace libraries for release and packaging checks from Cargo metadata, and reads the files and Cargo metadata of a Git revision and the commits of a push for `release-gate.py`. |
| [`scorecard.yml`](scorecard.yml) | Config | OpenSSF Scorecard Maintainer Annotations for v5.7.0: annotates the `Code-Review` check as `not-applicable` while the project has one maintainer. |

## Issue templates

`ISSUE_TEMPLATE/config.yml` disables blank issues so every issue uses one of two templates:

- [`ISSUE_TEMPLATE/bug_report.md`](ISSUE_TEMPLATE/bug_report.md): applies the `bug` label and collects trigger, reproduction steps, expected versus actual behavior, impact, acceptance criteria, and verification commands.
- [`ISSUE_TEMPLATE/enhancement_request.md`](ISSUE_TEMPLATE/enhancement_request.md): applies the `enhancement` label and collects trigger, motivation, acceptance criteria, scope boundaries, verification commands, and clean-room constraints.

## Related documentation and verification scripts

- [GitHub Actions workflow architecture](workflows/README.md): 3-layer execution model, workflow reference table, and design deep-dives.
- [GitHub workflow guide](../docs/guides/github-workflow.md): repository rules for issues, pull requests, review threads, and the merge queue.
- [Pre-PR verification and enforcement](../docs/guides/enforcement.md): local commands that mirror CI fast gates and full PR checks.
- [`scripts/check_workflows.py`](../scripts/check_workflows.py): static linter enforcing workflow trigger, concurrency, Windows shell, `needs` skip propagation, `rust-cache` save policy, `check_pr.sh` parity, and no-checkout-on-`pull_request_target` rules.
- [`scripts/detect_docs_ci_changes.py`](../scripts/detect_docs_ci_changes.py) selects Docs CI jobs by changed path.
- [`scripts/check_fast_gates.sh`](../scripts/check_fast_gates.sh) and [`scripts/check_pr.sh`](../scripts/check_pr.sh): local entry points. `check_pr.sh` runs a light set by default and the CI checks with `--full`.
