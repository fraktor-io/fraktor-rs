# `.github` directory overview

English | [日本語版](index.ja.md)

The `.github/` directory holds the GitHub Actions workflows, issue templates, composite actions, and release automation scripts for `fraktor-io/fraktor-rs`.
Pull request verification runs full Rust, Quint, Lean 4, and documentation checks on `pull_request`, while `merge_group` performs fail-closed precondition fingerprint checks on `ubuntu-latest` without re-running heavy build jobs.
The release gate and publisher use `cargo metadata` from the workspace root to select all publishable crates. They include libraries under `crates/` and exclude examples and tools. Offline tests check dependency order and version alignment even while publishing is disabled.

For the full 24-workflow catalog, architecture diagram, and design rationale, read [GitHub Actions workflow architecture](workflows/README.md).

## Directory and file inventory

| Path | Type | Purpose |
|---|---|---|
| [`workflows/`](workflows/README.md) | Directory | 24 GitHub Actions workflow definitions covering PR CI, Merge Queue preconditions, Docs CI, Quint and Lean formal verification, security scans (Trivy and `cargo-audit`), OpenSSF Scorecard analysis, PR path labeling, CodSpeed benchmarks, [Linux line coverage](workflows/linux-coverage.yml) (manual runs on `main`), observability, scheduled audits, and lockstep releases. See [workflows/README.md](workflows/README.md). |
| [`actions/quint-evaluator/`](actions/quint-evaluator/action.yml) | Directory | Composite action that caches and fetches the pinned `quint_evaluator` Rust binary for Linux `X64` and `ARM64` with SHA-256 verification for both the archive and executable. |
| [`ISSUE_TEMPLATE/`](ISSUE_TEMPLATE/) | Directory | Structured issue forms (`bug_report.md`, `enhancement_request.md`) and `config.yml` (`blank_issues_enabled: false`). |
| [`tests/`](tests/) | Directory | Offline unit and regression tests for release scripts: `release_test_support.py`, `test_crates_io.py`, `test_crates_io_hardening.py`, and `test_release_gate.py`. |
| [`CODEOWNERS`](CODEOWNERS) | Config | Default GitHub code ownership rule (`* @j5ik2o`) requesting review from `@j5ik2o` when a pull request is ready for review (not while in draft). |
| [`check-release-candidate.sh`](check-release-candidate.sh) | Script | Checks the merged PR diff and remote tags before tagging and publishing. |
| [`release.yml`](release.yml) | Config | Groups generated GitHub Release notes by PR label. |
| [`crates-io.py`](crates-io.py) | Script | Publishes all publishable crates in dependency order with SHA-256 verification and retries. |
| [`crates_io_decide.py`](crates_io_decide.py) | Module | Pure domain logic for `crates-io.py`: SemVer validation, topological publish ordering, retryable HTTP status handling, and fail-closed `Stop` checks. |
| [`crates_io_files.py`](crates_io_files.py) | Module | Safe file I/O (rejecting symlinks via `O_NOFOLLOW`), manifest recording, and Cargo or Git subprocess helpers for `crates-io.py`. |
| [`index.md`](index.md) / [`index.ja.md`](index.ja.md) | Doc | Directory overview for `.github/` (English and Japanese). Named `index.md` instead of `README.md` so it does not override the repository root `README.md` on GitHub. |
| [`labeler.yml`](labeler.yml) | Config | Maps changed paths to labels in the JSON subset of YAML. [`workflows/labeler.yml`](workflows/labeler.yml) reads this file at the base commit and adds matching labels without replacing existing or concurrently added labels. |
| [`release-gate.py`](release-gate.py) | Script | Checks that all publishable crates share the release version before tagging or publishing. |
| [`release_gate_manifest.py`](release_gate_manifest.py) | Module | `Cargo.toml` and `Cargo.lock` parsing, lockfile delta verification, and workspace metadata checks for `release-gate.py`. |
| [`release_workspace.py`](release_workspace.py) | Module | Selects workspace libraries for release and packaging checks from Cargo metadata. |

## Issue templates

`ISSUE_TEMPLATE/config.yml` disables blank issues so every issue uses one of two templates:

- [`ISSUE_TEMPLATE/bug_report.md`](ISSUE_TEMPLATE/bug_report.md): applies the `bug` label and collects trigger, reproduction steps, expected versus actual behavior, impact, acceptance criteria, and verification commands.
- [`ISSUE_TEMPLATE/enhancement_request.md`](ISSUE_TEMPLATE/enhancement_request.md): applies the `enhancement` label and collects trigger, motivation, acceptance criteria, scope boundaries, verification commands, and clean-room constraints.

## Related documentation and verification scripts

- [GitHub Actions workflow architecture](workflows/README.md) ([日本語版](workflows/README.ja.md)): 3-layer execution model, 24-workflow reference table, and design deep-dives.
- [GitHub workflow guide](../docs/guides/github-workflow.md) ([日本語版](../docs/guides/github-workflow.ja.md)): repository rules for issues, pull requests, review threads, and the merge queue.
- [Pre-PR verification and enforcement](../docs/guides/enforcement.md) ([日本語版](../docs/guides/enforcement.ja.md)): local commands that mirror CI fast gates and full PR checks.
- [`scripts/check_workflows.py`](../scripts/check_workflows.py): static linter enforcing workflow trigger, concurrency, Windows shell, `needs` skip propagation, `rust-cache` save policy, `check_pr.sh` parity, and no-checkout-on-`pull_request_target` rules.
- [`scripts/check_merge_group_precondition.py`](../scripts/check_merge_group_precondition.py): records and verifies fail-closed `merge_group` precondition artifacts for `main-pr-ci`, `docs-ci`, `quint`, and `lean`.
- [`scripts/check_fast_gates.sh`](../scripts/check_fast_gates.sh) and [`scripts/check_pr.sh`](../scripts/check_pr.sh): local entry points matching CI verification gates.
