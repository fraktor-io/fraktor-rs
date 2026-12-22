# Pre-PR Verification

English | [日本語](enforcement.ja.md)

For exact commands and the rules enforced by each gate, see the [Rule-to-Enforcement Mapping](../../AGENTS.md#rule-to-enforcement-mapping).

- Locally, run only light checks: fmt, clippy, the tests you touched, `quint test` and Apalache for changed `.qnt` files, and Lean extraction regeneration when Rust under a Lean target changes. Heavy checks, including the full `check_pr.sh` and the Lean proof check, run in PR CI. Open the PR as a Draft. Promotion to Ready is done by the landing automation or the maintainer; do not run `gh pr ready` yourself (#632).

- When you change public Rust items or their documentation, run `cargo run --locked --manifest-path tools/xtask/Cargo.toml -p xtask -- docs-deploy api-docs`. It fails on a rustdoc warning, and a Draft does not run it (#2233).
- Run workspace-wide verification with `--all`.
- By default, `check_pr.sh` verifies changed crates and their dependents, diff-scoped fast gates, and affected Quint and Lean targets.
- `.qnt` files are included in the Rust verification scope because Rust tests read them. Diffs that do not touch Rust skip the Rust stage. If only `tools/syn-check/` changed, the Rust stage runs the checker's own tests and structural checks across all crates. If any file inspected by `aislop` changed, `aislop` runs even when the Rust stage is skipped.
- `scripts/select_fast_gates.py` selects Python tests based on the diff. `scripts/select_check_pr_jobs.py` selects checks outside the `check` job in `ci.yml`. The mapping between required jobs and local execution paths lives in `JOBS` inside `scripts/check_workflows_check_pr.py`. As in CI, `cargo test` is wrapped with `scripts/mbt_test_selection.py` to confirm that MBT replays are selected.
- Checks skipped locally run in PR CI based on the changed paths. In `merge_group`, CI runs `check`, `quint-parts`, `quint`, and `Fraktor CI Gate` against the merged result. For path-based selection and runner assignment, see [CI Workflow](../../.github/workflows/ci.yml) and [Main PR CI](../../.github/workflows/main-pr-ci.yml).
- `check_pr.sh` runs the checks of PR CI in one pass on the machine it runs on: fast gates, Rust checks, Quint Verify, and Lean Verify. Its Lean steps go through `tools/lean/scripts/build.sh`, which runs one Lean job at a time on the machine.
- Required tools: `uv`, `jq`, Node.js dependencies installed via `npm ci`, and the Rust targets added via `rustup target add thumbv7em-none-eabihf wasm32-unknown-unknown` (plus `thumbv6m-none-eabi` and `thumbv8m.main-none-eabihf` when `fraktor-edge` is in scope). Checks that read upstream Pekko sources require preparing `pekko/` via `tools/pekko-source/prepare_pekko_source.sh`.
