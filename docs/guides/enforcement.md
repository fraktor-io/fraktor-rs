# Pre-PR Verification

English | [日本語](enforcement.ja.md)

For exact commands and the rules enforced by each gate, see the [Rule-to-Enforcement Mapping](../../AGENTS.md#rule-to-enforcement-mapping).

- Run workspace-wide verification with `--all`.
- By default, `check_pr.sh` verifies changed crates and their dependents, diff-scoped fast gates, and affected Quint and Lean targets.
- `.qnt` files are included in the Rust verification scope because Rust tests read them. Diffs that do not touch Rust skip the Rust stage. If only `tools/syn-check/` changed, the Rust stage runs the checker's own tests and structural checks across all crates. If any file inspected by `aislop` changed, `aislop` runs even when the Rust stage is skipped.
- `scripts/select_fast_gates.py` selects Python tests based on the diff. `scripts/select_check_pr_jobs.py` selects checks outside the `check` job in `ci.yml`. The mapping between required jobs and local execution paths lives in `JOBS` inside `scripts/check_workflows_check_pr.py`. As in CI, `cargo test` is wrapped with `scripts/mbt_test_selection.py` to confirm that MBT replays are selected.
- Checks skipped locally run in PR CI based on the changed paths. In `merge_group`, CI runs `check`, `quint-parts`, `quint`, and `Fraktor CI Gate` against the merged result. For path-based selection and runner assignment, see [CI Workflow](../../.github/workflows/ci.yml) and [Main PR CI](../../.github/workflows/main-pr-ci.yml).
- `check_pr.sh` uses `heavy-queue`. When `heavy-queue-remote-check` is available, it verifies the committed `HEAD` remotely. If there are uncommitted changes or remote execution is unavailable, it falls back to the local queue. If remote verification fails, inspect the remote result. To force local execution, run `FRAKTOR_CHECK_PR_LOCAL=1 bash scripts/check_pr.sh`. Check queued jobs with `heavy-queue status`.
- Required tools: `heavy-queue`, `uv`, `jq`, Node.js dependencies installed via `npm ci`, and the `thumbv7em-none-eabihf` Rust target added via `rustup target add thumbv7em-none-eabihf`. Checks that read upstream Pekko sources require preparing `pekko/` via `tools/pekko-source/prepare_pekko_source.sh`.
