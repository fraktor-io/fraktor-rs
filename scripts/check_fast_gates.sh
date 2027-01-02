#!/usr/bin/env bash
# SPDX-License-Identifier: Apache-2.0
# Runs the fast gates affected by committed, staged, unstaged, or untracked
# changes since the merge-base with origin/main (local main if necessary).
# Runs all gates on GitHub Actions, with --all, or if Git changes are unavailable.
#
# While the local Rust build is paused, scripts/local_rust_pause_guard.py stops
# here before any gate, with or without --skip-aislop: some Python tests start
# cargo, and aislop runs cargo clippy (#817). It prints cargo-free commands to run
# instead.
#
# Usage:
#   bash scripts/check_fast_gates.sh
#   bash scripts/check_fast_gates.sh --all
#   bash scripts/check_fast_gates.sh --docs-only   # CI's docs-check: the document checks and every
#     check of ledger/nodes.yaml, which a docs-only change may contain
#   bash scripts/check_fast_gates.sh [--all] --skip-aislop
#   FAST_GATES_LIGHT=1 bash scripts/check_fast_gates.sh   # no aislop, and only the Python tests the
#     change names; `xtask light-check` sets it unless CI skips fast-gates for the change, and
#     GitHub Actions ignores it (#2363)
#   FAST_GATES_JOBS=1 bash scripts/check_fast_gates.sh --all --skip-aislop
set -euo pipefail
unset CDPATH

repo_root="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd -P)"
cd "$repo_root"

python3 scripts/local_rust_pause_guard.py
gates="$(python3 scripts/select_fast_gates.py "$@")"
export CHECK_GATES="$gates"

selected() {
  [[ " $gates " == *" $1 "* ]]
}

runner_args=()
if [ "${FAST_GATES_LIGHT:-}" = 1 ] && [ "${GITHUB_ACTIONS:-}" != true ]; then
  runner_args=(--light)
  gates="$(printf '%s' " $gates " | sed 's/ aislop / /; s/^ *//; s/ *$//')"
fi

if ! selected python; then
  python3 scripts/select_fast_gates.py --report-python-gate-skipped
fi

if [ -z "$gates" ]; then
  makers ci-check-workflows-if-needed
  cargo run --locked --manifest-path tools/xtask/Cargo.toml -p xtask -- md-links
  cargo run --locked --manifest-path tools/xtask/Cargo.toml -p xtask -- veil check
  cargo run --locked --manifest-path tools/xtask/Cargo.toml -p xtask -- domain-primitives check
  cargo run --locked --manifest-path tools/xtask/Cargo.toml -p xtask -- lean-layout
  cargo run --locked --manifest-path tools/xtask/Cargo.toml -p xtask -- lean-targets
  cargo run --locked --manifest-path tools/xtask/Cargo.toml -p xtask -- merge-group-split
  cargo run --locked --manifest-path tools/xtask/Cargo.toml -p xtask -- mbt-replay-policy
  cargo run --locked --manifest-path tools/xtask/Cargo.toml -p xtask -- spec-kind .
  cargo run --locked --manifest-path tools/xtask/Cargo.toml -p xtask -- qnt-spec-lint .
  cargo run --locked --manifest-path tools/xtask/Cargo.toml -p xtask -- itf-cache size-cap
  if command -v uv >/dev/null 2>&1; then
    uv run python3 scripts/check_public_hygiene.py
  else
    python3 scripts/check_public_hygiene.py
  fi
  echo "fast gates: no affected gates"
  exit 0
fi

if [ "$gates" != aislop ] && ! command -v uv >/dev/null 2>&1; then
  echo "error: 'uv' is required to run Python gates. Install uv (https://docs.astral.sh/uv/) and rerun: bash scripts/check_fast_gates.sh" >&2
  exit 2
fi

if selected aislop; then
  if ! command -v npm >/dev/null 2>&1; then
    echo "error: 'npm' (Node 22+) is required to run check:aislop. Install Node.js and run 'npm ci'." >&2
    exit 2
  fi

  if [ ! -d "$repo_root/node_modules" ]; then
    echo "error: node_modules/ is missing. Run 'npm ci' first so check:aislop can resolve oxlint/@biomejs/biome/knip, then rerun: bash scripts/check_fast_gates.sh" >&2
    exit 2
  fi
fi

# Serial warm-up phase: fetch the base commit and prepare pekko/ and uv environments before spawning
# parallel workers. Several gates fetch a missing base themselves, and parallel fetches in a shallow
# clone race for .git/shallow.lock; check_direct_spin_mutex.py compares with nothing without it.
if [[ -n "${MBT_BASE_SHA:-}" && "$MBT_BASE_SHA" != 0000000000000000000000000000000000000000 ]] \
  && ! git cat-file -e "${MBT_BASE_SHA}^{commit}" 2>/dev/null; then
  git fetch --no-tags --depth=1 origin "$MBT_BASE_SHA"
fi

# The license gate reads PEKKO_REPO when it is set; the ledger and docs gates always read pekko/.
if { selected ledger || selected docs || { selected license && [ -z "${PEKKO_REPO:-}" ]; }; } && [ ! -d "$repo_root/pekko/.git" ] && [ ! -f "$repo_root/pekko/.git" ]; then
  echo "info: pekko/ baseline source not found; preparing via tools/pekko-source/prepare_pekko_source.sh" >&2
  # Only aislop reads node_modules here. CI's docs-check has no pinned Node and must not run npm ci.
  skip_npm=1
  if selected aislop; then
    skip_npm=0
  fi
  PEKKO_SOURCE_SKIP_NPM="$skip_npm" bash tools/pekko-source/prepare_pekko_source.sh
fi

task_manifest="$(mktemp)"
cleanup_manifest() {
  rm -f "$task_manifest"
}
trap cleanup_manifest EXIT

needs_uv=0
needs_yaml=0

queue_task() {
  local gate="$1"
  local label="$2"
  shift 2
  if [ "${1:-}" = "uv" ]; then
    needs_uv=1
  fi
  printf '%s\t%s' "$gate" "$label" >> "$task_manifest"
  local arg
  for arg in "$@"; do
    printf '\t%s' "$arg" >> "$task_manifest"
  done
  printf '\n' >> "$task_manifest"
}

# A docs-only diff can change paths that the MBT gate reads (#1225).
if command -v uv >/dev/null 2>&1; then
  queue_task "public-hygiene" "scripts/check_public_hygiene.py" uv run python3 scripts/check_public_hygiene.py
  queue_task "mbt" "scripts/check_mbt_gate.py" uv run python3 scripts/check_mbt_gate.py
  queue_task "mbt" "scripts/check_mbt_gate.py --io-adaptor" uv run python3 scripts/check_mbt_gate.py --io-adaptor
else
  queue_task "public-hygiene" "scripts/check_public_hygiene.py" python3 scripts/check_public_hygiene.py
  queue_task "mbt" "scripts/check_mbt_gate.py" python3 scripts/check_mbt_gate.py
  queue_task "mbt" "scripts/check_mbt_gate.py --io-adaptor" python3 scripts/check_mbt_gate.py --io-adaptor
fi

if selected docs; then
  echo "==> [docs-only] Doc-scoped fast gates"
  needs_yaml=1
  queue_task "docs" "tools/license-headers/license_headers.py" \
    uv run python3 tools/license-headers/license_headers.py --check --manifest docs/design/issue-206-file-origin.tsv
  queue_task "docs" "tools/license-headers/check_changed_origins.py" \
    uv run --with pyyaml python3 tools/license-headers/check_changed_origins.py
  queue_task "docs" "xtask pekko-differences" \
    cargo run --locked --manifest-path tools/xtask/Cargo.toml -p xtask -- pekko-differences
  queue_task "docs" "scripts/quint_lean_inventory.py" \
    uv run python3 scripts/quint_lean_inventory.py --check docs/design/quint-lean-coverage.md --max-p 4
  queue_task "docs" "scripts/check_lean_axioms_isolation.py" \
    uv run python3 scripts/check_lean_axioms_isolation.py
  queue_task "docs" "ledger/tools/spec_port_gaps_guard.py" \
    uv run python3 ledger/tools/spec_port_gaps_guard.py
  queue_task "docs" "ledger/tools/relocate_nodes.py" \
    uv run --with pyyaml python3 ledger/tools/relocate_nodes.py check
  queue_task "docs" "ledger/tools/report_ledger_1to1.py" \
    uv run --with pyyaml python3 ledger/tools/report_ledger_1to1.py check
  queue_task "docs" "ledger/tools/pekko_baseline.py check-ledger" \
    uv run --with pyyaml python3 ledger/tools/pekko_baseline.py check-ledger --ledger ledger/nodes.yaml
  queue_task "docs" "ledger/tools/pekko_baseline.py check-refs" \
    uv run python3 ledger/tools/pekko_baseline.py check-refs
  queue_task "docs" "xtask goal-complete-gate --check-docs" \
    cargo run --locked --manifest-path tools/xtask/Cargo.toml -p xtask -- goal-complete-gate --check-docs
  # The tests that read ledger/nodes.yaml in the python gate and in the check-tools job, which a
  # docs-only change skips. fast_gates_run_test.rs fails when a name below selects no test.
  python_tests="$(python3 scripts/select_fast_gates.py --python-tests --docs-only)"
  while IFS= read -r test; do
    [ -n "$test" ] || continue
    queue_task "docs" "$test" uv run --with pyyaml python3 "$test"
  done <<< "$python_tests"
  queue_task "docs" "xtask tests that read ledger/nodes.yaml" \
    cargo test --locked --manifest-path tools/xtask/Cargo.toml -p xtask --bin xtask -- --exact \
    goal_complete_gate::tests::real_goal_documents_all_match_current_ledger_single_parse \
    crate_status_matrix::tests::every_group_of_this_repository_has_a_row_and_the_rows_add_up
fi

if selected public-api; then
  echo "==> Public API verification coverage"
  queue_task "public-api" "xtask public-api-coverage" cargo run --locked --manifest-path tools/xtask/Cargo.toml -p xtask -- public-api-coverage
fi

# A deleted or renamed link target need not touch Markdown, so the link check runs on every diff (#1124).
queue_task "md-links" "xtask md-links" cargo run --locked --manifest-path tools/xtask/Cargo.toml -p xtask -- md-links
# A proof file under tools/lean-veil can lose its quint-verify entry in any diff, so the Veil
# registration check runs on every diff; the Veil checks themselves run hourly on main (#1353).
queue_task "veil" "xtask veil check" cargo run --locked --manifest-path tools/xtask/Cargo.toml -p xtask -- veil check
# A renamed or deleted Rust type or Lean declaration can break a catalogue entry in any diff (#1375).
queue_task "domain-primitives" "xtask domain-primitives check" cargo run --locked --manifest-path tools/xtask/Cargo.toml -p xtask -- domain-primitives check
# A deleted target file or a moved proof can leave a Lean file that no change selects, in any diff (#2224).
queue_task "lean-layout" "xtask lean-layout" cargo run --locked --manifest-path tools/xtask/Cargo.toml -p xtask -- lean-layout
# A target file names Rust and Lean files, so a deleted or renamed one can break it in any diff (#2142).
queue_task "lean-targets" "xtask lean-targets" cargo run --locked --manifest-path tools/xtask/Cargo.toml -p xtask -- lean-targets
# A new crate, test or feature can make the parts of merge-group-tests differ from the workspace build, in any diff (#2177).
queue_task "merge-group-split" "xtask merge-group-split" cargo run --locked --manifest-path tools/xtask/Cargo.toml -p xtask -- merge-group-split
# Enforce quint-connect standardization, non-increasing frozen fixtures, migrate-on-touch, and exception inventory (#2158).
queue_task "mbt" "xtask mbt-replay-policy" cargo run --locked --manifest-path tools/xtask/Cargo.toml -p xtask -- mbt-replay-policy
# A new spec keeps what a user can see apart from internals, and the list of the others only shrinks (#2745).
queue_task "spec-kind" "xtask spec-kind" cargo run --locked --manifest-path tools/xtask/Cargo.toml -p xtask -- spec-kind .
# A new spec follows the rules of spec-version 0.2, and the list of older specs only shrinks (#3000).
queue_task "qnt-spec-lint" "xtask qnt-spec-lint" cargo run --locked --manifest-path tools/xtask/Cargo.toml -p xtask -- qnt-spec-lint .
# A new or regenerated trace stays within 1 MiB, and the list of the larger ones only shrinks (#4084).
queue_task "itf-cache-size-cap" "xtask itf-cache size-cap" cargo run --locked --manifest-path tools/xtask/Cargo.toml -p xtask -- itf-cache size-cap
queue_task "workflows" "xtask check-workflows" makers ci-check-workflows-if-needed

if selected python; then
  echo "==> [1/5] python tests"
  python_tests="$(python3 scripts/select_fast_gates.py --python-tests "$@")"
  needs_yaml=1
  while IFS= read -r test; do
    [ -n "$test" ] || continue
    queue_task "python" "$test" uv run --with pyyaml python3 "$test"
  done <<< "$python_tests"
  queue_task "python" "scripts/mbt_registry.py" uv run python3 scripts/mbt_registry.py check
  queue_task "python" "scripts/quint_lean_inventory.py" \
    uv run python3 scripts/quint_lean_inventory.py --check docs/design/quint-lean-coverage.md --max-p 4
fi

if selected ledger; then
  echo "==> [2/5] Pekko baseline & differences"
  needs_yaml=1
  queue_task "ledger" "ledger/tools/pekko_baseline.py check-ledger" \
    uv run --with pyyaml python3 ledger/tools/pekko_baseline.py check-ledger --ledger ledger/nodes.yaml
  queue_task "ledger" "ledger/tools/pekko_baseline.py check-refs" \
    uv run python3 ledger/tools/pekko_baseline.py check-refs
  queue_task "ledger" "ledger-scala-cases reads pekko/ as the Python scanner did" \
    cargo test --locked --manifest-path tools/xtask/Cargo.toml -p xtask --test ledger_scala_cases_corpus -- --ignored
  queue_task "ledger" "ledger/tools/relocate_nodes.py" \
    uv run --with pyyaml python3 ledger/tools/relocate_nodes.py check
  queue_task "ledger" "ledger/tools/report_ledger_1to1.py" \
    uv run --with pyyaml python3 ledger/tools/report_ledger_1to1.py check
  queue_task "ledger" "ledger/tools/spec_port_gaps_guard.py" \
    uv run python3 ledger/tools/spec_port_gaps_guard.py
  queue_task "ledger" "xtask pekko-differences" \
    cargo run --locked --manifest-path tools/xtask/Cargo.toml -p xtask -- pekko-differences
  queue_task "ledger" "xtask goal-complete-gate --check-docs" \
    cargo run --locked --manifest-path tools/xtask/Cargo.toml -p xtask -- goal-complete-gate --check-docs
fi

if selected license; then
  echo "==> [3/5] License headers"
  needs_yaml=1
  queue_task "license" "tools/license-headers/license_headers.py" \
    uv run python3 tools/license-headers/license_headers.py --check --manifest docs/design/issue-206-file-origin.tsv
  queue_task "license" "tools/license-headers/check_changed_origins.py" \
    uv run --with pyyaml python3 tools/license-headers/check_changed_origins.py
fi

if selected hygiene; then
  echo "==> [4/5] src hygiene"
  queue_task "hygiene" "xtask src-hygiene" \
    cargo run --locked --manifest-path tools/xtask/Cargo.toml -p xtask -- src-hygiene
  queue_task "hygiene" "scripts/check_ignored_tests.py" uv run python3 scripts/check_ignored_tests.py
  queue_task "hygiene" "scripts/check_test_time_factor.py" uv run python3 scripts/check_test_time_factor.py
  queue_task "hygiene" "xtask typed-actor-context-tests" \
    cargo run --locked --manifest-path tools/xtask/Cargo.toml -p xtask -- typed-actor-context-tests
  queue_task "hygiene" "scripts/check_direct_spin_mutex.py" uv run python3 scripts/check_direct_spin_mutex.py
  queue_task "hygiene" "scripts/check_domain_lean_coverage.py" uv run python3 scripts/check_domain_lean_coverage.py
  queue_task "hygiene" "xtask lean-kernel-targets" \
    cargo run --locked --manifest-path tools/xtask/Cargo.toml -p xtask -- lean-kernel-targets
  queue_task "hygiene" "xtask lean-omega" \
    cargo run --locked --manifest-path tools/xtask/Cargo.toml -p xtask -- lean-omega
  queue_task "hygiene" "scripts/check_lean_axioms_isolation.py" uv run python3 scripts/check_lean_axioms_isolation.py
fi

if [ -s "$task_manifest" ]; then
  if [ "$needs_uv" -eq 1 ]; then
    uv run python3 -c "pass"
  fi
  if [ "$needs_yaml" -eq 1 ]; then
    if ! uv run --with pyyaml python3 -c "import yaml" 2>/dev/null; then
      UV_OFFLINE=1 uv run --with pyyaml python3 -c "import yaml"
    fi
    export UV_OFFLINE=1
  fi
  cargo --version
  # The ledger tools read Scala originals through the xtask binary that
  # ledger/tools/ledger_scala_cases.py runs (#1183). Gate tasks in the parallel phase run cargo on
  # the same target directory and rewrite target/debug/xtask, so install a copy here under a root
  # no other cargo command writes; cargo install replaces it in one step under a running caller.
  if selected python || selected ledger || selected docs; then
    cargo install --locked --debug --path tools/xtask/xtask --bin xtask \
      --root tools/xtask/target/ledger-scala-cases --target-dir tools/xtask/target
  fi
  cargo run --locked --manifest-path tools/xtask/Cargo.toml -p xtask -- fast-gates-run "${runner_args[@]+"${runner_args[@]}"}" < "$task_manifest"
fi

if selected aislop; then
  echo "==> [5/5] check:aislop"
  npm run check:aislop
fi

echo "fast gates: ALL PASS"
