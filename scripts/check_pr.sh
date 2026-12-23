#!/usr/bin/env bash
# SPDX-License-Identifier: Apache-2.0
# Checks a change before its PR. By default it runs the light set: formatting, clippy and tests of
# the crates the change touches, the light fast gates, the structural checker, Quint Verify of the
# changed specs, Lean extraction and lint of the changed targets, and every check that no CI job
# runs. It ends with a list of the checks it left out and the CI job that runs each (#2363).
# `xtask light-check` chooses them.
# --full runs the checks of PR CI in one place (fast gates + Rust test/clippy/fmt/no_std/syn-check,
# the jobs of ci.yml outside its check job that this machine can run, Quint Verify, and
# Lean Verify), limited to changed crates/dependents (scripts/select_rust_scope.py),
# affected fast gates, and jobs whose inputs changed (scripts/select_check_pr_jobs.py, #1960).
# --all is --full for the whole workspace and every job.
# The full run is heavy: before a PR, run the light set and let the Draft
# PR's CI run the rest (#632). Lean runs through tools/lean/scripts/build.sh, which allows one
# Lean run at a time on the machine.
# --full requires `npm ci` first: the Workflow replays stage runs pr_readiness with node_modules/.bin/quint (#1805).
# Usage: bash scripts/check_pr.sh [--full | --all]  |  FRAKTOR_JOBS=2 bash scripts/check_pr.sh
set -euo pipefail
unset CDPATH

repo_root="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd -P)"
cd "$repo_root"

run_all=false
light=true
for arg in "$@"; do
  case "$arg" in
    --full) light=false ;;
    --all) run_all=true light=false ;;
    *) echo "usage: bash scripts/check_pr.sh [--full | --all]" >&2; exit 2 ;;
  esac
done

pass_args=()
if $run_all; then
  pass_args=(--all)
fi

run_formal_phases() {
  local selector="$repo_root/scripts/select_formal_targets.py"
  if [ ! -f "$selector" ]; then
    echo "error: '$selector' is missing; cannot run Quint Verify and Lean Verify (#2062)." >&2
    exit 2
  fi

  local quint_lines
  quint_lines="$(python3 "$selector" --kind quint "${pass_args[@]+"${pass_args[@]}"}" | python3 -c '
import json, sys
for t in json.load(sys.stdin).get("targets", []):
    steps = t.get("full_max_steps") or t.get("max_steps", 5)
    print("|".join([
        str(t.get("spec", "")),
        str(t.get("main", "")),
        str(t.get("invariant", "")),
        str(steps),
    ]))
')"
  if [ -n "$quint_lines" ]; then
    local quint="$repo_root/node_modules/.bin/quint"
    if [ ! -x "$quint" ]; then
      echo "error: '$quint' is required for Quint Verify when Quint specs change (#2062). Run 'npm ci' and rerun: bash scripts/check_pr.sh" >&2
      exit 2
    fi
    echo "==> [formal 1/2] Quint Verify"
    local spec main inv max_steps
    while IFS='|' read -r spec main inv max_steps; do
      [ -n "$spec" ] || continue
      echo "  -> quint verify: $spec (main=$main, invariant=$inv, max_steps=$max_steps)"
      local qargs=()
      [ -n "$main" ] && qargs+=(--main "$main")
      [ -n "$inv" ] && qargs+=(--invariant "$inv")
      [ -n "$max_steps" ] && qargs+=(--max-steps "$max_steps")
      "$quint" verify "${qargs[@]}" "$spec"
    done <<< "$quint_lines"
  fi

  local lean_lines
  lean_lines="$(python3 "$selector" --kind lean "${pass_args[@]+"${pass_args[@]}"}" | python3 -c '
import json, sys
for t in json.load(sys.stdin).get("targets", []):
    print("|".join([
        str(t.get("name", "")),
        str(t.get("axioms_file") or ""),
        "1" if t.get("rust_changed") else "0",
    ]))
')"
  if [ -n "$lean_lines" ]; then
    local lean_build="$repo_root/tools/lean/scripts/build.sh"
    local lake_targets=()
    local axiom_files=()
    local regen_targets=()
    local name ax rust_changed
    while IFS='|' read -r name ax rust_changed; do
      [ -n "$name" ] && lake_targets+=("$name")
      [ -n "$ax" ] && axiom_files+=("$ax")
      [ "$rust_changed" = "1" ] && [ -n "$name" ] && regen_targets+=("$name")
    done <<< "$lean_lines"
    if [ ! -x "$lean_build" ] || ! command -v lake >/dev/null 2>&1; then
      echo "error: 'tools/lean/scripts/build.sh' and 'lake' are required for Lean Verify when Lean targets change (#2062)." >&2
      exit 2
    fi
    if { ! $light || [ "${#regen_targets[@]}" -gt 0 ]; } && [ ! -d "${AENEAS_DIR:-$repo_root/tools/lean/.aeneas}/backends/lean" ]; then
      echo "error: 'tools/lean/.aeneas/backends/lean' is missing; unpack the Aeneas release into tools/lean/.aeneas (see docs/guides/lean-aeneas.md) and rerun: bash scripts/check_pr.sh" >&2
      exit 2
    fi
    echo "==> [formal 2/2] Lean Verify"
    if [ "${#regen_targets[@]}" -gt 0 ]; then
      python3 "$repo_root/scripts/lean_regenerate_check.py" --root "$repo_root" "${regen_targets[@]}"
    fi
    if $light; then
      bash "$lean_build" lint "${lake_targets[@]}"
      return 0
    fi
    local lean_log
    lean_log="$(mktemp)"
    if ! bash "$lean_build" lake build "${lake_targets[@]}" 2>&1 | tee "$lean_log"; then
      rm -f "$lean_log"
      exit 1
    fi
    if grep -n "declaration uses .sorry." "$lean_log"; then
      echo "error: Lean proof uses sorry (#2062)." >&2
      rm -f "$lean_log"
      exit 1
    fi
    rm -f "$lean_log"
    for ax in "${axiom_files[@]+"${axiom_files[@]}"}"; do
      local ax_out
      ax_out="$(mktemp)"
      if ! bash "$lean_build" lake env lean "$ax" 2>&1 | tee "$ax_out"; then
        rm -f "$ax_out"
        exit 1
      fi
      if ! python3 - "$ax_out" <<'PY'
import re, sys
text = open(sys.argv[1], encoding="utf-8").read()
allowed = {"propext", "Classical.choice", "Quot.sound"}
found = re.findall(r"'([^']+)' depends on axioms: \[([^\]]*)\]", text)
bad = [(n, a.strip()) for n, ax in found for a in ax.split(",") if a.strip() and a.strip() not in allowed]
if not found or "sorryAx" in text or bad:
    sys.stderr.write(f"error: Lean axioms check failed: {bad or ('empty axioms output' if not found else 'sorryAx')}\n")
    sys.exit(1)
PY
      then
        rm -f "$ax_out"
        exit 1
      fi
      rm -f "$ax_out"
    done
  fi
}

# A run on a Mac outside CI removes the worktree's build outputs on the way
# out, passed, failed or interrupted (#2270): cargo keeps each test binary of
# fraktor-actor under target/debug/build/fraktor-actor/<hash>, three worktrees
# reached 35-43 GiB each, and kache's limit leaves its APFS clones in target/
# out. FRAKTOR_CHECK_PR_KEEP_TARGET=1 keeps them.
local_mac_run() {
  [ "$(uname -s)" = Darwin ] && [ -z "${CI:-}" ] && [ -z "${GITHUB_ACTIONS:-}" ]
}
# Each run of the worktree leaves a marker naming its pid; the outer entry and
# the core it starts share FRAKTOR_CHECK_PR_RUN_ID. While another run's process
# is alive, its build outputs stay. One lock per worktree covers a run's
# registration and another's check-then-remove, so a run that starts during a
# removal waits for it to end instead of building into what is being removed.
runs_dir="${FRAKTOR_CHECK_PR_RUNS_DIR:-$HOME/.cache/fraktor-rs/check-pr-runs}/$(printf '%s' "$repo_root" | cksum | cut -d ' ' -f 1)"
owns_run_marker=false
clean_build_outputs=false
runs_lock="$runs_dir.lk"
holds_runs_lock=false
with_runs_lock() {
  local holder status
  mkdir -p "${runs_dir%/*}"
  # The lock is a link to its holder's pid, made in one step, so no lock is
  # ever without a holder. A holder that died (SIGKILL) leaves it; break it.
  until ln -s "$$" "$runs_lock" 2>/dev/null; do
    holder="$(readlink "$runs_lock" 2>/dev/null || true)"
    if [ -n "$holder" ] && ! kill -0 "$holder" 2>/dev/null; then
      rm -f "$runs_lock"
      continue
    fi
    sleep 1
  done
  holds_runs_lock=true
  "$@"
  status=$?
  release_runs_lock
  return "$status"
}
release_runs_lock() {
  holds_runs_lock=false
  # Only a link to this run's pid: a signal that lands after the removal must
  # not take down the lock another run has taken since.
  if [ "$(readlink "$runs_lock" 2>/dev/null)" = "$$" ]; then
    rm -f "$runs_lock"
  fi
}
register_run() {
  mkdir -p "$runs_dir"
  echo "$$" > "$runs_dir/$$"
}
remove_build_outputs() {
  local marker pid
  for marker in "$runs_dir"/*; do
    [ -f "$marker" ] && [ "${marker##*/}" != "$FRAKTOR_CHECK_PR_RUN_ID" ] || continue
    pid="$(cat "$marker" 2>/dev/null || true)"
    if [ -n "$pid" ] && kill -0 "$pid" 2>/dev/null; then
      echo "check_pr: kept target/ and tools/*/target; another run (pid $pid) uses this worktree"
      return 0
    fi
    rm -f "$marker"
  done
  rm -rf "$repo_root/target" "$repo_root"/tools/*/target "$repo_root"/tools/*/*/target
  echo "check_pr: removed target/ and tools/*/target (FRAKTOR_CHECK_PR_KEEP_TARGET=1 keeps them)"
}
on_exit() {
  local status=$?
  # Neither a failing report nor bash 3.2's unset empty arrays may skip the cleanup.
  set +eu
  trap - EXIT
  # A closed stdout/stderr pipe must not abort cleanup or replace the exit status with SIGPIPE (#2307).
  trap '' PIPE
  # A run stopped while it held the lock (registering) lets it go first.
  if $holds_runs_lock; then
    release_runs_lock
  fi
  # On a Mac a second Ctrl-C or SIGTERM must not cut the removal short.
  if $clean_build_outputs; then
    trap '' INT TERM
  fi
  if declare -F report_stages >/dev/null; then
    report_stages "$status"
  fi
  if $clean_build_outputs && [ "${FRAKTOR_CHECK_PR_KEEP_TARGET:-}" = 1 ]; then
    echo "check_pr: kept target/ and tools/*/target (FRAKTOR_CHECK_PR_KEEP_TARGET=1)"
  elif $clean_build_outputs; then
    with_runs_lock remove_build_outputs
  fi
  if $owns_run_marker; then
    rm -f "$runs_dir/$FRAKTOR_CHECK_PR_RUN_ID"
  fi
  exit "$status"
}
start_run() {
  trap on_exit EXIT
  local_mac_run || return 0
  clean_build_outputs=true
  trap 'exit 130' INT
  trap 'exit 143' TERM
  # macOS keeps every .o beside a binary for its unpacked debug info. Without
  # debug info three fraktor-actor tests built into 478 MiB instead of 1.1 GiB
  # (line-tables-only 664 MiB, split-debuginfo=off 1.07 GiB) and 42% faster.
  # kache keys it apart from builds with debug info; CI keeps its own.
  export CARGO_PROFILE_DEV_DEBUG="${CARGO_PROFILE_DEV_DEBUG:-0}"
  if [ -z "${FRAKTOR_CHECK_PR_RUN_ID:-}" ]; then
    export FRAKTOR_CHECK_PR_RUN_ID="$$"
    owns_run_marker=true
    with_runs_lock register_run
  fi
}

python3 scripts/local_rust_pause_guard.py

if ! command -v cargo >/dev/null 2>&1; then
  echo "error: 'cargo' is required for Rust gates. Install Rust (rustup) and rerun: bash scripts/check_pr.sh" >&2
  exit 2
fi

# Matches read the whole output first: under pipefail, `cmd | grep -q` also fails when grep stops
# before cmd has written everything (#2308). They then run inside bash: since bash 5.1, `<<<` can
# write to a pipe before its reader starts, and that blocks when the pipe is too small.
has_line() {
  [[ $'\n'"$1"$'\n' == *$'\n'"$2"$'\n'* ]]
}
if ! installed_targets="$(rustup target list --installed)"; then
  echo "error: 'rustup target list --installed' failed" >&2
  exit 2
fi
if ! has_line "$installed_targets" 'thumbv7em-none-eabihf'; then
  echo "error: Rust target 'thumbv7em-none-eabihf' is not installed. Run 'rustup target add thumbv7em-none-eabihf' and rerun: bash scripts/check_pr.sh" >&2
  exit 2
fi

start_run
jobs="${FRAKTOR_JOBS:-2}"

# Auto-enable the isolated local kache v2.5.1 wrapper on Mac workers when installed,
# without touching global ~/.cargo/config.toml or CI environments.
# Kill switch: KACHE_DISABLED=1 (or true/TRUE) or the disable flag file.
configure_local_kache() {
  if [ -n "${CI:-}" ] || [ -n "${GITHUB_ACTIONS:-}" ]; then
    return 0
  fi

  local disable_file="${FRAKTOR_KACHE_DISABLE_FILE:-$HOME/.orca/bots/fraktor-rs/state/kache-disabled}"
  case "${KACHE_DISABLED:-}" in
    1|true|TRUE)
      export KACHE_DISABLED=1
      unset RUSTC_WRAPPER
      return 0
      ;;
  esac
  if [ -f "$disable_file" ]; then
    export KACHE_DISABLED=1
    unset RUSTC_WRAPPER
    return 0
  fi

  if [ -n "${RUSTC_WRAPPER:-}" ]; then
    return 0
  fi

  local kache_bin="${FRAKTOR_KACHE_BIN:-$HOME/.local/lib/fraktor-kache/v2.5.1/kache}"
  local kache_engine="${FRAKTOR_KACHE_ENGINE:-$(dirname "$kache_bin")/kache-engine}"
  local kache_base="${FRAKTOR_KACHE_BASE:-$HOME/.cache/fraktor-rs/kache}"
  if [ -x "$kache_bin" ] && [ -x "$kache_engine" ] && [ -f "$kache_base/config.toml" ]; then
    export KACHE_BIN="$kache_bin"
    export KACHE_CONFIG="${KACHE_CONFIG:-$kache_base/config.toml}"
    export KACHE_CACHE_DIR="${KACHE_CACHE_DIR:-$kache_base/store}"
    export KACHE_SOCKET_PATH="${KACHE_SOCKET_PATH:-$kache_base/kache.sock}"
    export KACHE_MAX_SIZE="${KACHE_MAX_SIZE:-30GiB}"
    export RUSTC_WRAPPER="$kache_bin"
  fi
}

configure_local_kache

# Every run keeps its output and the elapsed time of each stage in
# FRAKTOR_CHECK_PR_LOG_DIR (default ~/.cache/fraktor-rs/check-pr-logs).
log_dir="${FRAKTOR_CHECK_PR_LOG_DIR:-$HOME/.cache/fraktor-rs/check-pr-logs}"
mkdir -p "$log_dir"
log_file="$log_dir/$(date +%Y%m%d-%H%M%S)-$(basename "$repo_root")-$$.log"
# On a Mac the tee ignores Ctrl-C and SIGTERM to the group and ends when this
# shell does, so the cleanup on the way out still writes to the log instead of
# dying of SIGPIPE (#2270). Ignore INT/TERM before forking `>(...)` rather than
# calling `trap '' INT` inside `>(...)` (Bash 5.x resets SIGINT to SIG_DFL on
# `trap '' INT` in an async subshell, #2307), and pass `-i` to `tee`.
if $clean_build_outputs; then
  trap '' PIPE
  trap '' INT TERM
  exec > >(exec tee -i -a "$log_file") 2>&1
  trap 'exit 130' INT
  trap 'exit 143' TERM
else
  exec > >(tee -a "$log_file") 2>&1
fi
echo "check_pr: log $log_file (head $(git rev-parse --short HEAD), FRAKTOR_JOBS=$jobs, RUSTC_WRAPPER=${RUSTC_WRAPPER:-unset})"

stage_name=""
stage_started=$SECONDS
stage_times=()
skipped=()
# Every check skipped here still runs in merge_group (ci.yml's check job and the
# jobs of #1960). A PR to main runs only light checks since #1778.
skipped_report="$(mktemp)"
# The lists of the tests each wrapped cargo test selects, for "MBT replays are selected" (#922, #1960).
mbt_lists="$(mktemp -d)"
# The coverage profiles of this run, apart from any other run of the same worktree.
coverage_profiles="$(mktemp -d)"
end_stage() {
  if [ -n "$stage_name" ]; then
    stage_times+=("$((SECONDS - stage_started))s  $stage_name")
    echo "<== $stage_name: $((SECONDS - stage_started))s"
  fi
  stage_name=""
}
stage() {
  end_stage
  stage_name="$1"
  stage_started=$SECONDS
  echo "==> $1"
}
skip() {
  skipped+=("$1: $2")
  echo "--- skipped $1: $2"
}
report_stages() {
  local status=$1
  end_stage
  echo "check_pr: stage times (exit $status, total ${SECONDS}s, log $log_file)"
  local line
  # bash 3.2 (macOS) treats an empty array as unset under set -u.
  if [ "${#stage_times[@]}" -gt 0 ]; then
    for line in "${stage_times[@]}"; do
      echo "  $line"
    done
  fi
  while IFS= read -r line; do
    skipped+=("$line")
  done < "$skipped_report"
  rm -f "$skipped_report"
  rm -rf "$mbt_lists" "$coverage_profiles"
  if [ "${#skipped[@]}" -gt 0 ]; then
    if $light; then
      echo "check_pr: left to CI; not run here (run them with --full)"
    else
      echo "check_pr: skipped here (scope: ${scope-unknown}); CI selects them by the same inputs or runs them in full"
    fi
    for line in "${skipped[@]}"; do
      echo "  $line"
    done
  fi
}

if $light; then
  stage "light check"
  CARGO_BUILD_JOBS="$jobs" cargo run --quiet --locked --manifest-path tools/xtask/Cargo.toml -p xtask -- \
    light-check --skipped "$skipped_report"
  stage "formal checks of the changed specs and targets"
  run_formal_phases
  end_stage
  echo "pre-PR gates: light check PASS; CI runs the checks listed below"
  exit 0
fi

if $run_all; then
  scope=all
else
  stage "select scope"
  # A documentation-only change skips the Rust stages, as CI's docs-only
  # classification does (#1656). The decision is the Rust selector in xtask;
  # when it cannot read the changed paths, the regular scope selection below
  # stays in charge, so no check is lost.
  docs_only=""
  if [ "${GITHUB_ACTIONS:-}" != "true" ]; then
    docs_only="$(cargo run -j "$jobs" --quiet --locked --manifest-path "$repo_root/tools/xtask/Cargo.toml" -p xtask -- scope-select --root "$repo_root" || true)"
  fi
  if [ "$docs_only" = "docs-only" ]; then
    echo "==> documentation-only change: skipping the Rust stages (#1656)"
    scope=""
  else
    scope="$(python3 scripts/select_rust_scope.py)"
  fi
fi
all_jobs="$(python3 scripts/select_check_pr_jobs.py --scope all)"
selected_jobs="$(python3 scripts/select_check_pr_jobs.py --scope "$scope")"

stage "fast gates"
if [ "$scope" = all ]; then
  bash scripts/check_fast_gates.sh --all
else
  # aislop also finds Python, JavaScript, and tools/syn-check/*.rs problems, so
  # non-Rust and syn-check scopes still run it when select_fast_gates.py selects
  # it for the changed paths (#1847). Why cargo clippy cannot be decoupled here
  # and the future alternatives are recorded in docs/design/issue-1847-check-pr-aislop.md.
  FAST_GATES_SKIPPED_REPORT="$skipped_report" bash scripts/check_fast_gates.sh
fi

if [ -f "$repo_root/scripts/check_cargo_deny_licenses.py" ]; then
  stage "dependency licenses (cargo-deny, #2675)"
  python3 scripts/check_cargo_deny_licenses_test.py
  python3 scripts/check_cargo_deny_licenses.py
fi

in_scope() {
  [ "$scope" = all ] || [[ " $scope " == *" $1 "* ]]
}

# A cargo test of a CI step, wrapped as ci.yml wraps it, so that the step's
# check of the MBT replays reads what it selects (scripts/mbt_test_selection.py).
mbt_run() {
  local job=$1 step=$2
  shift 2
  python3 scripts/mbt_test_selection.py --lists "$mbt_lists" --job "$job" run --step "$step" -- "$@"
}
# "MBT replays are selected" of a job; the extra arguments narrow it to the packages built here.
mbt_check() {
  local job=$1
  shift
  stage "MBT replays are selected ($job)"
  python3 scripts/mbt_test_selection.py --lists "$mbt_lists" --job "$job" check "$@"
}

# The jobs of ci.yml outside the check job (#1960). Since #1778 a PR to main
# runs none of them, so each runs here when its inputs changed. The job's
# workspace builds in a directory of its own under target/. scripts/check_workflows_check_pr.py's JOBS says
# where each job of ci.yml runs before merge_group.
for job in $all_jobs; do
  [[ " $selected_jobs " == *" $job "* ]] || skip "[jobs] $job" "no input of the job changed"
done
in_job() {
  [[ " $selected_jobs " == *" $1 "* ]]
}

if in_job kernel-no-std; then
  stage "[jobs] kernel-no-std (#964, #950)"
  kernel_tests="$repo_root/target/kernel-source-tests"
  CARGO_TARGET_DIR="$kernel_tests" cargo test -j "$jobs" --locked --manifest-path tools/kernel-source-tests/Cargo.toml --lib --no-default-features --features test-support
  CARGO_TARGET_DIR="$kernel_tests" cargo test -j "$jobs" --locked --manifest-path tools/kernel-source-tests/Cargo.toml -p kernel-test-host
  CARGO_TARGET_DIR="$kernel_tests" mbt_run kernel-no-std "kernel unit tests with the blocking waits (#950)" cargo test -j "$jobs" --locked --manifest-path tools/kernel-source-tests/Cargo.toml --lib --no-default-features --features test-support,blocking-api
  mbt_check kernel-no-std
fi

# condition-one-coverage and fsm-timer-scan-coverage read the same test
# binary, built once with coverage. A failure to add llvm-tools fails the stage.
if in_job condition-one-coverage || in_job fsm-timer-scan-coverage; then
  stage "[jobs] kernel-source-tests with coverage (build)"
  if ! command -v jq >/dev/null 2>&1; then
    echo "error: 'jq' is required to find the test binary built with coverage. Install it and rerun: bash scripts/check_pr.sh" >&2
    exit 2
  fi
  rustup component add llvm-tools
  coverage_dir="$repo_root/target/kernel-coverage"
  # Coverage instrumentation embeds source paths in LLVM coverage mappings; bypass
  # kache so cached .rlib artifacts from another checkout path are never reused (#2210).
  coverage_binary="$(RUSTFLAGS="-C instrument-coverage" RUSTC_WRAPPER="" CARGO_BUILD_RUSTC_WRAPPER="" KACHE_DISABLED=1 CARGO_TARGET_DIR="$coverage_dir" cargo test -j "$jobs" --locked --manifest-path tools/kernel-source-tests/Cargo.toml --lib --no-default-features --features test-support,blocking-api --no-run --message-format=json \
    | jq -r 'select(.reason == "compiler-artifact" and .profile.test == true and .target.name == "kernel_source_tests") | .executable')"
  test -x "$coverage_binary"
fi
if in_job condition-one-coverage; then
  stage "[jobs] condition-one-coverage (#985)"
  python3 scripts/condition_one_coverage.py --binary "$coverage_binary" --out "$coverage_profiles/condition-one"
fi
if in_job fsm-timer-scan-coverage; then
  stage "[jobs] fsm-timer-scan-coverage"
  cargo run -j "$jobs" --locked --manifest-path tools/xtask/Cargo.toml -p xtask -- fsm-timer-scan-coverage --binary "$coverage_binary" --out "$coverage_profiles/fsm-timer"
fi

if in_job id-allocator; then
  stage "[jobs] id-allocator (host, #525)"
  irq_model=scripts/issue-263/irq-model/Cargo.toml
  CARGO_TARGET_DIR="$repo_root/target/irq-model" cargo test -j "$jobs" --locked --manifest-path "$irq_model"
  # The armv5te half runs once the machine has its linker and qemu-user, and
  # then its line in MERGE_GROUP_ONLY has to go.
  armv5te="cargo test --locked --manifest-path $irq_model --target armv5te-unknown-linux-gnueabi"
  if command -v arm-linux-gnueabi-gcc >/dev/null 2>&1 && command -v qemu-arm >/dev/null 2>&1; then
    stage "[jobs] id-allocator (armv5te under qemu-user)"
    rustup target add armv5te-unknown-linux-gnueabi
    if ! armv5te_cfg="$(rustc --print cfg --target armv5te-unknown-linux-gnueabi)"; then
      echo "error: 'rustc --print cfg --target armv5te-unknown-linux-gnueabi' failed" >&2
      exit 1
    fi
    if has_line "$armv5te_cfg" 'target_has_atomic="64"'; then
      echo "error: armv5te-unknown-linux-gnueabi has 64-bit atomics, so it does not build the counter" >&2
      exit 1
    fi
    CARGO_TARGET_ARMV5TE_UNKNOWN_LINUX_GNUEABI_LINKER=arm-linux-gnueabi-gcc \
      CARGO_TARGET_ARMV5TE_UNKNOWN_LINUX_GNUEABI_RUNNER="qemu-arm -L /usr/arm-linux-gnueabi" \
      CARGO_TARGET_DIR="$repo_root/target/irq-model" cargo test -j "$jobs" --locked --manifest-path "$irq_model" --target armv5te-unknown-linux-gnueabi
    if python3 scripts/check_workflows_check_pr.py --merge-group-only "$armv5te"; then
      echo "::warning::\`$armv5te\` ran here; remove it from MERGE_GROUP_ONLY in scripts/check_workflows_check_pr.py" >&2
    fi
  else
    skip "[jobs] id-allocator (armv5te under qemu-user)" "飛ばした（この機械に qemu-user と armv5te のリンカが無い）"
  fi
fi

# The link checks build workspaces of their own whose paths they read, so
# they build in place, with the default target directory.
if in_job execution-host-link-check; then
  stage "[jobs] execution-host-link-check (#946)"
  CARGO_BUILD_JOBS="$jobs" python3 tools/execution-host-link-check/check_test.py
  CARGO_BUILD_JOBS="$jobs" python3 tools/execution-host-link-check/check.py
fi
if in_job embedded-link-check; then
  stage "[jobs] embedded-link-check (#1013)"
  CARGO_BUILD_JOBS="$jobs" python3 tools/embedded-link-check/check_test.py
  CARGO_BUILD_JOBS="$jobs" python3 tools/embedded-link-check/check.py
fi

# The stages before the syn-check ones; a change to tools/syn-check alone skips them.
rust_stages=(
  "[rust 1/7] cargo fmt --check"
  "[rust 2/7] cargo clippy"
  "[rust 2/7] cargo clippy (kernel crate alone, #950)"
  "[rust 3/7] cargo test"
  "[rust 3/7] crate dependencies and tools tests"
  "[rust 4/7] cargo check (no_std, thumbv7em)"
  "[rust 4/7] no-test-support verify (#440)"
  "[rust 5/7] no-std reentry verify (#689)"
)
syn_check_stages=(
  "[rust 6/7] syn-check tests"
  "[rust 6/7] syn checker at the base"
  "[rust 6/7] cohesion.lock issues"
)

# Quint Verify and Lean Verify run after the Rust gates, whichever scope ends the run.
all_pass() {
  run_formal_phases
  echo "pre-PR gates: $1"
  exit 0
}

stage "[rust 7/7] syn checker"
CARGO_BUILD_JOBS="$jobs" bash scripts/syn_check.sh

if [ -z "$scope" ]; then
  for name in "${rust_stages[@]}" "${syn_check_stages[@]}"; do
    skip "$name" "no Rust input changed"
  done
  all_pass "no Rust input changed; ALL PASS (run with --all to check the whole workspace)"
fi

# Every cohesion.lock row names an open burn-down issue, read with gh (#1172). Without network,
# run `lock-issues --offline` by hand: it skips only the closed-issue check.
lock_issues() {
  stage "[rust 6/7] cohesion.lock issues"
  cargo run -j "$jobs" --quiet --release --locked --manifest-path tools/syn-check/Cargo.toml -- lock-issues .
}

# The checker of main's tip judges the crates, as merge_group's
# `syn checker at the base` does with the group's base (#1044). Its worktree lives in a temporary
# directory and is removed on the way out, failed or not.
syn_checker_at_base() {
  stage "[rust 6/7] syn checker at the base"
  local base
  base="$(git rev-parse --verify refs/remotes/origin/main 2>/dev/null || git rev-parse --verify refs/heads/main)"
  (
    work="$(mktemp -d)"
    trap 'git worktree remove --force "$work/syn-check-base-$base" 2>/dev/null || true; rm -rf "$work"' EXIT
    RUNNER_TEMP="$work" bash scripts/syn_check_at_base.sh "$base"
  )
}

if [ "$scope" = syn-check ]; then
  # Only tools/syn-check changed: run its tests and base-checker safeguards.
  for name in "${rust_stages[@]}"; do
    skip "$name" "only tools/syn-check changed"
  done
  stage "[rust 6/7] syn-check tests"
  cargo test -j "$jobs" --quiet --locked --manifest-path tools/syn-check/Cargo.toml
  syn_checker_at_base
  lock_issues
  all_pass "ALL PASS (scope: syn-check)"
fi

if ! has_line "$installed_targets" 'wasm32-unknown-unknown'; then
  echo "error: Rust target 'wasm32-unknown-unknown' is not installed. Run 'rustup target add wasm32-unknown-unknown' and rerun: bash scripts/check_pr.sh" >&2
  exit 2
fi

if in_scope fraktor-edge; then
  for edge_target in thumbv6m-none-eabi thumbv8m.main-none-eabihf; do
    if ! has_line "$installed_targets" "$edge_target"; then
      echo "error: Rust target '$edge_target' is not installed. Run 'rustup target add $edge_target' and rerun: bash scripts/check_pr.sh" >&2
      exit 2
    fi
  done
fi

stage "[rust 1/7] cargo fmt --check"
cargo fmt --all -- --check

if [ "$scope" = all ]; then
  packages=(--workspace)
else
  echo "==> scope: $scope (run with --all to check the whole workspace)"
  packages=()
  for package in $scope; do
    packages+=(-p "$package")
  done
fi

clippy_public_docs() {
  CARGO_BUILD_JOBS="$jobs" cargo run --quiet --locked --manifest-path tools/xtask/Cargo.toml -p xtask --bin clippy-public-docs -- \
    clippy -j "$jobs" "$@"
}

stage "[rust 2/7] cargo clippy"
clippy_public_docs "${packages[@]}" --all-targets -- -D warnings
if in_scope fraktor-actor; then
  clippy_public_docs --locked -p fraktor-actor --features tokio --test port_contract -- -D warnings
  clippy_public_docs --locked -p fraktor-actor -p fraktor-actor-adaptor-std --features tracing --lib --test slf4j_logger_spec --test tracing_logger_callsite_limit_test --test tracing_logger_marker_replay_test --test tracing_logger_message_mbt_test --test tracing_logger_test -- -D warnings
fi

# The kernel crate is one a user can depend on alone (#950); the clippy above
# builds it with the features the workspace unifies, these with each set a
# user can select (#1956).
if in_scope fraktor-actor-kernel; then
  stage "[rust 2/7] cargo clippy (kernel crate alone, #950)"
  clippy_public_docs -p fraktor-actor-kernel --all-targets -- -D warnings
  clippy_public_docs -p fraktor-actor-kernel --all-targets --features test-support -- -D warnings
  clippy_public_docs -p fraktor-actor-kernel --all-targets --features test-support,blocking-api -- -D warnings
else
  skip "${rust_stages[2]}" "fraktor-actor-kernel is not in the scope"
fi

stage "[rust 3/7] cargo test"
cargo fmt --manifest-path tools/xtask/draft-ready/Cargo.toml --check
cargo clippy -j "$jobs" --locked --manifest-path tools/xtask/draft-ready/Cargo.toml --all-targets -- -D warnings
mbt_run check "Replay draft decisions" cargo test -j "$jobs" --locked --manifest-path tools/xtask/draft-ready/Cargo.toml
mbt_run check "cargo test" cargo test -j "$jobs" --locked "${packages[@]}"
if in_scope fraktor-actor; then
  mbt_run check "cargo test (port contracts with tokio)" cargo test -j "$jobs" --locked -p fraktor-actor --features tokio --test port_contract
  mbt_run check "cargo test (tracing logger)" cargo test -j "$jobs" --locked -p fraktor-actor -p fraktor-actor-adaptor-std --features tracing --lib --test slf4j_logger_spec --test tracing_logger_callsite_limit_test --test tracing_logger_marker_replay_test --test tracing_logger_message_mbt_test --test tracing_logger_test
fi
if in_scope fraktor-edge; then
  cargo test -j "$jobs" --locked -p fraktor-edge --features client,gateway
fi
cargo clippy -j "$jobs" --locked --manifest-path tools/xtask/Cargo.toml --workspace --all-targets -- -D warnings
cargo run -j "$jobs" --locked --manifest-path tools/xtask/Cargo.toml -p xtask -- xtask-tests
mbt_run check "Workflow replays" cargo test -j "$jobs" --locked --manifest-path tools/xtask/Cargo.toml
PATH="$repo_root/node_modules/.bin:$PATH" cargo test -j "$jobs" --locked --manifest-path tools/xtask/Cargo.toml -p xtask --test workflows --test cargo_mutants --test coverage_mbt --test issue_labeler --test md_links --test release --test routes --test scope_select_parity --test trees
PATH="$repo_root/node_modules/.bin:$PATH" cargo test -j "$jobs" --locked --manifest-path tools/xtask/Cargo.toml -p xtask --test pr_readiness
cargo test -j "$jobs" --locked --manifest-path tools/xtask/Cargo.toml -p xtask --bin xtask --bin clippy-public-docs --bin coverage --bin pr-readiness --bin release --bin signal-policy --bin quint-shim --bin mbt-evidence
cargo test -j "$jobs" --locked --manifest-path tools/xtask/Cargo.toml -p ledger-scala-cases-domain
cargo test -j "$jobs" --locked --manifest-path tools/xtask/Cargo.toml -p xtask --test quint_shim --test trace_evidence
cargo test -j "$jobs" --locked --manifest-path tools/xtask/Cargo.toml -p check-domain -p claude-review-domain -p coverage-badge-domain -p coverage-domain -p crate-boundary-domain -p domain-primitives-domain -p forward-trace-domain -p fsm-timer-scan-domain -p gha-expr-domain -p issue-labeler-domain -p lean-layer1 -p lean-layer1-domain -p loc-badges-domain -p md-links-domain -p merge-line-domain -p mq-concurrency-domain -p pr-readiness-domain -p pr-signal-yaml -p public-api-coverage-domain -p quint-fixtures-domain -p quint-pr-specs-domain -p retry-backoff-domain -p selection-scope-domain -p signal-policy-domain -p spec-kind-domain -p tools-check-domain -p trace-read-domain -p veil-domain -p wasm-deps-domain -p wasm-report-domain -p wasm32-check-domain -p workflows-domain -p xtask-domain -p xtask-release-domain
cargo test -j "$jobs" --locked --manifest-path tools/xtask/draft-ready-domain/Cargo.toml
cargo test -j "$jobs" --locked --manifest-path tools/lean/correspondence/Cargo.toml
cargo test -j "$jobs" --locked --manifest-path tools/ledger-domain/Cargo.toml
cargo test -j "$jobs" --locked --manifest-path tools/module-file-domain/Cargo.toml
# The replays of quint_shards.qnt run by manifest, so every scope runs and checks them (#2620).
mbt_run check "quint shards domain (#2620)" cargo test -j "$jobs" --locked --manifest-path tools/quint-shards-domain/Cargo.toml
# The package-cohesion replays run by manifest too, so every scope runs and checks them (#1171).
stage "[rust 6/7] syn-check tests"
mbt_run check "syn-check tests" cargo test -j "$jobs" --locked --manifest-path tools/syn-check/Cargo.toml
# A scoped run checks the replays of the packages it tested.
if [ "$scope" = all ]; then
  mbt_check check
else
  mbt_check check $(printf -- '--package %s ' $scope)
fi
stage "[rust 3/7] crate dependencies and tools tests"
python3 scripts/check_crate_dependencies_test.py
python3 scripts/check_crate_dependencies.py
cargo run -j "$jobs" --locked --manifest-path tools/xtask/Cargo.toml -p xtask -- crate-boundary
python3 scripts/check_execution_host_definers_test.py
python3 scripts/check_execution_host_definers.py
python3 scripts/check_kernel_source_tests_manifest_test.py
python3 scripts/check_kernel_source_tests_manifest.py
if git grep -n -I -i -E '(//[/!]?|/\*[*!]?)[[:space:]]*syn-check:|^[[:space:]]*(\*[[:space:]]*)?syn-check:' -- 'crates/*.rs' 'crates/**/*.rs' 'examples/**/*.rs'; then
  echo 'error: syn-check suppression comments are forbidden (#1044). Fix the structure the rule is about.' >&2
  exit 1
fi
cargo test -j "$jobs" --locked --manifest-path tools/actor-architecture/Cargo.toml
cargo test -j "$jobs" --locked --manifest-path tools/lock-discipline-trial/Cargo.toml
cargo check -j "$jobs" --locked --manifest-path tools/lock-discipline-trial/Cargo.toml --lib --target thumbv7em-none-eabihf
RUSTFLAGS="--cfg loom" cargo test -j "$jobs" --locked --release --manifest-path tools/kernel-loom-tests/Cargo.toml -- --test-threads=1
for seed in 1 2 3; do
  python3 tools/quint-shards-domain/differential.py --seed "$seed" --count 20000 \
    --binary "${CARGO_TARGET_DIR:-tools/quint-shards-domain/target}/debug/quint-shards-verdicts"
done

# A warning fails the build without std, as in merge_group (#1041).
stage "[rust 4/7] cargo check (no_std, thumbv7em)"
if in_scope fraktor-actor-port; then
  RUSTFLAGS="-D warnings" cargo check -j "$jobs" -p fraktor-actor-port --target thumbv7em-none-eabihf
fi
# The kernel's domain crate builds without std on its own (#1760).
RUSTFLAGS="-D warnings" cargo check -j "$jobs" -p fraktor-actor-kernel-domain --target thumbv7em-none-eabihf
if in_scope fraktor-config-domain; then
  RUSTFLAGS="-D warnings" cargo check -j "$jobs" -p fraktor-config-domain --target thumbv7em-none-eabihf
fi
if in_scope fraktor-config-kernel; then
  RUSTFLAGS="-D warnings" cargo check -j "$jobs" -p fraktor-config-kernel --target thumbv7em-none-eabihf
fi
if in_scope fraktor-actor-kernel; then
  RUSTFLAGS="-D warnings" cargo check -j "$jobs" -p fraktor-actor-kernel --target thumbv7em-none-eabihf
  cargo check -j "$jobs" -p fraktor-actor-kernel --features blocking-api --target thumbv7em-none-eabihf
fi
if in_scope fraktor-actor; then
  RUSTFLAGS="-D warnings" cargo check -j "$jobs" -p fraktor-actor --no-default-features --target thumbv7em-none-eabihf
fi
if in_scope fraktor-actor-typed; then
  RUSTFLAGS="-D warnings" cargo check -j "$jobs" -p fraktor-actor-typed --target thumbv7em-none-eabihf
fi
if in_scope fraktor-stream-kernel; then
  RUSTFLAGS="-D warnings" cargo check -j "$jobs" -p fraktor-stream-kernel --target thumbv7em-none-eabihf
  cargo check -j "$jobs" -p fraktor-stream-kernel --features blocking-api --target thumbv7em-none-eabihf
fi
# The examples' library without std is no_std_minimal alone (#2494).
if in_scope fraktor-examples; then
  RUSTFLAGS="-D warnings" cargo check -j "$jobs" -p fraktor-examples --no-default-features --target thumbv7em-none-eabihf
fi
if in_scope fraktor-edge; then
  RUSTFLAGS="-D warnings" cargo check -j "$jobs" -p fraktor-edge --no-default-features --features client --target thumbv6m-none-eabi
  RUSTFLAGS="-D warnings" cargo check -j "$jobs" -p fraktor-edge --no-default-features --features client --target thumbv7em-none-eabihf
  RUSTFLAGS="-D warnings" cargo check -j "$jobs" -p fraktor-edge --no-default-features --features client --target thumbv8m.main-none-eabihf
  RUSTFLAGS="-D warnings" cargo check -j "$jobs" -p fraktor-edge --no-default-features --features client --target wasm32-unknown-unknown
fi
# Every eligible workspace crate in scope builds for wasm32-unknown-unknown (#1711).
if [ "$scope" = all ]; then
  cargo run -j "$jobs" --locked --manifest-path tools/xtask/Cargo.toml -p xtask -- wasm32-check
else
  cargo run -j "$jobs" --locked --manifest-path tools/xtask/Cargo.toml -p xtask -- wasm32-check "${packages[@]}"
fi

if in_scope fraktor-actor; then
  # fraktor-actor without test-support, in a crate outside the workspace (#440, #946).
  stage "[rust 4/7] no-test-support verify (#440)"
  verify=tools/no-test-support-verify/Cargo.toml
  if cargo tree --locked -e features -i fraktor-actor --manifest-path "$verify" | grep -F '"test-support"'; then
    echo "error: fraktor-actor is built with test-support in the verify crate" >&2
    exit 1
  fi
  if cargo tree --locked -e normal --no-default-features --manifest-path "$verify" | grep -F fraktor-actor-adaptor-std; then
    echo "error: fraktor-actor-adaptor-std is in the graph of the bundle without std" >&2
    exit 1
  fi
  if ! default_tree="$(cargo tree --locked -e normal --manifest-path "$verify")"; then
    echo "error: 'cargo tree' failed for the default bundle" >&2
    exit 1
  fi
  if [[ "$default_tree" != *fraktor-actor-adaptor-std* ]]; then
    echo "error: fraktor-actor-adaptor-std is missing from the graph of the default bundle" >&2
    exit 1
  fi
  cargo check -j "$jobs" --locked --manifest-path "$verify" --no-default-features
  cargo test -j "$jobs" --locked --manifest-path "$verify"
  cargo test -j "$jobs" --locked --manifest-path "$verify" --features with-test-support
  cargo test -j "$jobs" --locked --manifest-path "$verify" --no-default-features
  cargo check -j "$jobs" -p fraktor-actor --no-default-features --features test-support

  stage "[rust 5/7] no-std reentry verify (#689)"
  mbt_run no-std-reentry "no-std reentry verify (#689)" cargo test -j "$jobs" --locked --manifest-path tools/no-std-reentry-verify/Cargo.toml
  mbt_run no-std-reentry "no-std reentry verify (#689)" cargo test -j "$jobs" --locked --manifest-path tools/no-std-reentry-verify/Cargo.toml --features std
  cargo check -j "$jobs" --locked --manifest-path tools/no-std-reentry-verify/Cargo.toml --target thumbv7em-none-eabihf
  mbt_run no-std-reentry "wasm browser host verify (#765)" cargo test -j "$jobs" --locked --manifest-path tools/wasm-browser-prototype/Cargo.toml
  cargo build -j "$jobs" --locked --manifest-path tools/wasm-browser-prototype/Cargo.toml --target wasm32-unknown-unknown
  mbt_check no-std-reentry
else
  skip "${rust_stages[6]}" "fraktor-actor is not in the scope"
  skip "${rust_stages[7]}" "fraktor-actor is not in the scope"
fi

if [ "$scope" = all ]; then
  syn_checker_at_base
  lock_issues
else
  skip "${syn_check_stages[1]}" "tools/syn-check did not change"
  skip "${syn_check_stages[2]}" "tools/syn-check did not change"
fi

all_pass "ALL PASS (scope: $scope)"
