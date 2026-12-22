#!/usr/bin/env bash
# SPDX-License-Identifier: Apache-2.0
# The one entry to the Lean work of tools/lean (#1697, #632, #2079, #2129).
#
#   build.sh lake <args>                lake in tools/lean, e.g. `build.sh lake build RoundUp` or `build.sh lake env lean <file>`
#   build.sh charon <args>              .aeneas/charon (or $AENEAS_DIR/charon) in the current directory
#   build.sh aeneas <args>              .aeneas/aeneas (or $AENEAS_DIR/aeneas) in the current directory
#   build.sh lint [opts] <Target...>    fast static Lean 4.36 lint + hygiene checks (+ single-target check when Layer 1 is seeded)
#   build.sh check [opts] <Target...>   fast single-target Lean 4.36 check using the read-only shared Layer 1 store
#   build.sh seed-layer1 [opts]         one-time local Layer 1 store seeder ($FRAKTOR_LEAN_LAYER1_STORE or $HOME/.cache/lean/layer1)
#   build.sh run <command> <args>       any other Lean command, e.g. `build.sh run bash product/RestartHistory/extract.sh`
#   build.sh holds-lock                 exits 0 when this process already holds the Lean lock or runs on GitHub Actions, else 1
#
# Every entry takes one lock for the whole machine first ($FRAKTOR_LEAN_LOCK_FILE, default
# $HOME/.cache/lean/lean.lock), so one Lean run (regeneration with Charon and Aeneas, or lake)
# runs at a time on the Mac: a second run waits for the first. Concurrent Lean runs took the Mac
# down on 2026-12-07. Locking, process-group isolation, pre-spawn signal forwarding
# (SIGINT/SIGTERM/SIGHUP), grace-period SIGKILL escalation ($FRAKTOR_LEAN_CANCEL_SECONDS, default
# 30), and bounded exponential backoff polling live in `tools/xtask` (`xtask lean-lock`, #2079).
# A script started under the lock that calls build.sh again does not wait for itself
# (FRAKTOR_LEAN_LOCK_HELD). GitHub Actions takes no lock. LEAN_NUM_THREADS defaults to 4.
set -euo pipefail
unset CDPATH

lean_dir="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd -P)"
repo_root="$(cd "$lean_dir/../.." && pwd -P)"
self="$lean_dir/scripts/build.sh"
default_home="${HOME:-}"
while [[ "$default_home" == */ ]]; do
  default_home="${default_home%/}"
done
lock_file="${FRAKTOR_LEAN_LOCK_FILE:-$default_home/.cache/lean/lean.lock}"
export LEAN_NUM_THREADS="${LEAN_NUM_THREADS:-4}"

usage() {
  sed -n '3,12p' "$self" | sed 's/^# \{0,1\}//' >&2
  exit 2
}

holds_lock() {
  [ "${GITHUB_ACTIONS:-}" = true ] || [ "${FRAKTOR_LEAN_LOCK_HELD:-}" = "$lock_file" ]
}

xtask_bin=""
cargo_pid=""

cancel_xtask_build() {
  local sig="$1" code="$2"
  trap - INT TERM HUP
  if [ -n "$cargo_pid" ]; then
    kill -"$sig" "$cargo_pid" 2>/dev/null || true
    wait "$cargo_pid" 2>/dev/null || true
  fi
  exit "$code"
}

resolve_xtask() {
  if [ -n "${FRAKTOR_LEAN_XTASK_BIN:-}" ]; then
    if [ ! -x "$FRAKTOR_LEAN_XTASK_BIN" ]; then
      echo "build.sh: FRAKTOR_LEAN_XTASK_BIN is not executable: $FRAKTOR_LEAN_XTASK_BIN" >&2
      exit 2
    fi
    xtask_bin="$FRAKTOR_LEAN_XTASK_BIN"
    return 0
  fi
  local manifest target_dir host_target
  manifest="$repo_root/tools/xtask/Cargo.toml"
  if [ ! -f "$manifest" ]; then
    echo "build.sh: cannot find $manifest; set FRAKTOR_LEAN_XTASK_BIN to an xtask binary" >&2
    exit 2
  fi
  target_dir="${CARGO_TARGET_DIR:-$repo_root/tools/xtask/target}"
  host_target="$(rustc -vV | sed -n 's/^host: //p')"
  if [ -z "$host_target" ]; then
    echo "build.sh: failed to determine rustc host target" >&2
    exit 2
  fi
  xtask_bin="$target_dir/$host_target/debug/xtask"
  trap 'cancel_xtask_build INT 130' INT
  trap 'cancel_xtask_build TERM 143' TERM
  trap 'cancel_xtask_build HUP 129' HUP
  local build_status=0
  env -u CARGO_BUILD_TARGET cargo build --quiet --locked --manifest-path "$manifest" \
    --target-dir "$target_dir" --target "$host_target" -p xtask --bin xtask >&2 &
  cargo_pid=$!
  wait "$cargo_pid" || build_status=$?
  cargo_pid=""
  trap - INT TERM HUP
  [ "$build_status" -eq 0 ] || exit "$build_status"
}

[ $# -ge 1 ] || usage
command="$1"
case "$command" in
  lake | charon | aeneas | seed-layer1) ;;
  lint | check | run) [ $# -ge 2 ] || usage ;;
  holds-lock) holds_lock && exit 0 || exit 1 ;;
  *) usage ;;
esac

case "${FRAKTOR_LEAN_CANCEL_SECONDS:-30}" in
  '' | *[!0-9]*)
    echo "build.sh: FRAKTOR_LEAN_CANCEL_SECONDS must be a whole number of seconds, not '${FRAKTOR_LEAN_CANCEL_SECONDS}'" >&2
    exit 2
    ;;
esac

if ! holds_lock; then
  resolve_xtask
  exec "$xtask_bin" lean-lock run -- "$self" "$@"
fi

shift
case "$command" in
  lake)
    cd "$lean_dir"
    # lakefile.lean declares its lean_libs from targets/*.json (#2426), but Lake reuses the
    # elaborated lakefile until lakefile.lean itself changes. When the target files change,
    # `lake -R env true` reloads the configuration of tools/lean itself, and the checksum is saved
    # only after it succeeds; the requested command then runs unchanged on the fresh configuration.
    targets_sum="$({ ls targets; cat targets/*.json; } 2>/dev/null | cksum)"
    if [ "$(cat .lake/targets.cksum 2>/dev/null)" != "$targets_sum" ]; then
      lake -R env true
      mkdir -p .lake
      printf '%s\n' "$targets_sum" > .lake/targets.cksum
    fi
    exec lake "$@"
    ;;
  charon | aeneas)
    exec "${AENEAS_DIR:-$lean_dir/.aeneas}/$command" "$@"
    ;;
  lint)
    resolve_xtask
    exec "$xtask_bin" lean-lint --root "$repo_root" "$@"
    ;;
  check)
    resolve_xtask
    exec "$xtask_bin" lean-check --root "$repo_root" "$@"
    ;;
  seed-layer1)
    resolve_xtask
    exec "$xtask_bin" lean-seed-layer1 --root "$repo_root" "$@"
    ;;
  run)
    exec "$@"
    ;;
esac
