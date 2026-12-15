#!/bin/bash
# Translate ReceiveTimeoutState in fraktor-actor-kernel-domain to $OUT/{Types,Funs,...}.lean with
# Charon and Aeneas (#1704). The tools come from tools/lean/.aeneas, or from AENEAS_DIR.
set -eu
LEAN=$(cd "$(dirname "$0")/.." && pwd)
# This script runs under the machine-wide Lean lock of scripts/build.sh (#1697, #632).
"$LEAN/scripts/build.sh" holds-lock || exec "$LEAN/scripts/build.sh" run bash "$LEAN/ReceiveTimeout/extract.sh" "$@"
AENEAS_DIR=$(cd "${AENEAS_DIR:-$LEAN/.aeneas}" && pwd)
OUT=${OUT:-$LEAN/ReceiveTimeout/.extract}
rm -rf "$OUT" && mkdir -p "$OUT"
OUT=$(cd "$OUT" && pwd)
CRATE_DIR=$(cd "${CRATE_DIR:-$LEAN/../../crates/fraktor-actor-kernel-domain}" && pwd)
START="crate::receive_timeout::receive_timeout_state::ReceiveTimeoutState::new"
START="$START,crate::receive_timeout::receive_timeout_state::ReceiveTimeoutState::setting"
START="$START,crate::receive_timeout::receive_timeout_state::ReceiveTimeoutState::version"
START="$START,crate::receive_timeout::receive_timeout_state::ReceiveTimeoutState::scheduled"
START="$START,crate::receive_timeout::receive_timeout_state::ReceiveTimeoutState::set_receive_timeout"
START="$START,crate::receive_timeout::receive_timeout_state::ReceiveTimeoutState::cancel_task"
START="$START,crate::receive_timeout::receive_timeout_state::ReceiveTimeoutState::clear_scheduled"
START="$START,crate::receive_timeout::receive_timeout_state::ReceiveTimeoutState::needs_schedule"
START="$START,crate::receive_timeout::receive_timeout_state::ReceiveTimeoutState::check"
START="$START,crate::receive_timeout::receive_timeout_state::ReceiveTimeoutState::check_zero_timeout"
START="$START,crate::receive_timeout::receive_timeout_state::ReceiveTimeoutState::move_deadline"
START="$START,crate::receive_timeout::receive_timeout_state::ReceiveTimeoutState::mark_fired"
unset CARGO_TARGET_DIR
cd "$CRATE_DIR"
"$AENEAS_DIR/charon" cargo --preset=aeneas --start-from="$START" \
  --rustc-arg=--cap-lints=warn --dest-file "$OUT/ReceiveTimeout.llbc" -- --lib \
  > "$OUT/charon.log" 2>&1 || { cat "$OUT/charon.log"; exit 1; }
"$AENEAS_DIR/aeneas" -backend lean -no-progress-bar -split-files -dest "$OUT" "$OUT/ReceiveTimeout.llbc" \
  > "$OUT/aeneas.log" 2>&1 || { cat "$OUT/aeneas.log"; exit 1; }
ls "$OUT"
