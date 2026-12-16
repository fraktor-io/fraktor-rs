#!/bin/bash
# Translate the whole crate fraktor-actor-kernel-domain (--lib) to $OUT/{Types,Funs,...}.lean with
# Charon and Aeneas, as lean-verify.yml does. The tools come from tools/lean/.aeneas, or from AENEAS_DIR.
set -eu
LEAN=$(cd "$(dirname "$0")/.." && pwd)
# This script runs under the machine-wide Lean lock of scripts/build.sh (#1697, #632).
"$LEAN/scripts/build.sh" holds-lock || exec "$LEAN/scripts/build.sh" run bash "$LEAN/RestartHistory/extract.sh" "$@"
AENEAS_DIR=$(cd "${AENEAS_DIR:-$LEAN/.aeneas}" && pwd)
OUT=${OUT:-$LEAN/RestartHistory/.extract}
rm -rf "$OUT" && mkdir -p "$OUT"
OUT=$(cd "$OUT" && pwd)
unset CARGO_TARGET_DIR
cd "$LEAN/../../crates/fraktor-actor-kernel-domain"
"$AENEAS_DIR/charon" cargo --preset=aeneas \
  --rustc-arg=--cap-lints=warn --dest-file "$OUT/RestartHistory.llbc" -- --lib \
  > "$OUT/charon.log" 2>&1 || { cat "$OUT/charon.log"; exit 1; }
"$AENEAS_DIR/aeneas" -backend lean -no-progress-bar -split-files -dest "$OUT" "$OUT/RestartHistory.llbc" \
  > "$OUT/aeneas.log" 2>&1 || { cat "$OUT/aeneas.log"; exit 1; }
ls "$OUT"
