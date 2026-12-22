#!/bin/bash
# Translate the judge crate (tools/syn-check/judge) to .extract/Judge.lean with Charon and Aeneas.
# The tools come from tools/lean/.aeneas (the Aeneas release, as in lean-verify.yml), or from AENEAS_DIR.
set -eu
LEAN=$(cd "$(dirname "$0")" && pwd)
ROOT=$LEAN
until [ -f "$ROOT/lakefile.lean" ] || [ "$ROOT" = / ]; do ROOT=$(dirname "$ROOT"); done
# Charon and Aeneas run under the machine-wide Lean lock of scripts/build.sh (#1697, #632).
"$ROOT/scripts/build.sh" holds-lock || exec "$ROOT/scripts/build.sh" run bash "$LEAN/extract.sh" "$@"
JUDGE=$ROOT/../syn-check/judge
# Both paths are made absolute here, before the cd below.
AENEAS_DIR=$(cd "${AENEAS_DIR:-$ROOT/.aeneas}" && pwd)
export PATH=$AENEAS_DIR:$PATH
unset CARGO_TARGET_DIR
OUT=${OUT:-$LEAN/.extract}
rm -rf "$OUT" && mkdir -p "$OUT"
OUT=$(cd "$OUT" && pwd)
cd "$JUDGE"
charon cargo --preset aeneas --dest-file "$OUT/Judge.llbc" -- --lib > "$OUT/charon.log" 2>&1 || { cat "$OUT/charon.log"; exit 1; }
aeneas -backend lean -all-computable -loops-to-rec -dest "$OUT" "$OUT/Judge.llbc" > "$OUT/aeneas.log" 2>&1 || { cat "$OUT/aeneas.log"; exit 1; }
ls "$OUT"
