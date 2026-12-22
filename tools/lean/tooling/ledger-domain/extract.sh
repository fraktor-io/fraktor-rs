#!/usr/bin/env bash
# Regenerates LedgerDomain/Types.lean and LedgerDomain/Funs.lean from
# tools/ledger-domain with Charon and Aeneas, with the flags lean-verify.yml
# uses. AENEAS_DIR holds the charon and aeneas binaries of the Aeneas release
# lean-verify.yml pins (default: tools/lean/.aeneas).
set -euo pipefail
here="$(cd "$(dirname "$0")" && pwd)"
lean_root="$here"
until [ -f "$lean_root/lakefile.lean" ] || [ "$lean_root" = / ]; do lean_root="$(dirname "$lean_root")"; done
# This script runs under the machine-wide Lean lock of scripts/build.sh (#1697, #632).
"$lean_root/scripts/build.sh" holds-lock || exec "$lean_root/scripts/build.sh" run bash "$here/extract.sh" "$@"
aeneas_dir="${AENEAS_DIR:-$lean_root/.aeneas}"
out="$(mktemp -d)"
trap 'rm -rf "$out"' EXIT
start=crate::domain::rollup_problems::is_done
start+=,crate::domain::rollup_problems::RollupProblems::of
start+=,crate::domain::count_problems::CountProblems::of
start+=,crate::domain::count_problems::CountProblems::green_counts_clean
start+=,crate::domain::goal_tally::GoalTally::start
start+=,crate::domain::goal_tally::GoalTally::add
start+=,crate::domain::goal_tally::GoalTally::is_complete
(cd "$lean_root/../ledger-domain" && PATH="$aeneas_dir:$PATH" "$aeneas_dir/charon" cargo --preset=aeneas \
  --start-from="$start" --rustc-arg=--cap-lints=warn --dest-file "$out/LedgerDomain.llbc" -- --lib)
"$aeneas_dir/aeneas" -backend lean -no-progress-bar -all-computable -loops-to-rec -split-files \
  -dest "$out/gen" "$out/LedgerDomain.llbc"
cp "$out/gen/Types.lean" "$out/gen/Funs.lean" "$here/LedgerDomain/"
