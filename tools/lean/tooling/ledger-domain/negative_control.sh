#!/usr/bin/env bash
# Breaks one rule of tools/ledger-domain at a time and shows that the Lean
# proofs and the differential test against the Python tools both reject it.
# Each mutant is a copy of the crate; the committed Lean is restored on exit.
# It runs Charon, Aeneas, cargo and lake build, under the machine-wide Lean lock:
#
#   tools/lean/tooling/ledger-domain/negative_control.sh            # every mutant
#   tools/lean/tooling/ledger-domain/negative_control.sh mixed-passing
set -euo pipefail
here="$(cd "$(dirname "$0")" && pwd)"
lean_root="$here"
until [ -f "$lean_root/lakefile.lean" ] || [ "$lean_root" = / ]; do lean_root="$(dirname "$lean_root")"; done
# This script runs under the machine-wide Lean lock of scripts/build.sh (#1697, #632).
"$lean_root/scripts/build.sh" holds-lock || exec "$lean_root/scripts/build.sh" run bash "$here/negative_control.sh" "$@"
root="$(cd "$lean_root/../.." && pwd)"
proofs="${here#"$lean_root"/}/LedgerDomain"
aeneas_dir="${AENEAS_DIR:-$lean_root/.aeneas}"
work="$(mktemp -d)"
cp "$here/LedgerDomain/Types.lean" "$here/LedgerDomain/Funs.lean" "$work/"
restore() {
  cp "$work/Types.lean" "$work/Funs.lean" "$here/LedgerDomain/"
  [ -n "${KEEP_WORK:-}" ] && echo "kept $work" >&2 || rm -rf "$work"
}
trap restore EXIT

# name|file under src/domain|the line as it is (a sed pattern)|the broken line
mutants=(
  "mixed-passing|rollup_problems.rs|Some((_, ported, passing)) => ported != passing,|Some((_, ported, passing)) => false,"
  "not-built-excluded|rollup_problems.rs|p.excluded_on_not_built_node = cases.excluded.is_truthy();|p.excluded_on_not_built_node = false;"
  "green-carried|count_problems.rs|below_carried:\\( *\\)ported < (carried_cases as i64),|below_carried:\\1false,"
  "goal-lineage|goal_tally.rs|let pending = if done \\&\\& lineage_ok|let pending = if done"
  "done-ignored|rollup_problems.rs|\\&\\& node.ignored_green_tests() == 0||"
  "done-counts|rollup_problems.rs|\\&\\& CountProblems::green_counts_clean(node)||"
)

start=crate::domain::rollup_problems::is_done
start+=,crate::domain::rollup_problems::RollupProblems::of,crate::domain::count_problems::CountProblems::of
start+=,crate::domain::count_problems::CountProblems::green_counts_clean
start+=,crate::domain::goal_tally::GoalTally::start,crate::domain::goal_tally::GoalTally::add
start+=,crate::domain::goal_tally::GoalTally::is_complete

failures=0
for entry in "${mutants[@]}"; do
  IFS='|' read -r name file from to <<<"$entry"
  if [ $# -gt 0 ] && [ "$1" != "$name" ]; then continue; fi
  crate="$work/$name/ledger-domain"
  mkdir -p "$work/$name"
  cp -R "$root/tools/ledger-domain" "$crate"
  rm -rf "$crate/target"
  before="$(cat "$crate/src/domain/$file")"
  sed -i.orig "s|$from|$to|" "$crate/src/domain/$file"
  if [ "$before" = "$(cat "$crate/src/domain/$file")" ]; then
    echo "$name: the mutation did not apply to src/domain/$file" >&2
    exit 2
  fi
  # The module name Aeneas writes comes from the .llbc file name.
  (cd "$crate" && PATH="$aeneas_dir:$PATH" "$aeneas_dir/charon" cargo --preset=aeneas --start-from="$start" \
    --rustc-arg=--cap-lints=warn --dest-file "$work/$name/LedgerDomain.llbc" -- --lib) >/dev/null 2>&1
  "$aeneas_dir/aeneas" -backend lean -no-progress-bar -all-computable -loops-to-rec -split-files \
    -dest "$work/$name/gen" "$work/$name/LedgerDomain.llbc" >/dev/null
  cp "$work/$name/gen/Types.lean" "$work/$name/gen/Funs.lean" "$here/LedgerDomain/"
  (cd "$lean_root" && lake build LedgerDomain >"$work/$name/lake.log" 2>&1) || true
  # Only an error inside a proof counts: a mutant that breaks the generated
  # Lean itself would say nothing about the proofs.
  broken="$(grep -o "error: $proofs/[A-Za-z]*\.lean:[0-9]*" "$work/$name/lake.log" \
    | grep -v '/\(Funs\|Types\)\.lean' | sed "s|^error: $proofs/||" | sort -u | paste -sd, - || true)"
  if grep -q "error: $proofs/\(Funs\|Types\)\.lean" "$work/$name/lake.log"; then
    lean="inconclusive (the generated Lean does not build)"
    failures=$((failures + 1))
  elif [ -n "$broken" ]; then
    lean="rejected at $broken"
  else
    lean="accepted"
    failures=$((failures + 1))
  fi
  cargo build --quiet --release --manifest-path "$crate/Cargo.toml"
  (cd "$root" && uv run -q --with pyyaml python3 tools/ledger-domain/differential.py --seed 1 --count 4000 \
    --binary "$crate/target/release/ledger-domain-verdicts" >"$work/$name/diff.log" 2>&1) || true
  # Only a verdict that differs from Python counts, not a problem code no node reached.
  if grep -q "^differs on:" "$work/$name/diff.log"; then
    diff="rejected"
  else
    diff="accepted"
    failures=$((failures + 1))
  fi
  echo "$name: lean $lean, differential $diff"
done
exit $((failures > 0))
