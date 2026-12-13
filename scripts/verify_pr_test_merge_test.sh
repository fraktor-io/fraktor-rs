#!/usr/bin/env bash
# SPDX-License-Identifier: Apache-2.0
set -euo pipefail

script_dir=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
scratch=$(mktemp -d)
trap 'rm -rf "$scratch"' EXIT
origin="$scratch/origin"
git init --quiet --initial-branch=main "$origin"
git -C "$origin" config user.name 'Test Merge'
git -C "$origin" config user.email 'test-merge@example.invalid'
tree=$(git -C "$origin" mktree </dev/null)

commit() {
  git -C "$origin" commit-tree "$tree" "$@"
}

event_base=$(commit -m 'Main at PR event')
merge_base=$(commit -m 'Main at test merge' -p "$event_base")
advanced_base=$(commit -m 'Main after test merge' -p "$merge_base")
pr_head=$(commit -m 'PR head' -p "$event_base")
other_head=$(commit -m 'Other PR head' -p "$pr_head")
other_base=$(commit -m 'Other base branch' -p "$event_base")
test_merge=$(commit -m 'Test merge' -p "$merge_base" -p "$pr_head")

verify_case() (
  label=$1
  checkout_sha=$2
  expected=$3
  run_sha=${4:-$checkout_sha}
  git -C "$origin" update-ref refs/heads/test-merge "$checkout_sha"
  git clone --quiet --depth=1 --branch test-merge "file://$origin" "$scratch/$label"
  cd "$scratch/$label"
  actual=accepted
  output=$(bash "$script_dir/verify_pr_test_merge.sh" "$run_sha" main "$event_base" "$pr_head" 2>&1) || actual=rejected
  if [[ "$actual" != "$expected" ]]; then
    printf '%s: expected %s, got %s\n%s\n' "$label" "$expected" "$actual" "$output" >&2
    exit 1
  fi
  printf '%s: %s (%s)\n' "$label" "$actual" "$checkout_sha"
)

git -C "$origin" update-ref refs/heads/main "$merge_base"
verify_case stale-event-base "$test_merge" accepted
git -C "$origin" update-ref refs/heads/main "$advanced_base"
verify_case main-advanced-after-test-merge "$test_merge" accepted

verify_case wrong-checkout "$test_merge" rejected "$pr_head"
verify_case wrong-head "$(commit -m 'Wrong head' -p "$merge_base" -p "$other_head")" rejected
verify_case reversed-parents "$(commit -m 'Reversed parents' -p "$pr_head" -p "$merge_base")" rejected
verify_case off-base-history "$(commit -m 'Wrong base' -p "$other_base" -p "$pr_head")" rejected
verify_case single-parent "$pr_head" rejected
verify_case three-parents "$(commit -m 'Three parents' -p "$merge_base" -p "$pr_head" -p "$other_head")" rejected

git -C "$origin" update-ref -d refs/heads/main
verify_case base-history-unavailable "$test_merge" rejected
