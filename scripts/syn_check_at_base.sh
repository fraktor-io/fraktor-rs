#!/usr/bin/env bash
# Runs the syn-check of the base commit on the crates of the checkout (#1044).
#
# A change that edits the checker and the crates together is judged by the
# checker it started from, so loosening a rule or bringing back suppression
# in the same change does not let the crates through. A loosened checker
# reaches the crates only after it has landed on its own.
#
# usage: scripts/syn_check_at_base.sh <base-commit>
set -euo pipefail

base="${1:?usage: syn_check_at_base.sh <base-commit>}"
if ! git cat-file -e "${base}^{commit}" 2>/dev/null; then
  git fetch --no-tags --depth=1 origin "$base"
fi
base_sha=$(git rev-parse "${base}^{commit}")

work="${RUNNER_TEMP:-${TMPDIR:-/tmp}}/syn-check-base-$base_sha"
if [[ ! -d "$work" ]]; then
  git worktree add --detach "$work" "$base_sha" >/dev/null
fi
manifest="$work/tools/syn-check/Cargo.toml"
if [[ ! -f "$manifest" ]]; then
  echo "::error::The base commit $base_sha has no tools/syn-check." >&2
  exit 1
fi

echo "syn-check of the base commit $base_sha on the crates of $(git rev-parse HEAD)"
cargo build --quiet --release --locked --manifest-path "$manifest"
checker="$work/tools/syn-check/target/release/syn-check"

status=0
for dir in crates/*/ examples; do
  [[ -d "$dir" ]] || continue
  "$checker" --format text "${dir%/}" || status=1
done
exit "$status"
