#!/usr/bin/env bash
# SPDX-License-Identifier: Apache-2.0
# Runs the quint-spec-bounds of the base commit on the specs of the checkout (#2222).
#
# A change that edits the check and a spec together is judged by the check it
# started from, so a raised ceiling reaches the specs only after it has landed
# on its own.
#
# usage: scripts/quint_spec_bounds_at_base.sh <base-commit>
set -euo pipefail

base=$(git rev-parse --verify "${1:?usage: quint_spec_bounds_at_base.sh <base-commit>}^{commit}")
# The check of the base reads only the specs and the list. When both equal those of the base, it
# would compare the base with itself, whatever else the change edits.
if git diff --quiet "$base" HEAD -- '*.qnt' quint-verify/oversized-specs.lock; then
  echo "quint-spec-bounds of the base commit: no spec or list changed"
  exit 0
fi

work=$(mktemp -d "${RUNNER_TEMP:-${TMPDIR:-/tmp}}/quint-spec-bounds-base.XXXXXX")
trap 'rm -rf "$work"' EXIT
git archive "$base" -- tools rust-toolchain.toml | tar -x -C "$work"
echo "quint-spec-bounds of the base commit $base on the specs of $(git rev-parse HEAD)"
(cd "$work" && cargo build --quiet --locked --manifest-path tools/xtask/Cargo.toml --target-dir target \
  --bin quint-spec-bounds)
# The check of the change already wrote the annotation and the summary.
env -u GITHUB_ACTIONS -u GITHUB_STEP_SUMMARY "$work/target/debug/quint-spec-bounds" --base "$base"
