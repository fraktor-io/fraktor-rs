#!/bin/bash
# SPDX-License-Identifier: Apache-2.0
# Regenerate the PublicApiCoverage model using the same target entry as Lean Verify.
set -eu
lean_dir=$(cd "$(dirname "$0")/.." && pwd)
repo_root=$(cd "$lean_dir/../.." && pwd)
exec "$lean_dir/scripts/build.sh" run env -u CARGO_TARGET_DIR python3 "$repo_root/scripts/lean_verify_ci.py" \
  --root "${REPO_ROOT:-$repo_root}" extract --targets-json '["PublicApiCoverage"]' \
  --out-dir "${OUT:-$lean_dir/PublicApiCoverage/.extract}" --aeneas-dir "${AENEAS_DIR:-$lean_dir/.aeneas}"
