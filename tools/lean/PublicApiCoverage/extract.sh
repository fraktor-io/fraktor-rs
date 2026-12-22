#!/bin/bash
# SPDX-License-Identifier: Apache-2.0
# Regenerate the PublicApiCoverage model using the same target entry as Lean Verify.
set -eu
here=$(cd "$(dirname "$0")" && pwd)
lean_dir=$here
until [ -f "$lean_dir/lakefile.lean" ] || [ "$lean_dir" = / ]; do lean_dir=$(dirname "$lean_dir"); done
repo_root=$(cd "$lean_dir/../.." && pwd)
exec "$lean_dir/scripts/build.sh" run env -u CARGO_TARGET_DIR python3 "$repo_root/scripts/lean_verify_ci.py" \
  --root "${REPO_ROOT:-$repo_root}" extract --targets-json '["PublicApiCoverage"]' \
  --out-dir "${OUT:-$here/.extract}" --aeneas-dir "${AENEAS_DIR:-$lean_dir/.aeneas}"
