#!/usr/bin/env bash
# SPDX-License-Identifier: Apache-2.0
set -euo pipefail

REPO_ROOT="$(cd "$(dirname "${BASH_SOURCE[0]}")/../../.." && pwd)"
cd "$REPO_ROOT"

if [[ "${FRAKTOR_REQUIRE_LEAN_KERNEL:-0}" == "1" ]] || { [[ "${GITHUB_ACTIONS:-}" == "true" ]] && command -v lake >/dev/null 2>&1; }; then
  if ! command -v lake >/dev/null 2>&1; then
    echo "ERROR: FRAKTOR_REQUIRE_LEAN_KERNEL=1 requires lake on PATH" >&2
    exit 1
  fi
  (cd tools/doc-semantic-verify/lean && lake build)
  uv run --with pyyaml python3 tools/doc-semantic-verify/scripts/check_lean_proofs.py
else
  echo "doc-semantic-verify: skipping local lake build (set FRAKTOR_REQUIRE_LEAN_KERNEL=1 to run the Lean kernel build locally); running check_lean_proofs.py --skip-axioms" >&2
  uv run --with pyyaml python3 tools/doc-semantic-verify/scripts/check_lean_proofs.py --skip-axioms
fi

uv run --with pyyaml python3 tools/doc-semantic-verify/tests/fingerprint_gate_test.py
uv run --with pyyaml python3 tools/doc-semantic-verify/tests/lean_kernel_test.py
