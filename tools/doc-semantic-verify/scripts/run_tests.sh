#!/usr/bin/env bash
# SPDX-License-Identifier: Apache-2.0
set -euo pipefail

REPO_ROOT="$(cd "$(dirname "${BASH_SOURCE[0]}")/../../.." && pwd)"
cd "$REPO_ROOT"

if [[ "${FRAKTOR_REQUIRE_LEAN_KERNEL:-0}" == "1" ]] || command -v lake >/dev/null 2>&1; then
  if ! command -v lake >/dev/null 2>&1; then
    echo "ERROR: FRAKTOR_REQUIRE_LEAN_KERNEL=1 requires lake on PATH" >&2
    exit 1
  fi
  has_lean_ticket=0
  if [[ -n "${HEAVY_QUEUE_HELD:-}" && -f "${HEAVY_QUEUE_HELD}" && -f "${HEAVY_QUEUE_HELD}.started" ]]; then
    if grep -qE '"kind": "lean"|"exclusive": true' "${HEAVY_QUEUE_HELD}"; then
      has_lean_ticket=1
    fi
  fi
  if [[ "${CI:-}" == "true" || "${GITHUB_ACTIONS:-}" == "true" || "${has_lean_ticket}" == "1" ]]; then
    (cd tools/doc-semantic-verify/lean && lake build)
  elif command -v heavy-queue >/dev/null 2>&1; then
    (cd tools/doc-semantic-verify/lean && heavy-queue run --kind lean -- lake build)
  else
    (cd tools/doc-semantic-verify/lean && lake build)
  fi
  uv run --with pyyaml python3 tools/doc-semantic-verify/scripts/check_lean_proofs.py
else
  echo "doc-semantic-verify: lake not found on PATH; running check_lean_proofs.py --skip-axioms (set FRAKTOR_REQUIRE_LEAN_KERNEL=1 to fail closed)" >&2
  uv run --with pyyaml python3 tools/doc-semantic-verify/scripts/check_lean_proofs.py --skip-axioms
fi

uv run --with pyyaml python3 tools/doc-semantic-verify/tests/fingerprint_gate_test.py
uv run --with pyyaml python3 tools/doc-semantic-verify/tests/lean_kernel_test.py
