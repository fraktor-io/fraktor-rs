#!/usr/bin/env bash
# SPDX-License-Identifier: Apache-2.0
set -euo pipefail

REPO_ROOT="$(cd "$(dirname "${BASH_SOURCE[0]}")/../../.." && pwd)"
cd "$REPO_ROOT"

uv run --with pyyaml python3 tools/doc-semantic-verify/tests/fingerprint_gate_test.py
uv run --with pyyaml python3 tools/doc-semantic-verify/tests/lean_kernel_test.py
