#!/usr/bin/env bash
# Builds the ledger-domain proofs and fails on `sorry` or on an axiom beyond
# Lean's standard three. It runs lake build under the machine-wide Lean lock.
set -euo pipefail
here="$(cd "$(dirname "$0")" && pwd)"
# This script runs under the machine-wide Lean lock of scripts/build.sh (#1697, #632).
"$here/../scripts/build.sh" holds-lock || exec "$here/../scripts/build.sh" run bash "$here/check.sh" "$@"
log="$(mktemp)"
trap 'rm -f "$log"' EXIT
cd "$here/.."
lake build LedgerDomain 2>&1 | tee "$log" | tail -1
if grep -n "declaration uses .sorry." "$log"; then exit 1; fi
axioms="$(lake env lean ledger-domain/LedgerDomain/Axioms.lean)"
echo "$axioms"
python3 - "$axioms" <<'PY'
import sys
from pathlib import Path

sys.path.insert(0, str(Path("..").resolve() / "scripts"))
import lean_verify_ci

errors = lean_verify_ci.check_axioms_output(sys.argv[1])
if errors:
    sys.stderr.write("axiom check failed: " + "; ".join(errors) + "\n")
    sys.exit(1)
PY
