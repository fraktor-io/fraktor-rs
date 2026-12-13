#!/usr/bin/env python3
"""Evidence for ledger cases outside the main test file (issue #225), for verify_green.

Moved out of verify_green.py, to keep that file within its size limit.
Runs `cargo test --list` and `--exact` for each listed case, in the test run of the
crate that contains the case's file (ledger_test_runs); nothing here writes the ledger.
"""

import re
import subprocess
from pathlib import Path


def check(targets: list[dict]) -> tuple[bool, bool, str]:
    """Run the --exact evidence for cases outside the main test file.

    Each case runs where the tests of its own crate run
    (ledger_test_runs.TEST_RUNS), which need not be the crate under check.
    Returns (ok, ledger_rejected, detail). A case no run reaches, a test
    that is not listed, is listed under a different module, or is listed
    more than once is a ledger mismatch (ledger_rejected). A listed test
    that does not pass exactly once is an ordinary failure.
    """
    try:
        import ledger_case_targets
    except ImportError:
        return True, False, ""
    by_run = {}
    for target in targets:
        full, errors = ledger_case_targets.full_names_for_outside(target, Path.cwd())
        if errors:
            return False, True, "; ".join(errors)
        for run, name in full:
            by_run.setdefault(run, []).append(name)
    for run, names in by_run.items():
        ok, rejected, detail = _check_run(run, names)
        if not ok:
            return ok, rejected, detail
    return True, False, ""


def _check_run(run, names: list[str]) -> tuple[bool, bool, str]:
    """List the run's tests, then run each name exactly once."""
    try:
        proc = subprocess.run(run.cargo_test("--", "--list"), capture_output=True, text=True, timeout=540)
    except Exception as error:  # noqa: BLE001
        return False, False, f"cargo --list failed: {error}"
    if proc.returncode != 0:
        return False, False, "cargo --list failed: " + (proc.stdout + proc.stderr)[-800:]
    listed = []
    for line in (proc.stdout + proc.stderr).splitlines():
        entry = line.strip()
        if entry.endswith(": test"):
            listed.append(entry[: -len(": test")])
    for name in names:
        matches = [entry for entry in listed if entry.split("::") == name.split("::")]
        if len(matches) != 1:
            return (
                False,
                True,
                (f"{name}: expected exactly one --list entry with that fully qualified name, found {len(matches)}"),
            )
    for name in names:
        try:
            proc = subprocess.run(run.cargo_test(name, "--", "--exact"), capture_output=True, text=True, timeout=540)
        except Exception as error:  # noqa: BLE001
            return False, False, f"cargo --exact failed for {name}: {error}"
        out = proc.stdout + proc.stderr
        results = re.findall(
            r"^test result: (ok|FAILED)\. (\d+) passed; (\d+) failed; "
            r"(\d+) ignored;",
            out,
            re.MULTILINE,
        )
        if (
            proc.returncode != 0
            or not results
            or any(
                status != "ok" or int(passed) != 1 or int(failed) != 0 or int(ignored) != 0
                for status, passed, failed, ignored in results
            )
            or len(results) != 1
        ):
            return False, False, (f"{name}: --exact did not report exactly one passed test: {out[-300:]}")
    return True, False, ""
