"""Regenerates crates/actor/bundle/tests/termination_callback_end_traces.json (#707, #836, #578).

Spec: crates/actor/bundle/specs/interface/termination_callback_end_contract.qnt, the runs in
RUNS (every run except the ones that show a defect) and the defect runs in
BUG_RUNS, which the replay must reject (the negative control), with seed 0x707 and
the quint pinned in package-lock.json. The fixture maps each run to its
states, keeping only the fields its replay in
crates/actor/bundle/tests/termination_callback_end_replay_test.rs reads.
Every field is a string, a boolean, a list of strings, or the report count
(an ITF integer), so the fixture stays plain JSON.

    python3 scripts/termination_callback_end_traces.py          # rewrite the fixture
    python3 scripts/termination_callback_end_traces.py --check  # fail if it differs
"""

from __future__ import annotations

import json
import subprocess
import sys
import tempfile
from pathlib import Path

ROOT = Path(__file__).resolve().parent.parent
SPEC = "crates/actor/bundle/specs/interface/termination_callback_end_contract.qnt"
FIXTURE = ROOT / "crates/actor/bundle/tests/termination_callback_end_traces.json"
SEED = "0x707"
FIELDS = ("input", "notified", "completed", "wakes", "registered", "ranCallbacks", "reports", "escaped")
RUNS = (
    "endFromACallbackTest",
    "endFromACallbackWithoutASiblingTest",
    "endOnTheNextDriveTest",
    "noEndTest",
    "terminateFromACallbackTest",
    "terminateFromACallbackWithoutASiblingTest",
    "terminateThenGoOnTest",
    "registerOnTerminationFailureReportedTest",
)
# The defects of #707 and #836: the end completes inside the callback. The
# defects of #578: the end drops a failing registerOnTermination callback
# without a report, or raises what it threw to the caller.
BUG_RUNS = (
    "bugEndsInsideTheCallbackTest",
    "bugTerminateEndsInsideTheCallbackTest",
    "bugRegisterOnTerminationFailureUnreportedTest",
    "bugRegisterOnTerminationFailureRethrownTest",
)


def generate() -> str:
    with tempfile.TemporaryDirectory() as out:
        subprocess.run(
            [
                str(ROOT / "node_modules/.bin/quint"),
                "test",
                f"--seed={SEED}",
                f"--out-itf={out}/{{test}}.itf.json",
                SPEC,
            ],
            cwd=ROOT,
            check=True,
            stdout=subprocess.DEVNULL,
        )
        traces = {}
        for run in RUNS + BUG_RUNS:
            states = json.loads(Path(out, f"{run}.itf.json").read_text())["states"]
            traces[run] = [{field: state[field] for field in FIELDS} for state in states]
    lines = [f"{json.dumps(run)}:{json.dumps(states, separators=(',', ':'))}" for run, states in traces.items()]
    return "{\n" + ",\n".join(lines) + "\n}\n"


def main() -> int:
    fixture = generate()
    if sys.argv[1:] == ["--check"]:
        if FIXTURE.read_text() != fixture:
            print(
                f"{FIXTURE.relative_to(ROOT)} differs from {SPEC}; rerun scripts/termination_callback_end_traces.py",
                file=sys.stderr,
            )
            return 1
        return 0
    if sys.argv[1:]:
        print("usage: python3 scripts/termination_callback_end_traces.py [--check]", file=sys.stderr)
        return 2
    FIXTURE.write_text(fixture)
    return 0


if __name__ == "__main__":
    sys.exit(main())
