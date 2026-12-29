"""Regenerate the #710 replay fixture from specs/test_fsm_ref.qnt.

python3 scripts/test_fsm_ref_receive_traces.py
python3 scripts/test_fsm_ref_receive_traces.py --check
"""

import argparse
import json
import subprocess
import tempfile
from pathlib import Path

ROOT = Path(__file__).resolve().parent.parent
SPEC = ROOT / "crates/actor/kernel/specs/interface/test_fsm_ref_contract.qnt"
FIXTURE = ROOT / "crates/actor-testkit/bundle/tests/test_fsm_ref_receive_traces.json"
RUN = "setStateIsVisibleBeforeCallerResumesTest"


def pair(state: dict, name: str, data: str) -> list[int]:
    return [int(state[field]["#bigint"]) for field in (name, data)]


def generate(quint: str) -> str:
    with tempfile.TemporaryDirectory() as out:
        trace = Path(out) / "receive.itf.json"
        subprocess.run(
            [
                quint,
                "test",
                "--backend=typescript",
                "--main=test_fsm_ref",
                "--seed=0x2c6",
                f"--match=^{RUN}$",
                f"--out-itf={trace}",
                str(SPEC),
            ],
            cwd=ROOT,
            check=True,
        )
        initial, *writes = json.loads(trace.read_text(encoding="utf-8"))["states"]
    if (
        initial["lastAction"] != "init"
        or not writes
        or any(step["lastAction"] != "setState" or step["lastCall"] != "moved" for step in writes)
    ):
        raise ValueError(f"{RUN} must start with init and replay only successful setState calls")
    fixture = {
        "initial": pair(initial, "snapState", "snapData"),
        "writes": [
            {"write": pair(step, "state", "data"), "snapshot": pair(step, "snapState", "snapData")} for step in writes
        ],
    }
    return json.dumps(fixture, indent=2) + "\n"


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--check", action="store_true", help="verify the checked-in fixture")
    parser.add_argument("--quint", default=str(ROOT / "node_modules/.bin/quint"))
    args = parser.parse_args()
    fixture = generate(args.quint)
    if args.check:
        if FIXTURE.read_text(encoding="utf-8") != fixture:
            raise SystemExit(f"{FIXTURE.relative_to(ROOT)} differs from {RUN}")
    else:
        FIXTURE.write_text(fixture, encoding="utf-8")


if __name__ == "__main__":
    main()
