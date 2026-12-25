"""Regenerates crates/actor/bundle/tests/actor_system_close_traces.json (#849).

Spec: crates/actor/bundle/specs/interface/actor_system_close_contract.qnt, runs
closeDrivesToTheEndTest and closeTimesOutTest, with seed 0x849 and the quint
pinned in package-lock.json. The fixture maps each run to the `log` of each
of its states, which its replay in
crates/actor/bundle/tests/actor_system_close_replay_test.rs reads.

    python3 scripts/actor_system_close_traces.py          # rewrite the fixtures
    python3 scripts/actor_system_close_traces.py --check  # fail if one differs

A mutant is a copy of the spec with one change. Its runs go to
actor_system_close_<mutant>_traces.json, for the negative controls of the
replay; they fail their own `expect`, and their states are written all the
same.
"""

from __future__ import annotations

import json
import subprocess
import sys
import tempfile
from pathlib import Path

ROOT = Path(__file__).resolve().parent.parent
SPEC = "crates/actor/bundle/specs/interface/actor_system_close_contract.qnt"
FIXTURE = ROOT / "crates/actor/bundle/tests/actor_system_close_traces.json"
SEED = "0x849"
RUNS = ("closeDrivesToTheEndTest", "closeTimesOutTest")
MUTANTS = {
    # The wait only waits: nothing runs the hook's answer (before #849).
    "does_not_drive": ("pure val drives = true", "pure val drives = false"),
    # The wait has no limit.
    "never_times_out": ("} else if (elapsed >= limit) all {", "} else if (false) all {"),
}


def generate(source: str | None = None) -> str:
    """The fixture of the runs; `source`, when given, replaces the spec's text."""
    with tempfile.TemporaryDirectory() as out:
        spec = SPEC
        if source is not None:
            spec = str(Path(out, Path(SPEC).name))
            Path(spec).write_text(source)
        subprocess.run(
            [
                str(ROOT / "node_modules/.bin/quint"),
                "test",
                f"--seed={SEED}",
                f"--out-itf={out}/{{test}}.itf.json",
                spec,
            ],
            cwd=ROOT,
            check=source is None,
            stdout=subprocess.DEVNULL,
            stderr=subprocess.DEVNULL if source is not None else None,
        )
        traces = {}
        for run in RUNS:
            states = json.loads(Path(out, f"{run}.itf.json").read_text())["states"]
            traces[run] = [{"log": state["log"]} for state in states]
    lines = [f"{json.dumps(run)}:{json.dumps(states, separators=(',', ':'))}" for run, states in traces.items()]
    return "{\n" + ",\n".join(lines) + "\n}\n"


def main() -> int:
    args = sys.argv[1:]
    if args not in ([], ["--check"]):
        print("usage: python3 scripts/actor_system_close_traces.py [--check]", file=sys.stderr)
        return 2
    outputs = {FIXTURE: generate()}
    source = (ROOT / SPEC).read_text()
    for mutant, (before, after) in MUTANTS.items():
        if source.count(before) != 1:
            print(f"mutant {mutant} must match {SPEC} exactly once", file=sys.stderr)
            return 1
        outputs[FIXTURE.with_name(f"actor_system_close_{mutant}_traces.json")] = generate(
            source.replace(before, after, 1)
        )
    for fixture, generated in outputs.items():
        if args:
            if not fixture.exists() or fixture.read_text() != generated:
                print(
                    f"{fixture.relative_to(ROOT)} differs from {SPEC}; rerun scripts/actor_system_close_traces.py",
                    file=sys.stderr,
                )
                return 1
        else:
            fixture.write_text(generated)
    return 0


if __name__ == "__main__":
    sys.exit(main())
