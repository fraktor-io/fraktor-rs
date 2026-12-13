"""Regenerates tools/no-std-reentry-verify/tests/execution_permit_traces.json (#689).

Spec: crates/fraktor-actor/specs/execution_permit.qnt, every run, with seed
0x689 and the quint pinned in package-lock.json. The fixture maps each run to
its states, keeping only the fields its replay in
tools/no-std-reentry-verify/tests/execution_permit_mbt.rs reads, in ITF
encoding.

Each mutant is a copy of the spec with one edit, written without its
`.expect(...)` to `execution_permit_<mutant>_traces.json` for the runs it
names, so the replay can show that fraktor-actor rejects it.

    python3 scripts/execution_permit_traces.py          # rewrite the fixture
    python3 scripts/execution_permit_traces.py --check  # fail if it differs
"""

from __future__ import annotations

import json
import subprocess
import sys
import tempfile
from pathlib import Path

from quint_fixtures import Mutant, without_expects

ROOT = Path(__file__).resolve().parent.parent
SPEC = "crates/fraktor-actor/specs/execution_permit.qnt"
FIXTURE = ROOT / "tools/no-std-reentry-verify/tests/execution_permit_traces.json"
SEED = "0x689"
FIELDS = ("last", "lastThread", "lastSystem")
RUNS = (
    "sameThreadReentryIsReusedTest",
    "anotherThreadIsRefusedTest",
    "reentryThroughAnotherSystemTest",
    "unwindReturnsThePermitTest",
    "interleavedThreadsTest",
    "deadLettersFromAnotherThreadTest",
)
MUTANTS = (
    # The read of the dead letters goes through the permit, as before #430.
    Mutant(
        "dead_letters_borrow",
        (
            (
                "action readDeadLetters(t: int, s: int): bool = readDeadLettersWith(t, s, false)",
                "action readDeadLetters(t: int, s: int): bool = readDeadLettersWith(t, s, true)",
            ),
        ),
        ("deadLettersFromAnotherThreadTest",),
    ),
)


def generate(source: str, runs: tuple[str, ...]) -> str:
    with tempfile.TemporaryDirectory() as out:
        spec = Path(out, Path(SPEC).name)
        spec.write_text(source)
        subprocess.run(
            [
                str(ROOT / "node_modules/.bin/quint"),
                "test",
                f"--seed={SEED}",
                f"--out-itf={out}/{{test}}.itf.json",
                f"--match=^({'|'.join(runs)})$",
                str(spec),
            ],
            cwd=ROOT,
            check=True,
            stdout=subprocess.DEVNULL,
        )
        traces = {}
        for run in runs:
            states = json.loads(Path(out, f"{run}.itf.json").read_text())["states"]
            traces[run] = [{field: state[field] for field in FIELDS} for state in states]
    lines = [f"{json.dumps(run)}:{json.dumps(states, separators=(',', ':'))}" for run, states in traces.items()]
    return "{\n" + ",\n".join(lines) + "\n}\n"


def fixtures() -> list[tuple[Path, str]]:
    source = (ROOT / SPEC).read_text()
    files = [(FIXTURE, generate(source, RUNS))]
    for mutant in MUTANTS:
        out = FIXTURE.with_name(f"execution_permit_{mutant.name}_traces.json")
        files.append((out, generate(without_expects(mutant.apply(SPEC, source)), mutant.runs)))
    return files


def main() -> int:
    if sys.argv[1:] not in ([], ["--check"]):
        print("usage: python3 scripts/execution_permit_traces.py [--check]", file=sys.stderr)
        return 2
    stale = []
    for path, fixture in fixtures():
        if sys.argv[1:] == ["--check"]:
            if not path.exists() or path.read_text() != fixture:
                stale.append(path)
        else:
            path.write_text(fixture)
    for path in stale:
        print(
            f"{path.relative_to(ROOT)} differs from {SPEC}; rerun scripts/execution_permit_traces.py", file=sys.stderr
        )
    return 1 if stale else 0


if __name__ == "__main__":
    sys.exit(main())
