"""Regenerates the fatal delivery fixtures for #393 and #737.

Spec: crates/actor/kernel/specs/interface/fatal_delivery_contract.qnt, runs exitOnTest and
exitOffTest, with seed 0x393 and the quint pinned in package-lock.json. The
fixture maps each run to its states, keeping only the fields its replay in
crates/actor/bundle/tests/fatal_delivery_replay_test.rs reads, with the ITF
integers written as plain JSON numbers.

For #737, `quint run` records each `fatal_delivery_contexts.qnt` scenario
twice: `step` must preserve `immediate`, and `oldStep` must violate it.
The replay consumes both traces and compares their observations at the
return from the first drive.

    python3 scripts/fatal_delivery_traces.py          # rewrite the fixture
    python3 scripts/fatal_delivery_traces.py --check  # fail if it differs
"""

from __future__ import annotations

import json
import subprocess
import sys
import tempfile
from pathlib import Path

ROOT = Path(__file__).resolve().parent.parent
SPEC = "crates/actor/kernel/specs/interface/fatal_delivery_contract.qnt"
FIXTURE = ROOT / "crates/actor/bundle/tests/fatal_delivery_traces.json"
CONTEXT_SPEC = "crates/actor/kernel/specs/interface/fatal_delivery_contexts_contract.qnt"
CONTEXT_FIXTURE = ROOT / "crates/actor/bundle/tests/fatal_delivery_contexts_traces.json"
CONTEXTS = ("ReusedPermit", "OtherSystem", "DuringTerminate", "Reserved", "WaitingForHook")
QUINT = str(ROOT / "node_modules/.bin/quint")
SEED = "0x393"
FIELDS = ("input", "phase", "exits", "postStops", "callbacks", "completed", "delivered", "failureReturned")
RUNS = ("exitOnTest", "exitOffTest")


def plain(value: object) -> object:
    if isinstance(value, dict) and set(value) == {"#bigint"}:
        return int(value["#bigint"])
    return value


def generate() -> str:
    with tempfile.TemporaryDirectory() as out:
        subprocess.run(
            [QUINT, "test", f"--seed={SEED}", f"--out-itf={out}/{{test}}.itf.json", SPEC],
            cwd=ROOT,
            check=True,
            stdout=subprocess.DEVNULL,
        )
        traces = {}
        for run in RUNS:
            states = json.loads(Path(out, f"{run}.itf.json").read_text())["states"]
            traces[run] = [{field: plain(state[field]) for field in FIELDS} for state in states]
    lines = [f"{json.dumps(run)}:{json.dumps(states, separators=(',', ':'))}" for run, states in traces.items()]
    return "{\n" + ",\n".join(lines) + "\n}\n"


def context_trace(path: Path, init: str, step: str, violation: bool) -> list[dict]:
    result = subprocess.run(
        [
            QUINT,
            "run",
            CONTEXT_SPEC,
            f"--init={init}",
            f"--step={step}",
            "--invariant=immediate",
            "--backend=typescript",
            "--seed=0x737",
            "--max-steps=2",
            f"--out-itf={path}",
        ],
        cwd=ROOT,
        capture_output=True,
        text=True,
    )
    if result.returncode != int(violation) or not path.is_file():
        raise SystemExit(f"{init} with {step}: {result.stdout}{result.stderr}")
    trace = json.loads(path.read_text())
    status = "violation" if violation else "ok"
    if trace["#meta"]["status"] != status or len(trace["states"]) != 2:
        raise SystemExit(f"{init} with {step}: expected two states and {status}")
    return [{key: plain(value) for key, value in state["observed"].items()} for state in trace["states"]]


def generate_contexts() -> str:
    traces = []
    with tempfile.TemporaryDirectory() as temp:
        for context in CONTEXTS:
            for exit_on in (True, False):
                init = f"start({context}, {json.dumps(exit_on)})"
                stem = f"{context}-{exit_on}"
                fixed = context_trace(Path(temp, f"{stem}-fixed.itf.json"), init, "step", violation=False)
                legacy = context_trace(Path(temp, f"{stem}-legacy.itf.json"), init, "oldStep", violation=True)
                traces.append({"context": context, "exitOn": exit_on, "fixed": fixed, "legacy": legacy})
    return "[\n" + ",\n".join(json.dumps(trace, separators=(",", ":")) for trace in traces) + "\n]\n"


def main() -> int:
    check = sys.argv[1:] == ["--check"]
    if sys.argv[1:] and not check:
        print("usage: python3 scripts/fatal_delivery_traces.py [--check]", file=sys.stderr)
        return 2
    failed = False
    for path, content in ((FIXTURE, generate()), (CONTEXT_FIXTURE, generate_contexts())):
        if not check:
            path.write_text(content)
        elif not path.exists() or path.read_text() != content:
            print(f"{path.relative_to(ROOT)} differs; rerun scripts/fatal_delivery_traces.py", file=sys.stderr)
            failed = True
    return int(failed)


if __name__ == "__main__":
    sys.exit(main())
