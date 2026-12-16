# SPDX-License-Identifier: Apache-2.0
"""Project named Quint runs onto observable workflow decisions."""

import argparse
import json
import re
import subprocess
import tempfile
from pathlib import Path

HERE = Path(__file__).resolve().parent
QUINT = HERE.parents[1] / "node_modules/.bin/quint"
FIXTURE = HERE / "tests/workflows.json"


def run(spec, name):
    with tempfile.TemporaryDirectory() as tmp:
        path = HERE / "specs" / f"{spec}.qnt"
        subprocess.run(
            [QUINT, "test", path, "--seed=0x561", f"--match=^{name}$", f"--out-itf={tmp}/{{test}}.json"], check=True
        )
        return json.loads(Path(tmp, f"{name}.json").read_text())["states"]


def merge_line():
    source = (HERE / "specs/merge_line.qnt").read_text().split("run boundariesTest = ")[1]
    actions = ["init", *re.findall(r"\.then\((?:all \{ assert\(.*?\), )?(\w+)", source)]
    states = run("merge_line", "boundariesTest")
    return [[a, [s["complete"], s["arm"]]] for a, s in zip(actions, states, strict=True)]


def review_gate():
    source = (HERE / "specs/review_gate.qnt").read_text()
    samples = [json.loads(f"[{args}]") for args in re.findall(r"sample\((\d+,[^)]+)\)", source)]
    return [
        [samples[int(s["phase"]["#bigint"])][1:], [s["review"], s["arm"]]] for s in run("review_gate", "boundaryTest")
    ]


def review_scan():
    pages = []
    for state in run("review_scan", "switchTest"):
        phase = int(state["phase"]["#bigint"])
        if phase in (1, 4, 7, 8):
            pages.append(sorted(int(v["#bigint"]) for v in state["openThreads"]["#set"]))
        if phase in (5, 9):
            yield pages, state["arm"]
            pages = []


def release_path():
    states = run("release_path", "partialFailureIdempotentResumeTest")
    events = []
    for before, after in zip(states, states[1:]):
        previous = dict(before["s"]["status"]["#map"])
        for name, status in after["s"]["status"]["#map"]:
            if previous[name] != status:
                events.append([name, status["tag"]])
        if before["s"]["runActive"] and not after["s"]["runActive"]:
            crash_after = len(events)
    return {"inputs": crash_after, "expected": events}


def main():
    parser = argparse.ArgumentParser()
    parser.add_argument("--check", action="store_true")
    args = parser.parse_args()
    traces = {"release_path": release_path()}
    for project in (merge_line, review_gate, review_scan):
        inputs, expected = zip(*project(), strict=True)
        traces[project.__name__] = {"inputs": inputs, "expected": expected}
    data = json.dumps(traces, indent=2) + "\n"
    if args.check:
        if FIXTURE.read_text() != data:
            raise SystemExit("Workflow traces changed. Run python3 tools/xtask/generate.py")
    else:
        FIXTURE.write_text(data)


if __name__ == "__main__":
    main()
