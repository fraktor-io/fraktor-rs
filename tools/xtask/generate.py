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


MUTANTS = (
    ("merge_line", "merge_line_ignore_hold", "not(s.held)", "true"),
    ("merge_line", "merge_line_missing_checks", "s.total == 100 + s.remaining,", "true,"),
    ("merge_line", "merge_line_stale_page", "s.nextHead == s.firstHead,", "true,"),
    ("review_gate", "review_gate_extend_grace", "seconds < 900", "seconds < 901"),
    (
        "review_scan",
        "review_scan_stale_confirmation",
        "observed == openThreads and observed == Set()",
        "observed == Set()",
    ),
)


def strip_asserts(source):
    out = []
    pos = 0
    while True:
        idx = source.find("assert(", pos)
        if idx == -1:
            out.append(source[pos:])
            return "".join(out)
        out.append(source[pos:idx])
        depth = 0
        end = idx + len("assert")
        while end < len(source):
            ch = source[end]
            if ch == "(":
                depth += 1
            elif ch == ")":
                depth -= 1
                if depth == 0:
                    end += 1
                    break
            end += 1
        if depth != 0:
            raise ValueError(f"unbalanced assert(...) at offset {idx}")
        out.append("true")
        pos = end


def run(spec, name, source=None):
    with tempfile.TemporaryDirectory() as tmp:
        if source is None:
            path = HERE / "specs" / f"{spec}.qnt"
        else:
            path = Path(tmp, f"{spec}.qnt")
            path.write_text(source)
        subprocess.run(
            [QUINT, "test", path, "--seed=0x561", f"--match=^{name}$", f"--out-itf={tmp}/{{test}}.json"], check=True
        )
        return json.loads(Path(tmp, f"{name}.json").read_text())["states"]


def assert_mutant_fails(spec, name, mutated_source):
    with tempfile.TemporaryDirectory() as tmp:
        path = Path(tmp, f"{spec}.qnt")
        path.write_text(mutated_source)
        res = subprocess.run(
            [QUINT, "test", path, "--seed=0x561", f"--match=^{name}$"], capture_output=True, text=True, check=False
        )
        if res.returncode == 0:
            raise SystemExit(f"Mutant of {spec}.{name} unexpectedly passed Quint assertions")


def merge_line(source=None):
    orig = (HERE / "specs/merge_line.qnt").read_text().split("run boundariesTest = ")[1]
    actions = ["init", *re.findall(r"\.then\((?:all \{ assert\(.*?\), )?(\w+)", orig)]
    states = run("merge_line", "boundariesTest", source)
    return [[a, [s["complete"], s["arm"]]] for a, s in zip(actions, states, strict=True)]


def review_gate(source=None):
    orig = (HERE / "specs/review_gate.qnt").read_text()
    samples = [json.loads(f"[{args}]") for args in re.findall(r"sample\((\d+,[^)]+)\)", orig)]
    return [
        [samples[int(s["phase"]["#bigint"])][1:], [s["review"], s["arm"]]]
        for s in run("review_gate", "boundaryTest", source)
    ]


def review_scan(source=None):
    pages = []
    for state in run("review_scan", "switchTest", source):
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
    projectors = {
        "merge_line": (merge_line, "boundariesTest"),
        "review_gate": (review_gate, "boundaryTest"),
        "review_scan": (review_scan, "switchTest"),
    }
    for name, (project, _) in projectors.items():
        inputs, expected = zip(*project(), strict=True)
        traces[name] = {"inputs": list(inputs), "expected": list(expected)}
    for spec, mutant_name, before, after in MUTANTS:
        original = (HERE / "specs" / f"{spec}.qnt").read_text()
        if original.count(before) != 1:
            raise SystemExit(f"{mutant_name}: expected 1 match for {before!r} in {spec}.qnt")
        mutated = original.replace(before, after, 1)
        project, run_name = projectors[spec]
        assert_mutant_fails(spec, run_name, mutated)
        inputs, expected = zip(*project(strip_asserts(mutated)), strict=True)
        if list(inputs) != traces[spec]["inputs"]:
            raise SystemExit(f"{mutant_name}: mutant inputs diverged from {spec}")
        traces[mutant_name] = {"inputs": list(inputs), "expected": list(expected)}
    data = json.dumps(traces, indent=2) + "\n"
    if args.check:
        if FIXTURE.read_text() != data:
            raise SystemExit("Workflow traces changed. Run python3 tools/xtask/generate.py")
    else:
        FIXTURE.write_text(data)


if __name__ == "__main__":
    main()
