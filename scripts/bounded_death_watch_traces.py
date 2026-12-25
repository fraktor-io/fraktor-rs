# SPDX-License-Identifier: Apache-2.0
"""Regenerate the bounded DeathWatch replay fixture with the pinned Quint CLI.

Run `python3 scripts/bounded_death_watch_traces.py --check` to compare it.

A mutant (#855) is a copy of the spec with one change. Its runs go to
bounded_death_watch_<mutant>_traces.json, for the negative controls of the
replay. The typescript backend writes no trace for a run that fails its
`expect`, so a mutant's runs keep their steps without their expectations.
"""

import argparse
import json
import subprocess
import tempfile
from pathlib import Path

ROOT = Path(__file__).resolve().parent.parent
SPEC = ROOT / "crates/actor/kernel/specs/impl/bounded_death_watch_impl.qnt"
FIXTURE = ROOT / "crates/actor/bundle/tests/bounded_death_watch_traces.json"
RUNS = ("retainsOldValueTest", "unwatchClearsOldValueTest", "callingThreadDeliversTest")
MUTANTS = {
    # The notice that a full mailbox refuses is not reported.
    "refusal_unreported": ('saved: FirstValue("old"), refused: 1,', 'saved: FirstValue("old"), refused: 0,'),
    # A second watch replaces the first value instead of keeping it.
    "new_value_replaces_old": ("if (saved == Missing) FirstValue(requested) else saved", "FirstValue(requested)"),
    # Unwatch keeps the first value.
    "unwatch_keeps_old": ('input: "unwatch", saved: Missing', 'input: "unwatch", saved: state.saved'),
    # A CallingThread turn delivers the queued notice before it finishes.
    "notice_before_direct": (
        'state.received.append("direct").concat(noticeMessages(saveFirst(state.saved, "new")))',
        'state.received.concat(noticeMessages(saveFirst(state.saved, "new"))).append("direct")',
    ),
}


def checkpoint(state):
    return {
        "input": state["input"],
        "queuedNotices": int(state["queuedNotices"]["#bigint"]),
        "refused": int(state["refused"]["#bigint"]),
        "received": state["received"],
    }


def without_expects(source):
    """`source` without the `.expect(...)` of its runs."""
    kept = []
    rest = source
    while (at := rest.find(".expect(")) >= 0:
        kept.append(rest[:at])
        depth = 0
        for offset, char in enumerate(rest[at:]):
            depth += {"(": 1, ")": -1}.get(char, 0)
            if char == ")" and depth == 0:
                rest = rest[at + offset + 1 :]
                break
    kept.append(rest)
    return "".join(kept)


def generate(source=None):
    """The fixture of the runs; `source`, when given, replaces the spec's text."""
    with tempfile.TemporaryDirectory() as directory:
        traces = Path(directory)
        spec = SPEC
        if source is not None:
            spec = traces / SPEC.name
            spec.write_text(without_expects(source), encoding="utf-8")
        subprocess.run(
            [
                str(ROOT / "node_modules/.bin/quint"),
                "test",
                "--backend=typescript",
                "--seed=0x497",
                f"--out-itf={traces / '{test}.itf.json'}",
                str(spec),
            ],
            cwd=ROOT,
            check=True,
            stdout=subprocess.DEVNULL,
        )
        result = {}
        for run in RUNS:
            states = json.loads((traces / f"{run}.itf.json").read_text(encoding="utf-8"))["states"]
            result[run] = [checkpoint(frame["state"]) for frame in states]
    return json.dumps(result, indent=2) + "\n"


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--check", action="store_true")
    args = parser.parse_args()
    outputs = {FIXTURE: generate()}
    source = SPEC.read_text(encoding="utf-8")
    for mutant, (before, after) in MUTANTS.items():
        if source.count(before) != 1:
            parser.exit(1, f"mutant {mutant} must match {SPEC.relative_to(ROOT)} exactly once\n")
        fixture = FIXTURE.with_name(f"bounded_death_watch_{mutant}_traces.json")
        outputs[fixture] = generate(source.replace(before, after, 1))
    for fixture, contents in outputs.items():
        if args.check:
            if not fixture.exists() or fixture.read_text(encoding="utf-8") != contents:
                parser.exit(1, f"{fixture.relative_to(ROOT)} is out of date\n")
        else:
            fixture.write_text(contents, encoding="utf-8")


if __name__ == "__main__":
    main()
