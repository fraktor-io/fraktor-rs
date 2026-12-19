#!/usr/bin/env python3
# SPDX-License-Identifier: Apache-2.0
"""Generate Quint traces for actor and router mailbox selection."""

import argparse
import json
import subprocess
import tempfile
from pathlib import Path

ROOT = Path(__file__).resolve().parent.parent
ACTOR = ROOT / "crates/fraktor-actor"
SPECS = (
    (
        "mailbox_selection",
        "0x696",
        (
            "withoutFallback",
            "withoutDefaultDispatcherRequirement",
            "withoutDispatcherCheck",
            "withoutBalancingControl",
            "withoutDefaultKind",
            "withoutEmptyDispatcherStash",
            "withoutDefaultStash",
            "withDefaultMailboxStashFirst",
            "withoutBuiltinLookup",
            "withoutBuiltinInheritance",
        ),
    ),
    (
        "router_mailbox_selection",
        "0x837",
        (
            "withoutHeadMailbox",
            "withoutHeadCheck",
            "withoutRouteeDispatcherCheck",
            "withoutRouteeActorCheck",
            "withRefusedRouteeDropped",
            "withGrowthRefusalIgnored",
            "withRefusedRouteeQueueUnwound",
        ),
    ),
)


def trace(spec: Path, seed: str, step: str, output: Path, *, succeeds: bool) -> list[dict]:
    result = subprocess.run(
        [
            str(ROOT / "node_modules/.bin/quint"),
            "run",
            str(spec),
            "--backend=typescript",
            f"--seed={seed}",
            "--max-steps=32",
            "--invariant=invariant",
            "--observation=complete",
            f"--step={step}",
            f"--out-itf={output}",
        ],
        capture_output=True,
        text=True,
    )
    log = result.stdout + result.stderr
    code, message = (0, "Observed complete") if succeeds else (1, "Invariant violated")
    if result.returncode != code or message not in log:
        raise SystemExit(f"{spec.stem}/{step}: expected exit {code} and {message!r}\n{log}")
    states = json.loads(output.read_text(encoding="utf-8"))["states"][1:]
    if not states:
        raise SystemExit(f"{spec.stem}/{step}: no creation was attempted")
    if not succeeds:
        print(f"{spec.stem}/{step}: {message} at {states[-1]['input']['name']}")
    observed = ("observed", "growth")
    return [{key: state[key] for key in ("input", *observed) if key in state} for state in states]


def render(spec: Path, seed: str, mutants: tuple[str, ...]) -> str:
    with tempfile.TemporaryDirectory(prefix="mailbox-selection-") as directory:
        fixed = trace(spec, seed, "step", Path(directory, "step.json"), succeeds=True)
        counterexamples = {
            step: trace(spec, seed, step, Path(directory, f"{step}.json"), succeeds=False)[-1] for step in mutants
        }
    rows = ",\n    ".join(json.dumps(state, sort_keys=True) for state in fixed)
    entries = ['  "fixed": [\n    ' + rows + "\n  ]"]
    entries.extend(f'  "{step}": {json.dumps(state, sort_keys=True)}' for step, state in counterexamples.items())
    return "{\n" + ",\n".join(entries) + "\n}\n"


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--check", action="store_true", help="compare the fixture with fresh Quint runs")
    args = parser.parse_args()
    for name, seed, mutants in SPECS:
        fixture = ACTOR / f"tests/fixtures/{name}.json"
        text = render(ACTOR / f"specs/{name}.qnt", seed, mutants)
        if args.check:
            if not fixture.is_file() or fixture.read_text(encoding="utf-8") != text:
                raise SystemExit(f"stale fixture: {fixture.relative_to(ROOT)}")
        else:
            fixture.write_text(text, encoding="utf-8")


if __name__ == "__main__":
    main()
