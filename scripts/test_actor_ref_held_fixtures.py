#!/usr/bin/env python3
# SPDX-License-Identifier: Apache-2.0
"""Writes the trace fixtures that test_actor_ref_held_mbt_test.rs replays.

Each fixture holds the traces `quint run --mbt` draws from
crates/actor-testkit/bundle/specs/interface/test_actor_ref_held_contract.qnt for one seed and one
initial action (`init`, or `initFatalB` for a `B` marked failed fatally), with the
arguments quint-connect 0.1.2 passes for 150 samples of at most 12 steps,
and the quint that package-lock.json pins. Of those, it keeps up to three
traces per case of a read (see `selected`), so that a review can read the
fixture. A trace keeps per state only the
action, the picks it made and the variables the test compares, as ITF
values in plain JSON; quint's #meta, with its creation time, is replaced by
one that names the model, the seed and the command.

A mutant (#859) is a copy of the spec whose `read` is one of the bugs the
spec names for its negative controls. Its fixture, `mutant-<name>.json`, holds
the traces of that copy for one seed and one initial action, one per case of a
read, and the replay shows that the real `TestActorRef` departs from them.

Usage, from the repository root:
    python3 scripts/test_actor_ref_held_fixtures.py          # rewrite the fixtures
    python3 scripts/test_actor_ref_held_fixtures.py --check  # fail when one differs
"""

from __future__ import annotations

import argparse
import json
import re
import subprocess
import sys
import tempfile
from pathlib import Path

SPEC = "crates/actor-testkit/bundle/specs/interface/test_actor_ref_held_contract.qnt"
FIXTURES = Path("crates/actor/bundle/tests/fixtures/test_actor_ref_held")
QUINT = Path("node_modules/.bin/quint")
SEEDS = ("0xa1737", "0x1737", "0x17370", "0x5eed1737")
# Fixtures drawn from another initial action than `init`: (seed, init, file stem).
OTHER_INITS = (("0x1737", "initFatalB", "0x1737-fatal-b"),)
SAMPLES = 150
MAX_STEPS = 12
# Of the SAMPLES traces, the fixture keeps, in quint's order, each trace that
# reads `c` in a case fewer than PER_CASE kept traces read it in yet.
PER_CASE = 3
# The bugs of the spec's negative controls, each in place of `read`:
# (name, the read it takes, seed, initial action).
READ = "action read = readWith(false, false)"
SEND_USER = "action sendUser = sendUserWith(true)"
MUTANTS = (
    ("probe_drives_every_decision", READ, "action read = readWith(false, true)", "0x1737", "init"),
    ("own_failure_only", READ, 'action read = readWith(false, not(pending == "C" and not(cFatal)))', "0x1737", "init"),
    (
        "parent_only",
        READ,
        'action read = readWith(false, not((pending == "C" and not(cFatal)) or pending == "B"))',
        "0x1737",
        "init",
    ),
    (
        "ancestor_perpetrator_only",
        READ,
        'action read = readWith(false, pending == "B" and bFatal and not(cFatal))',
        "0x1737",
        "initFatalB",
    ),
    ("send_user_queues_while_running", SEND_USER, "action sendUser = sendUserWith(false)", "0x1737", "init"),
)


def quint_args(seed: str, init: str, out_itf: str, spec: str = SPEC) -> list[str]:
    samples = str(SAMPLES)
    init_args = [] if init == "init" else ["--init", init]
    return [
        "run",
        spec,
        *init_args,
        "--seed",
        seed,
        "--max-samples",
        samples,
        "--n-traces",
        samples,
        "--out-itf",
        out_itf,
        "--mbt",
        "--verbosity",
        "0",
        "--max-steps",
        str(MAX_STEPS),
    ]


# The variables test_actor_ref_held_mbt_test.rs compares; the model's other
# variables and every #meta field but the trace's own are dropped.
KEPT = ("cAlive", "cGen", "cFailures", "cCount", "decisions", "lastRead")


def plain(value):
    if isinstance(value, dict):
        if set(value) == {"#bigint"}:
            return int(value["#bigint"])
        return {key: plain(inner) for key, inner in value.items()}
    return value


def trimmed(state: dict) -> dict:
    picks = {name: plain(pick["value"]) for name, pick in state["mbt::nondetPicks"].items() if pick["tag"] == "Some"}
    # The itf crate reads an empty record as unit, so an action that picks
    # nothing has no nondetPicks field.
    kept = {"mbt::actionTaken": state["mbt::actionTaken"]}
    if picks:
        kept["mbt::nondetPicks"] = picks
    kept.update({name: plain(state[name]) for name in KEPT})
    return kept


def read_cases(states: list[dict]) -> set[str]:
    """The cases in which the trace reads `c`, from the state before each read."""
    cases = set()
    for before, state in zip(states, states[1:]):
        if state["mbt::actionTaken"] != "read":
            continue
        pending, fatal = before["pending"], before["cFatal"]
        if pending == "B" and before["bFatal"]:
            cases.add("held by a fatally marked B")
        elif pending in ("A", "B"):
            cases.add(f"held by {pending}")
        elif pending == "C":
            cases.add("held after a fatal restart" if fatal else "held by C")
        elif before["cAlive"] and number(before["cQueue"]) > 0:
            cases.add("running after a fatal restart, queued" if fatal else "running, queued")
    return cases


def number(value: dict) -> int:
    return int(value["#bigint"])


def selected(traces: list[list[dict]], per_case: int = PER_CASE) -> list[list[dict]]:
    kept, counts = [], {}
    for states in traces:
        cases = read_cases(states)
        if any(counts.get(case, 0) < per_case for case in cases):
            kept.append(states)
            for case in cases:
                counts[case] = counts.get(case, 0) + 1
    return kept


def dumps(value) -> str:
    return json.dumps(value, separators=(",", ":"))


def render(seed: str, init: str, mutant: tuple[str, str, str] | None = None) -> str:
    """The fixture of `seed` and `init`; with `mutant`, (its name, target line,
    replacement line), of the copy of the spec with that substitution."""
    version = subprocess.run([str(QUINT), "--version"], check=True, capture_output=True, text=True).stdout.strip()
    with tempfile.TemporaryDirectory(prefix="test-actor-ref-held-") as tmp:
        spec = SPEC
        if mutant is not None:
            name, target, replacement = mutant
            source = Path(SPEC).read_text(encoding="utf-8")
            if source.count(target) != 1:
                sys.exit(f"mutant {name}: `{target}` must match {SPEC} exactly once")
            spec = f"{tmp}/{Path(SPEC).name}"
            Path(spec).write_text(source.replace(target, replacement, 1), encoding="utf-8")
        subprocess.run([str(QUINT), *quint_args(seed, init, f"{tmp}/run_{{seq}}.itf.json", spec)], check=True)
        runs = sorted(Path(tmp).glob("run_*.itf.json"), key=lambda path: int(re.findall(r"\d+", path.name)[0]))
        traces = [json.loads(path.read_text(encoding="utf-8"))["states"] for path in runs]
    if len(traces) != SAMPLES:
        sys.exit(f"seed {seed}: quint wrote {len(traces)} traces, expected {SAMPLES}")
    cases = (
        "held by A, by B or by C, held after a fatal restart, "
        "running with messages queued, before or after a fatal restart"
    )
    if init != "init":
        cases = "held by A, by a B marked failed fatally" + cases[len("held by A, by B") :]
    meta = {
        "source": SPEC,
        "seed": seed,
        "quint": version,
        "command": "quint " + " ".join(quint_args(seed, init, "DIR/run_{seq}.itf.json")),
        "kept": f"each trace that reads c in a case fewer than {PER_CASE} kept traces read it in yet, "
        f"in quint's order; the cases: {cases}",
        "rewrite": "python3 scripts/test_actor_ref_held_fixtures.py",
        "replayedBy": "crates/actor/bundle/tests/test_actor_ref_held_mbt_test.rs",
    }
    per_case = PER_CASE
    if mutant is not None:
        per_case = 1
        meta["mutant"] = f"{mutant[0]}: `{mutant[1]}` -> `{mutant[2]}`"
        meta["kept"] = meta["kept"].replace(
            f"fewer than {PER_CASE} kept traces read it in yet", "no kept trace reads it in yet"
        )
    rendered = []
    for states in selected(traces, per_case):
        rows = ",\n".join("  " + dumps(trimmed(state)) for state in states)
        rendered.append('{"states":[\n' + rows + "\n]}")
    return '{"#meta":' + dumps(meta) + ',\n"traces":[\n' + ",\n".join(rendered) + "\n]}\n"


LEGACY_SPEC = "crates/actor/bundle/specs/test_actor_ref_held.qnt"


def main() -> int:
    parser = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    parser.add_argument("--check", action="store_true", help="fail when a fixture differs from a fresh run")
    args = parser.parse_args()
    stale = []
    runs = [(seed, "init", seed, None) for seed in SEEDS] + [(*run, None) for run in OTHER_INITS]
    runs += [
        (seed, init, f"mutant-{name}", (name, target, replacement)) for name, target, replacement, seed, init in MUTANTS
    ]
    for seed, init, stem, mutant in runs:
        path = FIXTURES / f"{stem}.json"
        text = render(seed, init, mutant)
        if args.check:
            existing = path.read_text(encoding="utf-8") if path.is_file() else None
            if existing is None or existing.replace(LEGACY_SPEC, SPEC) != text:
                stale.append(str(path))
        else:
            path.parent.mkdir(parents=True, exist_ok=True)
            path.write_text(text, encoding="utf-8")
            print(f"wrote {path}")
    if stale:
        print("stale fixtures: " + ", ".join(stale), file=sys.stderr)
        return 1
    return 0


if __name__ == "__main__":
    sys.exit(main())
