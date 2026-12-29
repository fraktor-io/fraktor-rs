"""The fixture of crates/actor-typed/kernel/specs/interface/typed_children_sweep_contract.qnt (#2367).

Integers as numbers.
"""

from __future__ import annotations

from quint_fixtures import Fixture, Mutant


def project(_field: str, value: object) -> object:
    if isinstance(value, dict) and "#bigint" in value:
        return int(value["#bigint"])
    return value


FIXTURE = Fixture(
    spec="crates/actor-typed/kernel/specs/interface/typed_children_sweep_contract.qnt",
    out="crates/actor-testkit-typed/bundle/tests/typed_children_sweep_traces.json",
    runs=("sweepsStoppedChildrenTest", "regrowsAfterSweepTest"),
    fields=("running", "starts"),
    project=project,
    mutants=(
        # A sweep that forgets every child it saw, running ones too, so the
        # parent takes them for classic children and restarts them.
        Mutant(
            "sweeps_running_children",
            (
                (
                    "      forgottenBelow' = forgottenBelow,\n      lastDirective' = lastDirective,\n    }\n  }\n\n  // The child stops itself.",
                    "      forgottenBelow' = if (sweeps) spawned + sweepAfter else forgottenBelow,\n      lastDirective' = lastDirective,\n    }\n  }\n\n  // The child stops itself.",
                ),
            ),
            runs=("sweepsStoppedChildrenTest",),
        ),
    ),
)
