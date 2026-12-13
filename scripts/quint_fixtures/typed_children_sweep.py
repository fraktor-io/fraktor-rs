"""The fixture of crates/fraktor-actor-typed/specs/typed_children_sweep.qnt (#2367).

Integers as numbers.
"""

from __future__ import annotations

from quint_fixtures import Fixture, Mutant


def project(_field: str, value: object) -> object:
    if isinstance(value, dict) and "#bigint" in value:
        return int(value["#bigint"])
    return value


FIXTURE = Fixture(
    spec="crates/fraktor-actor-typed/specs/typed_children_sweep.qnt",
    out="crates/fraktor-testkit-typed/tests/typed_children_sweep_traces.json",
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
