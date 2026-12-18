# SPDX-License-Identifier: Apache-2.0
"""Erased failure recovery traces. Port target for #1226."""

from quint_fixtures import Fixture, Mutant

FIXTURE = Fixture(
    spec="crates/fraktor-actor-typed/specs/erased_failure.qnt",
    out="crates/fraktor-testkit-typed/tests/erased_failure_traces.json",
    runs=("firstWinsTest", "nestedWinsTest"),
    fields=("outer", "nested", "result", "startup"),
    mutants=(
        Mutant("overwrite", (('"same" else outer', '"same" else "same"'),), runs=("nestedWinsTest",)),
        Mutant("lost_layer", (('nested or outer == "empty"', "nested"),), runs=("nestedWinsTest",)),
        Mutant(
            "repeat_take",
            (('action take = all { outer\' = "empty"', "action take = all { outer' = outer"),),
            runs=("firstWinsTest",),
        ),
    ),
)
