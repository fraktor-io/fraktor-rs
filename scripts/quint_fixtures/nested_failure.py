# SPDX-License-Identifier: Apache-2.0
"""Nested failure recovery fixture, a port target for #1226."""

from quint_fixtures import Fixture, Mutant

FIXTURE = Fixture(
    spec="crates/actor-typed/kernel/specs/interface/nested_failure_contract.qnt",
    out="crates/actor-typed-testkit/bundle/tests/nested_failure_traces.json",
    runs=("depthTest", "typeTest"),
    fields=("outer", "first", "second", "result"),
    mutants=(
        Mutant("wrong_depth", (("first and depth == 1 and bits == 8", "first and bits == 8"),), runs=("depthTest",)),
        Mutant("wrong_type", (("second and depth == 2 and bits == 16", "second and depth == 2"),), runs=("typeTest",)),
        Mutant("stale_outer", (("outer' = (outer and not(hit))", "outer' = outer"),), runs=("depthTest",)),
        Mutant(
            "stale_sibling",
            (("first' = (first and not(hit))", "first' = (first and not(hitFirst))"),),
            runs=("depthTest",),
        ),
    ),
)
