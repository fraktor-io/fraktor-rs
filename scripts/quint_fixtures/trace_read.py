# SPDX-License-Identifier: Apache-2.0
"""Run and mutation metadata for the xtask trace-read replay."""

from quint_fixtures import Fixture, Mutant

FIXTURE = Fixture(
    spec="tools/xtask/specs/trace_read.qnt",
    out="tools/xtask/tests/trace_read_traces.json",
    runs=("fixtureTest", "specTest", "reachTest", "macroTest"),
    fields=("route", "same", "accepted"),
    mutants=(
        Mutant("ignore_const", (('r == "constant"', "false"),), runs=("fixtureTest",)),
        Mutant(
            "accept_unused",
            (
                (
                    'r == "direct"',
                    'r == "direct" or rebindings.contains(r) or shadowed.contains(r) or deadCode.contains(r) or '
                    "localRunners.contains(r) or shadowedMacros.contains(r) or "
                    'Set("unused", "unusedNamed", "shadowSpec", "loopShadow", '
                    '"tupleShadow", "closureShadow").contains(r)',
                ),
            ),
        ),
    ),
)
