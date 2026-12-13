# SPDX-License-Identifier: Apache-2.0
"""Traces for BidiFlow and CoupledTerminationBidi."""

from quint_fixtures import Mutant, stream_fixture

FIXTURE = stream_fixture(
    "bidi_coupled_flow",
    runs=(
        "uncoupledBidiIndependentChannelsTest",
        "coupledCompletePropagatesTest",
        "coupledFailPropagatesTest",
        "coupledCancelCompletesOppositeOutputTest",
        "uncoupledFailAndCancelIndependentTest",
    ),
    fields=("coupled", "ch1State", "ch2State", "stageState", "lastActor", "prevOtherState"),
    mutants=(
        Mutant(
            name="bug_runs",
            edits=(),
            runs=(
                "bugUncoupledKillsOtherChannelTest",
                "bugCoupledLeavesOtherChannelOpenOnCompleteTest",
                "bugCoupledSwallowsCancelTest",
            ),
        ),
        Mutant(
            name="no_completion_propagation",
            edits=(
                (
                    "    ch1State' = 1,\n"
                    "    ch2State' = if (coupled) 1 else ch2State,\n"
                    "    stageState' = if (coupled or ch2State != 0) 1 else 0,",
                    "    ch1State' = 1,\n    ch2State' = ch2State,\n    stageState' = if (ch2State != 0) 1 else 0,",
                ),
            ),
            runs=("coupledCompletePropagatesTest",),
            violates=("coupledAnyCompleteCompletesBoth", "ch1Complete"),
        ),
    ),
)
