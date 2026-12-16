# SPDX-License-Identifier: Apache-2.0
"""Fixtures at the GraphInterpreter public execution boundaries."""

from quint_fixtures import Mutant, stream_fixture

FIXTURE = stream_fixture(
    "graph_interpreter",
    main="graph_interpreter_replay",
    runs=(
        "budgetSuspendsAndResumesReplayTest",
        "chasedTerminalReenqueuesReplayTest",
        "handlerFailureCancelsReplayTest",
        "preStartFailureContinuesReplayTest",
        "postStopFailureAndFinishReplayTest",
        "postStopFailureAndDeliveryReplayTest",
    ),
    fields=("state",),
    mutants=(
        Mutant(
            name="lose_terminal",
            edits=(
                (
                    "      completedSignals: state.completedSignals + 1,",
                    "      completedSignals: state.completedSignals,",
                ),
            ),
            runs=("chasedTerminalReenqueuesReplayTest",),
            violates=("completedDeliversTerminal", "executeCompletion"),
        ),
        Mutant(
            name="skip_queued_drop",
            edits=(
                (
                    "      finished: true,\n      pendingPayload: false,\n      payloadDrops: state.payloadDrops + 1,",
                    "      finished: true,\n      pendingPayload: false,\n      payloadDrops: state.payloadDrops,",
                ),
            ),
            runs=("postStopFailureAndFinishReplayTest",),
            violates=("pulledPayloadsAccountedFor", "finishGraph"),
        ),
    ),
)
