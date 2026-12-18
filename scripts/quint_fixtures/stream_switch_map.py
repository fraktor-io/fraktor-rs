# SPDX-License-Identifier: Apache-2.0
"""Project the Switch stage, sub-inlet and late-event state from the switch_map Quint runs."""

from quint_fixtures import Mutant, stream_fixture

FIXTURE = stream_fixture(
    "switch_map",
    fields=("st",),
    runs=(
        "lastSubstreamCompletesStageTest",
        "switchCancelsPreviousTest",
        "emptySourceSwitchTest",
        "mainFailureCancelsSubstreamTest",
        "substreamFailureBubblesUpTest",
        "downstreamCancelCancelsSubstreamTest",
        "staleCompletionKeepsCurrentTest",
    ),
    mutants=(
        Mutant(
            name="defects",
            edits=(),
            runs=(
                "bugSwitchKeepsPreviousTest",
                "bugEmitStaleElementTest",
                "bugCompleteWithActiveSubstreamTest",
                "bugFailWithoutCancelTest",
                "bugNoRepullAfterSwitchTest",
                "bugStaleFinishRemovesCurrentTest",
            ),
        ),
    ),
)
