# SPDX-License-Identifier: Apache-2.0
"""Flow.monitor and Flow.watchTermination state for positive, defect and spec-edit runs (#714)."""

from quint_fixtures import Mutant, stream_fixture

FIXTURE = stream_fixture(
    "monitor_watch_termination",
    fields=("st",),
    runs=(
        "emptyStreamInitializedTest",
        "receiveThenFinishTest",
        "downstreamCancelTest",
        "downstreamCancelWithCauseTest",
        "upstreamFailureTest",
        "abruptTerminationTest",
    ),
    mutants=(
        Mutant(
            name="bug_runs",
            edits=(),
            runs=(
                "bugPostStopOverwritesMonitorTest",
                "bugReceiveKeepsInitializedTest",
                "bugFailureReportsFinishedTest",
                "bugFinishFailsWatchTest",
                "bugCancelCauseCompletesSuccessTest",
                "bugAbruptLeavesWatchPendingTest",
                "bugPostStopRecompletesWatchTest",
                "bugNotifyBeforeCompleteTest",
            ),
        ),
        Mutant(
            name="cancel_fails_watch",
            edits=(
                (
                    "action downstreamCancel: bool = all { st.phase == 0, terminate(2, 2, 1) }",
                    "action downstreamCancel: bool = all { st.phase == 0, terminate(2, 2, 2) }",
                ),
            ),
            runs=("downstreamCancelTest",),
        ),
    ),
)
