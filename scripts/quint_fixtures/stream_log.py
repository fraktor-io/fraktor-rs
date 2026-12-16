# SPDX-License-Identifier: Apache-2.0
"""Unmarked Flow and Source logging through the stream interpreter."""

from quint_fixtures import Mutant, stream_fixture

FIXTURE = stream_fixture(
    "stream_log",
    fields=("s",),
    runs=(
        "defaultLevelsDebugEachElementThenFinishTest",
        "plainLogDisabledElementTest",
        "plainLogAttributeLevelsTest",
        "upstreamFailureErrorLevelLogsCauseTest",
        "customAdapterIsRecordSourceTest",
        "extractFailureResumeSkipsEveryElementTest",
        "extractFailureStopFailsStageTest",
        "downstreamCancelLogsOnceAndDropsPendingTest",
    ),
    mutants=(
        Mutant(
            name="extract_when_off",
            edits=(
                (
                    "s' = { ...onPush(s), nextElem: s.nextElem + 1 }",
                    "s' = { ...onPush(s), nextElem: s.nextElem + 1, extractCalls: s.extractCalls + 1 }",
                ),
            ),
            runs=("plainLogDisabledElementTest",),
        ),
    ),
)
