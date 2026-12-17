# SPDX-License-Identifier: Apache-2.0
"""Flow and Source logging (plain and marked) through the stream interpreter."""

from quint_fixtures import Mutant, stream_fixture

FIXTURE = stream_fixture(
    "stream_log",
    fields=("s",),
    runs=(
        "defaultLevelsDebugEachElementThenFinishTest",
        "disabledElementLoggingSkipsExtractTest",
        "plainLogDisabledElementTest",
        "plainLogAttributeLevelsTest",
        "attributeLevelsAndMarkerTest",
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
            runs=("plainLogDisabledElementTest", "disabledElementLoggingSkipsExtractTest"),
        ),
        Mutant(
            name="marker_on_finish",
            edits=(("marker: st.withMarker and kind == KIND_ELEMENT", "marker: st.withMarker"),),
            runs=("attributeLevelsAndMarkerTest",),
        ),
    ),
)
