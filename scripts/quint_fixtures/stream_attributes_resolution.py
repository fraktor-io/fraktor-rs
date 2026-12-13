# SPDX-License-Identifier: Apache-2.0
"""Fixtures for stream attribute scoping and materializer precedence."""

from quint_fixtures import Mutant, stream_fixture

FIXTURE = stream_fixture(
    "attributes_resolution",
    runs=("nestedScopePushPopAndFromMaterializerTest", "asyncBoundaryOnlyAndMandatoryQueryTest"),
    fields=(
        "stackDepth",
        "resolvedMostDisp",
        "resolvedLeastDisp",
        "resolvedMandatoryBuf",
        "mandatoryMissingError",
        "nameFirst",
        "nameSecond",
        "sectionIsAsync",
    ),
    mutants=(
        Mutant(
            name="outer_overrides_inner",
            edits=(("    resolvedMostDisp' = 4,", "    resolvedMostDisp' = stageDisp,"),),
            runs=("nestedScopePushPopAndFromMaterializerTest",),
            violates=("fromMaterializerInnerOverridesOuter", "fromMaterializerMerge"),
        ),
    ),
)
