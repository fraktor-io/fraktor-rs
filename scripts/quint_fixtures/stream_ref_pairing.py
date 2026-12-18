# SPDX-License-Identifier: Apache-2.0
"""Project the pairing record of the explicit positive and defect runs."""

from quint_fixtures import Mutant, stream_fixture

FIXTURE = stream_fixture(
    "stream_ref_pairing",
    fields=("p",),
    runs=(
        "singleUseClaimTest",
        "resolverRoundTripTest",
        "sinkRefResolverRoundTripTest",
        "concurrentCancelAndCompleteTest",
        "cancelAckedBeforeCompletionTest",
        "completionBeforeCancelTest",
        "sourceDiesBeforeFinalSignalTest",
        "sinkDeadlineAfterSourceDiedTest",
    ),
    mutants=(
        Mutant(
            name="defects",
            edits=(),
            runs=(
                "bugStayRunningAfterCompletionTest",
                "bugRematerializeTest",
                "bugCheckThenSetTest",
                "bugResolveWithoutAddressTest",
                "bugCancelWithoutDeadlineTest",
            ),
        ),
    ),
)
