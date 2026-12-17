# SPDX-License-Identifier: Apache-2.0
"""Project every slot, ownership, and pull state from the GroupBy and Split Quint runs."""

from quint_fixtures import Mutant, stream_fixture

FIXTURE = stream_fixture(
    "substream_groupby_split",
    fields=(
        "opMode",
        "allowRecreation",
        "eagerCancel",
        "sub0",
        "sub1",
        "closedSubstreams",
        "nextElemOwner",
        "keepGoing",
        "splitRolloverCount",
        "parentInPulled",
        "parentPullOverlapCount",
        "upstreamClosed",
        "downstreamClosed",
        "stageCompleted",
        "stageFailed",
        "groupByOpenedOverBudget",
    ),
    runs=(
        "groupByBudgetAndBackpressureTest",
        "groupByRecreationAndMasterCancelTest",
        "splitAfterRolloverBeyondMaxTest",
        "splitEagerCancelAndAbortTest",
        "groupByOverMaxFailsTest",
        "upstreamFailureAbortsSubstreamsTest",
    ),
    mutants=(
        Mutant(
            name="defects",
            edits=(),
            runs=(
                "bugExceedMaxSubstreamsTest",
                "bugCompleteDroppingFirstPushTest",
                "bugAbortLeaksActiveSubstreamTest",
                "bugReentrantDoublePullTest",
            ),
        ),
    ),
)
