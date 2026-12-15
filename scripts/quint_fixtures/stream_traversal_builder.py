# SPDX-License-Identifier: Apache-2.0
"""Fixtures at the traversal builder and materializer public boundaries."""

from quint_fixtures import Mutant, stream_fixture

FIXTURE = stream_fixture(
    "traversal_builder",
    main="traversal_builder_replay",
    runs=(
        "keepLeftTraversalReplayTest",
        "keepRightTraversalReplayTest",
        "keepBothTraversalReplayTest",
        "keepNoneTraversalReplayTest",
        "asyncIslandTraversalReplayTest",
        "wrongStackDepthTraversalReplayTest",
        "transformAfterKeepRightTest",
    ),
    fields=("state",),
    mutants=(
        Mutant(
            name="keep_left_selects_right",
            edits=(("    values' = [values[0]],", "    values' = [values[1]],"),),
            runs=("keepLeftTraversalReplayTest",),
            violates=("keepSelectionMatchesPekko", "keepLeft"),
        ),
        Mutant(
            name="nonempty_tuple_transform",
            edits=(
                ("    firstIsScalar,", "    values[0].length() > 0,"),
                ("      .then(appendTransform).fail()", "      .then(appendTransform).then(materializePlan)"),
            ),
            runs=("rejectSingletonTupleTransformTest",),
        ),
    ),
)
