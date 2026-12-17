# SPDX-License-Identifier: Apache-2.0
"""Take completion and drop pass-through at the configured element boundary."""

from quint_fixtures import Mutant, stream_fixture

FIXTURE = stream_fixture(
    "window_limit_ops",
    fields=("opMode", "limitLeft", "phase", "emittedCount", "droppedCount"),
    runs=("takeCompletesOnNthTest", "dropTest"),
    mutants=(
        Mutant(
            name="late_take",
            edits=(("phase' = if (limitLeft == 1) 1 else 0", "phase' = 0"),),
            runs=("takeCompletesOnNthTest",),
        ),
        Mutant(
            name="early_drop",
            edits=(
                (
                    "emittedCount' = if (limitLeft > 0) emittedCount else emittedCount + 1",
                    "emittedCount' = emittedCount + 1",
                ),
                (
                    "droppedCount' = if (limitLeft > 0) droppedCount + 1 else droppedCount",
                    "droppedCount' = droppedCount",
                ),
            ),
            runs=("dropTest",),
        ),
    ),
)
