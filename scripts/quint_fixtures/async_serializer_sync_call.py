# SPDX-License-Identifier: Apache-2.0
"""Pekko's synchronous call of an async serializer and three negative controls (#1759)."""

from quint_fixtures import Mutant, actor_fixture

FIXTURE = actor_fixture(
    "async_serializer_sync_call",
    runs=(
        "waitReadyTest",
        "waitPendingTest",
        "waitFailureTest",
        "roundTripTest",
        "noWaitReadyTest",
        "noWaitPendingTest",
    ),
    fields=("state",),
    mutants=(
        Mutant(
            "no_warning",
            (("warnings: state.warnings + 1,", "warnings: state.warnings,"),),
            ("waitPendingTest", "noWaitPendingTest"),
            violates=("oneWarningPerCall", "callSync"),
        ),
        Mutant(
            "give_up_waiting",
            (("else if (state.canWait) Waiting\n", "else if (state.canWait) NotCompleted\n"),),
            ("waitPendingTest",),
            skips=(("waitPendingTest", ("complete(true)", "unblock")),),
            violates=("waitingBuildNeverGivesUp", "pollOnce"),
        ),
        Mutant(
            "value_without_wait",
            (("        else NotCompleted,\n", "        else Returned,\n"),),
            ("noWaitPendingTest",),
            violates=("noFabricatedValue", "pollOnce"),
        ),
    ),
)
