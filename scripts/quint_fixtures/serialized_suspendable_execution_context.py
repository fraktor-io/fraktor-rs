# SPDX-License-Identifier: Apache-2.0
"""The observable states of the SerializedSuspendableExecutionContext runs and their negative controls (#69)."""

from quint_fixtures import Mutant, actor_fixture

FIXTURE = actor_fixture(
    "serialized_suspendable_execution_context",
    runs=(
        "beSuspendableAndResumableTest",
        "executeThroughputPerSweepTest",
        "executeInSerialTest",
        "relinquishWhenSuspendedTest",
        "suspendBeforeSweepTest",
        "resubmitsForTasksLeftTest",
    ),
    fields=("queued", "on", "suspended", "pending", "submissions", "ran"),
    mutants=(
        # A sweep that runs every waiting task instead of `throughput` of them.
        Mutant(
            "ignores_throughput",
            (("if (i >= t or s.suspended or s.tasks.length() == 0) s", "if (s.suspended or s.tasks.length() == 0) s"),),
            runs=("executeThroughputPerSweepTest",),
            violates=("sweepWithinThroughput", "sweep"),
        ),
        # A sweep that goes on running tasks after one suspended the context.
        Mutant(
            "runs_while_suspended",
            (("if (i >= t or s.suspended or s.tasks.length() == 0) s", "if (i >= t or s.tasks.length() == 0) s"),),
            runs=("relinquishWhenSuspendedTest",),
            violates=("suspensionEndsSweep", "sweep"),
        ),
        # A sweep that ends without submitting itself again for the tasks left.
        Mutant(
            "no_resubmit_after_sweep",
            (("val submit = attaches(s.tasks, false, s.suspended)", "val submit = false"),),
            runs=("resubmitsForTasksLeftTest",),
            violates=("noTaskLeftBehind", "sweep"),
        ),
    ),
)
