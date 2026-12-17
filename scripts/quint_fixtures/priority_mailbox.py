# SPDX-License-Identifier: Apache-2.0
"""The fixture of crates/fraktor-actor/specs/priority_mailbox.qnt (#119)."""

from __future__ import annotations

from quint_fixtures import Mutant, actor_fixture

FIXTURE = actor_fixture(
    "priority_mailbox",
    runs=(
        "unboundedPriorityOrderTest",
        "boundedPriorityOrderTest",
        "unboundedStablePriorityOrderTest",
        "boundedStablePriorityOrderTest",
        "boundedPriorityDrainToTest",
        "priorityCleanUpOrderTest",
    ),
    fields=(
        "bounded",
        "stable",
        "closed",
        "queued",
        "dequeued",
        "drainedTo",
        "deadLetters",
        "lastDrainMoved",
        "lastDrainWokePutters",
    ),
    mutants=(
        # Dequeue picks arrival head (FIFO) instead of the lowest priority rank.
        Mutant(
            "fifo_instead_of_priority",
            (("val picked = pickBest(queued)", "val picked = queued[0]"),),
            runs=("unboundedPriorityOrderTest", "boundedPriorityOrderTest"),
            violates=("priorityRespected", "dequeue"),
        ),
        # Equal-priority messages dequeue newest-first (LIFO) instead of FIFO.
        Mutant(
            "lifo_same_priority",
            (
                (
                    "val picked = pickBest(queued)",
                    "val picked = queued.foldl(queued[0], (best, e) => if (e.prio <= best.prio) e else best)",
                ),
            ),
            runs=("unboundedStablePriorityOrderTest", "boundedStablePriorityOrderTest"),
            violates=("stabilityRespected", "dequeue"),
        ),
        # Bounded priority queue accepts messages past capacity instead of routing overflow to dead letters.
        Mutant(
            "bounded_exceeds_capacity",
            (("val accept = not(closed) and (not(bounded) or queued.length() < CAP)", "val accept = not(closed)"),),
            runs=("boundedPriorityOrderTest",),
            violates=("withinCapacity", "enqueue"),
        ),
        # BoundedBlockingQueue.drainTo drains in arrival FIFO order instead of comparator priority order.
        Mutant(
            "drain_to_fifo_order",
            (
                (
                    "val drained = drainUpTo(queued, limit)",
                    (
                        "val n = if (limit < queued.length()) limit else queued.length()\n"
                        "    val drained = { moved: queued.slice(0, n), rest: queued.slice(n, queued.length()) }"
                    ),
                ),
            ),
            runs=("boundedPriorityDrainToTest",),
            violates=("drainToRespectsOrder", "drainTo"),
        ),
        # cleanUp on close appends queued messages to dead letters in arrival FIFO order instead of priority order.
        Mutant(
            "cleanup_fifo_order",
            (("val cleaned = drainUpTo(queued, MAX_ID).moved", "val cleaned = queued"),),
            runs=("priorityCleanUpOrderTest",),
            violates=("cleanUpRespectsOrder", "closeAndCleanUp"),
        ),
    ),
)
