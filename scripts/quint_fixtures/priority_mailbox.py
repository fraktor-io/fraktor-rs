# SPDX-License-Identifier: Apache-2.0
"""The fixture of crates/actor/kernel/specs/interface/priority_mailbox_contract.qnt (#119)."""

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
    fields=("bounded", "stable", "closed", "loc", "prios", "outPos", "lastDrainMoved", "lastDrainWokePutters"),
    mutants=(
        # Dequeue picks arrival head (FIFO) instead of the lowest priority rank.
        Mutant(
            "fifo_instead_of_priority",
            (
                (
                    "pure def pickDequeueId(m: SlotMap, ps: SlotMap): int = pickBestId(m, ps)",
                    "pure def pickDequeueId(m: SlotMap, ps: SlotMap): int = firstQueuedId(m)",
                ),
            ),
            runs=("unboundedPriorityOrderTest", "boundedPriorityOrderTest"),
            violates=("priorityRespected", "dequeue"),
        ),
        # Equal-priority messages dequeue newest-first (LIFO) instead of FIFO.
        Mutant(
            "lifo_same_priority",
            (
                (
                    "pure def pickDequeueId(m: SlotMap, ps: SlotMap): int = pickBestId(m, ps)",
                    "pure def pickDequeueId(m: SlotMap, ps: SlotMap): int = pickLifoSamePrioId(m, ps)",
                ),
            ),
            runs=("unboundedStablePriorityOrderTest", "boundedStablePriorityOrderTest"),
            violates=("stabilityRespected", "dequeue"),
        ),
        # Bounded priority queue accepts messages past capacity instead of routing overflow to dead letters.
        Mutant(
            "bounded_exceeds_capacity",
            (
                (
                    "val accept = not(closed) and (not(bounded) or countLoc(loc, IN_QUEUE) < CAP)",
                    "val accept = not(closed)",
                ),
            ),
            runs=("boundedPriorityOrderTest",),
            violates=("withinCapacity", "enqueue"),
        ),
        # BoundedBlockingQueue.drainTo drains in arrival FIFO order instead of comparator priority order.
        Mutant(
            "drain_to_fifo_order",
            (
                (
                    "pure def drainRank(m: SlotMap, ps: SlotMap, id: int): int = prioRank(m, ps, id)",
                    "pure def drainRank(m: SlotMap, ps: SlotMap, id: int): int = fifoRank(m, id)",
                ),
            ),
            runs=("boundedPriorityDrainToTest",),
            violates=("drainToRespectsOrder", "drainTo"),
        ),
        # cleanUp on close appends queued messages to dead letters in arrival FIFO order instead of priority order.
        Mutant(
            "cleanup_fifo_order",
            (
                (
                    "pure def cleanRank(m: SlotMap, ps: SlotMap, id: int): int = prioRank(m, ps, id)",
                    "pure def cleanRank(m: SlotMap, ps: SlotMap, id: int): int = fifoRank(m, id)",
                ),
            ),
            runs=("priorityCleanUpOrderTest",),
            violates=("cleanUpRespectsOrder", "closeAndCleanUp"),
        ),
    ),
)
