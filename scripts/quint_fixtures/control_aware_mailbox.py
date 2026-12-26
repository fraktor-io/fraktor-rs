"""The fixture of crates/actor/kernel/specs/interface/control_aware_mailbox_contract.qnt (#1547).

The runs the replay takes are the positive runs: the `bug*Test` runs use bug
actions the replay has no call for. Each mutant changes the queue's own
actions the same way one bug action does.
"""

from __future__ import annotations

from quint_fixtures import Mutant, actor_fixture

RUNS = ("priorityAndFifoTest", "controlFifoTest", "boundedOverflowToDeadLettersTest", "unboundedAcceptsPastCapTest")


def project(field: str, value: object) -> object:
    """Integers as numbers, variant tags with their values, queue map as occupied slot count."""
    if field == "queues" and isinstance(value, dict):
        return sum(1 for entry in value.values() if project("slot", entry) != 0)
    if isinstance(value, dict) and "#bigint" in value:
        return int(value["#bigint"])
    if isinstance(value, dict) and "tag" in value:
        inner = value["value"]
        if isinstance(inner, dict) and "#tup" in inner:
            return {"tag": value["tag"]}
        return {"tag": value["tag"], **{key: project(key, entry) for key, entry in inner.items()}}
    if isinstance(value, dict):
        return {key: project(key, entry) for key, entry in value.items()}
    if isinstance(value, list):
        return [project(field, entry) for entry in value]
    return value


FIXTURE = actor_fixture(
    "control_aware_mailbox",
    runs=RUNS,
    fields=("bounded", "queues", "lastDequeued", "lastOverflowed"),
    project=project,
    mutants=(
        # `dequeue` takes a normal message while a control message waits
        # (bugNormalBeforeControlTest).
        Mutant(
            "normal_before_control",
            (
                (
                    "    if (hasSlot(queues, IN_CONTROL)) {\n      val id = minId(queues, IN_CONTROL)",
                    "    if (hasSlot(queues, IN_CONTROL) and not(hasSlot(queues, IN_NORMAL))) {\n"
                    "      val id = minId(queues, IN_CONTROL)",
                ),
            ),
            ("priorityAndFifoTest", "controlFifoTest"),
            violates=("controlPriorityRespected", "dequeue"),
        ),
        # A bounded queue takes a control message past its capacity
        # (bugExceedsCapacityTest).
        Mutant(
            "control_exceeds_capacity",
            (
                (
                    "  action enqueueControl = {\n    val accept = not(bounded) or totalQueued(queues) < CAP",
                    "  action enqueueControl = {\n    val accept = true",
                ),
            ),
            ("boundedOverflowToDeadLettersTest",),
            violates=("sizeWithinCapacity", "enqueueControl"),
        ),
        # `dequeue` takes the newest control message (bugControlLifoTest).
        Mutant(
            "control_lifo",
            (
                (
                    "    if (hasSlot(queues, IN_CONTROL)) {\n      val id = minId(queues, IN_CONTROL)",
                    "    if (hasSlot(queues, IN_CONTROL)) {\n      val id = maxId(queues, IN_CONTROL)",
                ),
            ),
            ("controlFifoTest",),
            violates=("controlFifoPreserved", "dequeue"),
        ),
        # A control message goes in with the number of the message the full
        # queue refused just before (bugReusesRejectedIdTest).
        Mutant(
            "control_reuses_rejected_id",
            (
                (
                    "      queues' = if (accept) setQueue(queues, nextId, IN_CONTROL) else queues,",
                    "      queues' = if (accept) setQueue(queues, if (deadCount > 0) nextId - 1 else nextId, IN_CONTROL) else queues,",
                ),
            ),
            ("boundedOverflowToDeadLettersTest",),
            violates=("enqueuedOwnNumber", "enqueueControl"),
        ),
    ),
)
