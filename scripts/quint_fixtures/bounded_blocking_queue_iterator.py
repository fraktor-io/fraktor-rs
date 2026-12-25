"""The fixture of crates/actor/bundle/specs/interface/bounded_blocking_queue_iterator_contract.qnt (#1953).

The runs the replay takes are the positive runs: the `bug*Test` runs show a
defect through a `bug` argument the replay has no call for. Each mutant takes
one defect's branch on the step the spec runs with `"none"`.
"""

from __future__ import annotations

from quint_fixtures import Mutant, actor_fixture

RUNS = ("removeWhileHeldTest", "reinsertedSameObjectIsRemovedTest", "equalOtherObjectStaysTest")


def project(field: str, value: object) -> object:
    """Integers as numbers; each element of the queue as [value, object].

    The insert of an element is the spec's own bookkeeping, which the replay
    cannot see; the replay tells objects apart by `Arc::ptr_eq`.
    """
    if isinstance(value, dict) and "#bigint" in value:
        return int(value["#bigint"])
    if isinstance(value, list):
        return [[int(e["value"]["#bigint"]), int(e["object"]["#bigint"])] for e in value]
    return value


def taken(defect: str) -> tuple[str, str]:
    """The edit that takes the branch of `defect` on every step."""
    return (f'bug == "{defect}"', f'(bug == "none" or bug == "{defect}")')


FIXTURE = actor_fixture(
    "bounded_blocking_queue_iterator",
    runs=RUNS,
    fields=("queue",),
    project=project,
    mutants=(
        # `remove` finds the element by its insert only: an object taken out
        # and put in again is not found.
        Mutant("by_insert_only", (taken("by_insert_only"),), ("reinsertedSameObjectIsRemovedTest",)),
        # `remove` finds the element by an equal value: an equal value held by
        # another object is removed.
        Mutant("by_value", (taken("by_value"),), ("equalOtherObjectStaysTest",)),
    ),
)
