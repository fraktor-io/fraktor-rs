"""The fixture of crates/actor/bundle/specs/interface/bounded_blocking_queue_contract.qnt (#1385).

The runs the replay takes are the positive runs: the `bug*Test` runs show a
defect through a `bug` argument the replay has no call for. Each mutant takes
one defect's branch on the steps the spec runs with `"none"`, and keeps the
runs whose later state shows it. A mutant whose defect leaves a waiter
asleep cannot take the run's wake step, so it skips it.
"""

from __future__ import annotations

from quint_fixtures import Mutant, actor_fixture

RUNS = (
    "putThenTakeTest",
    "putBlocksUntilTakeTest",
    "takeBlocksUntilPutTest",
    "offerRefusesWhenFullTest",
    "pollWakesPutterTest",
    "wokenPutterChecksAgainTest",
    "wokenTakerChecksAgainTest",
    "clearWakesPutterTest",
    "puttersWakeInEnrolmentOrderTest",
    "takersWakeInEnrolmentOrderTest",
    "lateRetryTakesRoomTest",
    "lateRetryGivesUpWhenFullTest",
    "panickingRemoveKeepsElementsTest",
    "offerTimeoutAcceptsAndWakesTakerTest",
    "offerTimeoutExpiresWhenFullTest",
    "offerTimeoutExpiresBehindPutTest",
    "offerTimeoutWakesOnRoomTest",
    "pollTimeoutTakesAndWakesPutterTest",
    "pollTimeoutExpiresWhenEmptyTest",
    "pollTimeoutExpiresBehindTakeTest",
    "pollTimeoutWakesOnPutTest",
    "removeWakesPutterAndHandlesMissingTest",
    "peekPreservesQueueTest",
    "drainToMovesFifoAndWakesPutterTest",
)


def project(field: str, value: object) -> object:
    """Integers as numbers, lists as lists, and `received` as [taker, value] pairs."""
    if isinstance(value, dict) and "#bigint" in value:
        return int(value["#bigint"])
    if isinstance(value, dict) and "#map" in value:
        return sorted([project(field, key), project(field, item)] for key, item in value["#map"])
    if isinstance(value, list):
        return [project(field, item) for item in value]
    return value


def taken(defect: str) -> tuple[str, str]:
    """The edit that takes the branch of `defect` on every step."""
    return (f'bug == "{defect}"', f'(bug == "none" or bug == "{defect}")')


FIXTURE = actor_fixture(
    "bounded_blocking_queue",
    runs=RUNS,
    fields=(
        "queue",
        "parkedPutters",
        "wokenPutters",
        "parkedTakers",
        "wokenTakers",
        "received",
        "lastPolled",
        "lastOfferAccepted",
        "lastRemoved",
        "lastPeeked",
        "lastDrained",
    ),
    project=project,
    mutants=(
        # take does not signal notFull: the parked putter sleeps on.
        Mutant(
            "signal_dropped",
            (taken("signal_dropped"),),
            ("putBlocksUntilTakeTest",),
            skips=(("putBlocksUntilTakeTest", ("wakePutter",)),),
            violates=("noLostWakeup", "takeOrPollTimeoutStep"),
        ),
        # poll does not signal notFull.
        Mutant(
            "poll_no_signal",
            (taken("poll_no_signal"),),
            ("pollWakesPutterTest",),
            skips=(("pollWakesPutterTest", ("wakePutter",)),),
        ),
        # put does not signal notEmpty: the parked taker sleeps on.
        Mutant(
            "put_no_signal",
            (taken("put_no_signal"),),
            ("takeBlocksUntilPutTest",),
            skips=(("takeBlocksUntilPutTest", ("wakeTaker",)),),
            violates=("noLostWakeup", "enqueueStep"),
        ),
        # A woken putter offers without checking the size again.
        Mutant(
            "no_recheck", (taken("no_recheck"),), ("wokenPutterChecksAgainTest",), violates=("bounded", "wakePutter")
        ),
        # A sender whose push time-out is up gives up although the queue has room.
        Mutant("gives_up_at_deadline", (taken("gives_up_at_deadline"),), ("lateRetryTakesRoomTest",)),
        # A removal whose equality panics drops the elements.
        Mutant("panic_empties", (taken("panic_empties"),), ("panickingRemoveKeepsElementsTest",)),
        # Timed offer inserts without signalling notEmpty.
        Mutant(
            "offer_timeout_no_signal",
            (taken("offer_timeout_no_signal"),),
            ("offerTimeoutAcceptsAndWakesTakerTest",),
            skips=(("offerTimeoutAcceptsAndWakesTakerTest", ("wakeTaker",)),),
            violates=("noLostWakeup", "enqueueStep"),
        ),
        # Timed poll takes without signalling notFull.
        Mutant(
            "poll_timeout_no_signal",
            (taken("poll_timeout_no_signal"),),
            ("pollTimeoutTakesAndWakesPutterTest",),
            skips=(("pollTimeoutTakesAndWakesPutterTest", ("wakePutter",)),),
            violates=("noLostWakeup", "takeOrPollTimeoutStep"),
        ),
        # remove(e) removes without signalling notFull.
        Mutant(
            "remove_no_signal",
            (taken("remove_no_signal"),),
            ("removeWakesPutterAndHandlesMissingTest",),
            skips=(("removeWakesPutterAndHandlesMissingTest", ("wakePutter",)),),
        ),
        # peek() removes the head element from the queue.
        Mutant("peek_removes", (taken("peek_removes"),), ("peekPreservesQueueTest",)),
        # drainTo removes elements without signalling notFull.
        Mutant(
            "drain_no_signal",
            (taken("drain_no_signal"),),
            ("drainToMovesFifoAndWakesPutterTest",),
            skips=(("drainToMovesFifoAndWakesPutterTest", ("wakePutter",)),),
        ),
    ),
)
