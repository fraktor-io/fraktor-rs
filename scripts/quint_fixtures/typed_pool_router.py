"""The fixture of crates/actor-typed/kernel/specs/interface/typed_pool_router_contract.qnt (#2626).

Integers as numbers and sets as sorted lists. `allStopAtOnceTest` is not
replayed: the real pool may handle a `Terminated` before the parent took the
other stopped children out, so the run does not force one interleaving; Quint
Verify checks it.
"""

from __future__ import annotations

from quint_fixtures import Fixture, Mutant


def project(field: str, value: object) -> object:
    if isinstance(value, dict) and "#bigint" in value:
        return int(value["#bigint"])
    if isinstance(value, dict) and "#set" in value:
        return sorted(project(field, item) for item in value["#set"])
    if isinstance(value, list):
        return [project(field, item) for item in value]
    return value


FIXTURE = Fixture(
    spec="crates/actor-typed/kernel/specs/interface/typed_pool_router_contract.qnt",
    out="crates/actor-typed-testkit/bundle/tests/typed_pool_router_traces.json",
    runs=(
        "routesRoundRobinTest",
        "keepsRoutingAfterStopTest",
        "stopsAfterLastChildTest",
        "concurrentStopsTest",
        "broadcastTest",
        "randomRoutingTest",
        "hashingKeepsOwnerTest",
        "hashingResumesAfterFailedMappingTest",
    ),
    fields=("delivered", "poolStopped", "stoppedLogs", "burstLost"),
    project=project,
    mutants=(
        # `routeesUpdated` without stepping back skips the routee after a removed one.
        Mutant(
            "skips_on_removal",
            (("nextIdx' = if (remains) updatedIdx(nextIdx, routees, updated) else nextIdx,", "nextIdx' = nextIdx,"),),
            runs=("keepsRoutingAfterStopTest",),
        ),
        # `Terminated` that does not update the routees keeps routing to the stopped child.
        Mutant(
            "keeps_stopped_routees",
            (("routees' = if (remains) updated else routees,", "routees' = routees,"),),
            runs=("keepsRoutingAfterStopTest", "randomRoutingTest"),
            violates=("routeesAreKnownChildren", "handleTerminated"),
        ),
        # The pool that handles its last child's `Terminated` like any other outlives its children.
        Mutant(
            "outlives_last_child",
            (
                ("stoppedLogs' = if (remains) stoppedLogs + 1 else stoppedLogs,", "stoppedLogs' = stoppedLogs + 1,"),
                ("poolStopped' = not(remains),", "poolStopped' = false,"),
            ),
            runs=("stopsAfterLastChildTest",),
            violates=("routeesAreKnownChildren", "handleTerminated"),
        ),
        # A key that stays with its owner after the owner stopped is lost.
        Mutant(
            "keeps_key_owner",
            (
                (
                    "val target = if (owner >= 0 and toSet(routees).contains(owner)) owner else pick",
                    "val target = if (owner >= 0) owner else pick",
                ),
            ),
            runs=("hashingKeepsOwnerTest",),
        ),
        # A pool that loses its routing logic when the hash key mapping fails routes nothing after it.
        Mutant(
            "loses_logic_on_failure",
            (
                (
                    "logicHeld' = logicHeld, // the loan puts the logic back",
                    "logicHeld' = false, // the loan puts the logic back",
                ),
            ),
            runs=("hashingResumesAfterFailedMappingTest",),
            violates=("logicHeldWhileRunning", "failKey"),
        ),
    ),
)
