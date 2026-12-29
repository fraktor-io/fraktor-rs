"""The fixture of crates/actor-typed/kernel/specs/interface/typed_group_router_contract.qnt (#134)."""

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
    spec="crates/actor-typed/kernel/specs/interface/typed_group_router_contract.qnt",
    out="crates/actor-testkit-typed/bundle/tests/typed_group_router_traces.json",
    runs=(
        "initialStashAndUnstashTest",
        "emptyRouteesDropsMessagesTest",
        "preferLocalAndFallbackTest",
        "unreachableFallbackTest",
    ),
    fields=("phase", "lastDelivered", "deliveredCount", "droppedNoRoutees", "droppedStashFull"),
    project=project,
    mutants=(
        # Ignoring `preferLocalRoutees` routes to remote routees even when local ones exist.
        Mutant(
            "ignores_prefer_local",
            (
                (
                    'if (preferLocalRoutees and hasLocalReachable) "LocalReachable"',
                    'if (false and preferLocalRoutees and hasLocalReachable) "LocalReachable"',
                ),
            ),
            runs=("preferLocalAndFallbackTest",),
            violates=("preferLocalHonored", "randomListing"),
        ),
        # Skipping the active unreachable fallback drops messages when reachable is empty.
        Mutant(
            "skips_unreachable_fallback",
            (
                (
                    'else if (allowUnreachableFallback) {\n      "AllInstances"',
                    'else if (false and allowUnreachableFallback) {\n      "AllInstances"',
                ),
            ),
            runs=("unreachableFallbackTest",),
            violates=("unreachableFallbackWhenActive", "randomListing"),
        ),
        # Routing to all instances even when reachable routees exist violates reachable preference.
        Mutant(
            "routes_unreachable_over_reachable",
            (
                (
                    'if (hasAnyReachable) {\n      if (preferLocalRoutees and hasLocalReachable) "LocalReachable"\n      else "AllReachable"',
                    'if (hasAnyReachable) {\n      if (preferLocalRoutees and hasLocalReachable) "LocalReachable"\n      else "AllInstances"',
                ),
            ),
            runs=("unreachableFallbackTest",),
            violates=("reachablePreferredOverUnreachable", "randomListing"),
        ),
        # Dropping messages before the first listing instead of stashing loses initial traffic.
        Mutant(
            "drops_initial_messages",
            (
                (
                    "if (stashCount < StashCapacity) all {\n"
                    "        stashCount' = stashCount + 1,\n"
                    "        phase' = phase,\n"
                    "        preferLocal' = preferLocal,\n"
                    "        activeListingSeen' = activeListingSeen,\n"
                    "        routees' = routees,\n"
                    "        nextIdx' = nextIdx,\n"
                    "        lastReachable' = lastReachable,\n"
                    "        lastAll' = lastAll,\n"
                    "        lastDelivered' = -1,\n"
                    "        deliveredCount' = deliveredCount,\n"
                    "        droppedNoRoutees' = droppedNoRoutees,\n"
                    "        droppedStashFull' = droppedStashFull,\n"
                    "      }",
                    "if (stashCount < StashCapacity) all {\n"
                    "        stashCount' = stashCount,\n"
                    "        phase' = phase,\n"
                    "        preferLocal' = preferLocal,\n"
                    "        activeListingSeen' = activeListingSeen,\n"
                    "        routees' = routees,\n"
                    "        nextIdx' = nextIdx,\n"
                    "        lastReachable' = lastReachable,\n"
                    "        lastAll' = lastAll,\n"
                    "        lastDelivered' = -1,\n"
                    "        deliveredCount' = deliveredCount,\n"
                    "        droppedNoRoutees' = droppedNoRoutees + 1,\n"
                    "        droppedStashFull' = droppedStashFull,\n"
                    "      }",
                ),
            ),
            runs=("initialStashAndUnstashTest",),
            violates=("initialNoDeliveryOrNoRouteeDrop", "send"),
        ),
    ),
)
