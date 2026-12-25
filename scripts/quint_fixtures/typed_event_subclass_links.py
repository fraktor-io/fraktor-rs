"""The fixture of crates/actor/typed/specs/interface/typed_event_subclass_links_contract.qnt (#431)."""

from __future__ import annotations

import json

from quint_fixtures import Fixture, Mutant


def project(field: str, value: object) -> object:
    """Integers, lists and bools only: the domain crate's replay reads the fixture without a JSON library."""
    if isinstance(value, dict) and "#bigint" in value:
        return int(value["#bigint"])
    if isinstance(value, dict) and "#tup" in value:
        return [project(field, item) for item in value["#tup"]]
    if isinstance(value, dict) and "#set" in value:
        return sorted((project(field, item) for item in value["#set"]), key=json.dumps)
    if isinstance(value, dict) and field == "lastAdded":
        return [project(field, value[key]) for key in ("from", "to", "below", "above")]
    return value


FIXTURE = Fixture(
    spec="crates/actor/typed/specs/interface/typed_event_subclass_links_contract.qnt",
    out="crates/actor/typed-domain/tests/typed_event_subclass_links_traces.json",
    runs=(
        "declareChainTest",
        "declareBelowFirstTest",
        "declareRepeatedAndSelfTest",
        "declareCycleTest",
        "reachesSelfAndRoutedTest",
    ),
    fields=("routes", "reachable", "lastChild", "lastParent", "lastAdded"),
    project=project,
    mutants=(
        # Leaving out the routes out of `parent` loses `child -> grandparent`.
        Mutant(
            "skips_above",
            (("y == parent or (parent, y).in(rs)", "y == parent"),),
            runs=("declareBelowFirstTest",),
            violates=("transitive", "step"),
        ),
        # Leaving out the routes into `child` loses `grandchild -> parent`.
        Mutant(
            "skips_below",
            (("x == child or (x, child).in(rs)", "x == child"),),
            runs=("declareChainTest",),
            violates=("transitive", "step"),
        ),
        # Keeping a route from a class to itself after a cycle.
        Mutant(
            "keeps_self_routes",
            (("p._1 != p._2 and not", "not"),),
            runs=("declareCycleTest",),
            violates=("noSelfRoute", "step"),
        ),
        # Dropping the equal-class case stops a class from reaching itself.
        Mutant(
            "drops_self_reaches",
            (("x == y or (x, y).in(rs)", "(x, y).in(rs)"),),
            runs=("reachesSelfAndRoutedTest",),
            violates=("reachesMatchesRoutes", "init"),
        ),
    ),
)
