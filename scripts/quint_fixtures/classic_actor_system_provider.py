"""The fixture of crates/actor-typed/kernel/specs/interface/classic_actor_system_provider_contract.qnt (#1881).

Integers as numbers, maps as objects and sets as sorted lists.
"""

from __future__ import annotations

from quint_fixtures import Fixture, Mutant


def project(field: str, value: object) -> object:
    if isinstance(value, dict) and "#bigint" in value:
        return int(value["#bigint"])
    if isinstance(value, dict) and "#map" in value:
        return {key: project(field, item) for key, item in value["#map"]}
    if isinstance(value, dict) and "#set" in value:
        return sorted(project(field, item) for item in value["#set"])
    return value


FIXTURE = Fixture(
    spec="crates/actor-typed/kernel/specs/interface/classic_actor_system_provider_contract.qnt",
    out="crates/actor-testkit-typed/bundle/tests/classic_actor_system_provider_traces.json",
    runs=("registerAndLookUpTest", "keepsFailedCreationTest", "systemActorsAndTerminationTest"),
    fields=("terminated", "extState", "creations", "systemActors", "lastProvider", "lastResult"),
    project=project,
    mutants=(
        # The registry forgets the instance and creates the extension again on
        # every request through the provider.
        Mutant(
            "recreates_extension",
            (
                (
                    "creations' = if (state == Absent) creations.setBy(p, m => m.setBy(id, n => n + 1)) else creations,",
                    "creations' = creations.setBy(p, m => m.setBy(id, n => n + 1)),",
                ),
            ),
            runs=("registerAndLookUpTest",),
        ),
        # The classic and the typed provider answer one shared registry instead
        # of the system behind each of them.
        Mutant(
            "shared_registry",
            (
                (
                    "extState' = extState.setBy(p, m => m.set(id, after)),",
                    "extState' = Providers.mapBy(q => extState.get(q).set(id, after)),",
                ),
            ),
            runs=("registerAndLookUpTest",),
        ),
        # A terminated system still starts system actors.
        Mutant(
            "spawns_after_terminate",
            (('if (terminated.get(p)) "refused"', 'if (false) "refused"'),),
            runs=("systemActorsAndTerminationTest",),
        ),
    ),
)
