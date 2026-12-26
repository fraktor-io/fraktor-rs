"""The fixture of crates/actor/kernel/specs/interface/supervisor_strategy_contract.qnt."""

from __future__ import annotations

from quint_fixtures import Mutant, actor_fixture


def project_last(field: str, value: object) -> object:
    if field != "last" or not isinstance(value, dict):
        return value
    return {"hookOrderOk": value["hookOrderOk"], "parentBeforeChildrenOk": value["parentBeforeChildrenOk"]}


FIXTURE = actor_fixture(
    "supervisor_strategy",
    runs=(
        "oneForOneSameInstanceRestartHooksTest",
        "oneForOneMultipleChildrenIsolatedTest",
        "temporaryActorNotRestartedTest",
        "allForOneSiblingBulkRestartTest",
        "nestedAllForOneCascadeRestartTest",
        "nestedOneForOneBossCascadeRestartTest",
    ),
    fields=("cfg", "tree", "last"),
    project=project_last,
    mutants=(
        Mutant("one_for_one_restarts_siblings", (), ("bugOneForOneRestartsSiblingsTest",)),
        Mutant("all_for_one_skips_siblings", (), ("bugAllForOneSkipsSiblingsTest",)),
        Mutant("temporary_restarts", (), ("bugTemporaryRestartsTest",)),
        Mutant("cascade_skips_children", (), ("bugCascadeSkipsChildrenTest",)),
        Mutant("hook_order_swapped", (), ("bugHookOrderSwappedTest",)),
    ),
)
