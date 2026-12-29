"""The fixture of crates/actor-typed/kernel/specs/interface/typed_watch_lifecycle_contract.qnt (#2297)."""

from __future__ import annotations

from quint_fixtures import Fixture, Mutant


def project(field: str, value: object) -> object:
    # The replay sees whether the watcher lives and what it was told.
    if field == "watcher":
        return {"alive": value["alive"], "delivered": value["delivered"]}
    return value


FIXTURE = Fixture(
    spec="crates/actor-typed/kernel/specs/interface/typed_watch_lifecycle_contract.qnt",
    out="crates/actor-testkit-typed/bundle/tests/typed_watch_lifecycle_traces.json",
    runs=(
        "idempotentWatchTest",
        "idempotentWatchWithTest",
        "redefinitionFailsTest",
        "watchAfterWatchWithFailsTest",
        "unwatchThenRedefineTest",
        "deathPactTest",
        "watchWithNeedsNoHandlerTest",
        "unwatchCancelsInFlightTest",
        "rewatchInFlightKeepsFirstMessageTest",
        "stoppingWatcherGetsNothingTest",
        "watchDeadTargetTest",
        "rewatchFromHandlerTest",
    ),
    fields=("watcher",),
    project=project,
    mutants=(
        Mutant("redefinition_overwrites", (), ("bugRedefinitionOverwritesTest",)),
        Mutant("unwatch_keeps_in_flight", (), ("bugUnwatchKeepsInFlightTest",)),
        Mutant("stopping_watcher_notified", (), ("bugStoppingWatcherNotifiedTest",)),
        Mutant("no_death_pact", (), ("bugNoDeathPactTest",)),
    ),
)
