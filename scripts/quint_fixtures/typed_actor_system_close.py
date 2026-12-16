"""The fixture of crates/fraktor-actor-typed/specs/typed_actor_system_close.qnt (#583)."""

from __future__ import annotations

from quint_fixtures import Fixture, Mutant


def project(field: str, value: object) -> object:
    if isinstance(value, dict) and "#bigint" in value:
        return int(value["#bigint"])
    return value


def mutant(name: str, action: str, term: str = "closeAwaitsTermination") -> Mutant:
    # The broken action joins `step`, so the seeded simulation can take it.
    edit = (
        "action step = any { spawnChild, holdHook, blockChildStop, close }",
        f"action step = any {{ spawnChild, holdHook, blockChildStop, close, {action} }}",
    )
    return Mutant(name, (edit,), (f"{action}Test",), violates=(term, action))


FIXTURE = Fixture(
    spec="crates/fraktor-actor-typed/specs/typed_actor_system_close.qnt",
    out="crates/fraktor-testkit-typed/tests/typed_actor_system_close_traces.json",
    runs=(
        "closeWithoutChildrenTest",
        "closeStopsPinnedChildrenTest",
        "closeTwiceTest",
        "closeTimesOutTest",
        "closeTimesOutWhileAChildStopsTest",
    ),
    fields=("phase", "spawned", "stopped", "hookHeld", "childBlocked", "overLimit", "closeResult", "whenTerminated"),
    project=project,
    mutants=(
        mutant("single_drain", "bugCloseSingleDrain"),
        mutant("timeout_without_error", "bugTimeoutWithoutError"),
        mutant("ignores_limit", "bugCloseIgnoresLimit", "closeKeepsItsLimit"),
    ),
)
