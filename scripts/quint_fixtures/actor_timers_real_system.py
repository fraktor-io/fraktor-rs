"""The fixture of crates/actor-typed/kernel/specs/interface/actor_timers_real_system_contract.qnt (#1967).

Integers as numbers, a map of key to value as its `[key, value]` pairs in key
order, and each delivered entry as its `[key, generation]` pair.
"""

from __future__ import annotations

from quint_fixtures import Fixture, Mutant


def project(field: str, value: object) -> object:
    if isinstance(value, dict) and "#bigint" in value:
        return int(value["#bigint"])
    if isinstance(value, dict) and "#map" in value:
        return sorted([project(field, key), project(field, item)] for key, item in value["#map"])
    if isinstance(value, dict) and set(value) == {"key", "generation"}:
        return [value["key"], project(field, value["generation"])]
    if isinstance(value, list):
        return [project(field, item) for item in value]
    return value


FIXTURE = Fixture(
    spec="crates/actor-typed/kernel/specs/interface/actor_timers_real_system_contract.qnt",
    out="crates/actor-typed-testkit/bundle/tests/actor_timers_real_system_traces.json",
    runs=(
        "singleFiresOnceTest",
        "replaceDiscardsStaleTest",
        "cancelDiscardsEnqueuedTest",
        "stopCancelsEveryTimerTest",
        "restartDiscardsQueuedTimerTest",
        "restartCancelsTimerReservationTest",
        "failedTimerSetupCancelsReservationTest",
    ),
    fields=("active", "delivered", "alive", "mailbox"),
    project=project,
    mutants=(
        # The actor hands over every TimerMsg regardless of the generation check.
        Mutant(
            "no_generation_check",
            (("action receive: bool = receiveTimer(false)", "action receive: bool = receiveTimer(true)"),),
            runs=(
                "replaceDiscardsStaleTest",
                "cancelDiscardsEnqueuedTest",
                "restartDiscardsQueuedTimerTest",
                "failedTimerSetupCancelsReservationTest",
            ),
        ),
        # The actor stops without cancelling its timers.
        Mutant(
            "stop_keeps_timers",
            (("    alive' = false,\n    active' = Keys.mapBy(_ => 0),", "    alive' = false,\n    active' = active,"),),
            runs=("stopCancelsEveryTimerTest",),
        ),
        Mutant(
            "failure_keeps_reservations",
            (
                ("reserved' = fresh,", "reserved' = if (rearm) fresh else reserved,"),
                (
                    "reserved' = Keys.mapBy(_ => 0),\n    mailbox' = mailbox.append",
                    "reserved' = reserved.set(key, nextGeneration),\n    mailbox' = mailbox.append",
                ),
            ),
            runs=("restartCancelsTimerReservationTest", "failedTimerSetupCancelsReservationTest"),
        ),
    ),
)
