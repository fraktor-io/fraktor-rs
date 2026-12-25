"""The fixture of crates/actor/bundle/specs/interface/restart_window_contract.qnt (#1542).

Mutants start a positive run in a broken mode or replace its stop action.
"""

from __future__ import annotations

from quint_fixtures import Mutant, actor_fixture

RUNS = (
    "staysDeadAfterMaxRestartsWithinWindowTest",
    "immortalWithoutMaxOrWindowTest",
    "restartsAfterWindowExpiresTest",
    "stopsAfterMaxRetriesWithoutWindowTest",
    "windowOnlyDefaultsToOneRetryTest",
    "boundaryIsInclusiveTest",
    "zeroRetriesStopsImmediatelyTest",
    "stoppedChildStopsOnlyOnceTest",
)


def project(field: str, value: object) -> object:
    """The part of the world the replay compares, with integers as numbers."""

    def number(entry: object) -> object:
        return int(entry["#bigint"]) if isinstance(entry, dict) and "#bigint" in entry else entry

    def variant(entry: dict) -> object:
        inner = entry["value"]
        return {"tag": entry["tag"], "value": number(inner) if not isinstance(inner, dict) or "#bigint" in inner else 0}

    keys = ("now", "count", "windowStart", "windowStarted", "alive", "restarts", "stops")
    return {
        "maxRetries": variant(value["maxRetries"]),
        "window": variant(value["window"]),
        **{key: number(value[key]) for key in keys},
    }


def broken(name: str, mode: str, run: str) -> Mutant:
    """`run` started in the broken `mode`."""
    return Mutant(name, ((f"run {run} =\n    initWith(Fixed,", f"run {run} =\n    initWith({mode},"),), (run,))


FIXTURE = actor_fixture(
    "restart_window",
    runs=RUNS,
    fields=("w",),
    project=project,
    mutants=(
        broken("strict_window_boundary", "StrictWindowBoundary", "boundaryIsInclusiveTest"),
        broken("no_window_reset", "NoWindowReset", "restartsAfterWindowExpiresTest"),
        broken("window_only_unlimited", "WindowOnlyUnlimited", "windowOnlyDefaultsToOneRetryTest"),
        broken("zero_retries_allows_one", "ZeroRetriesAllowsOne", "zeroRetriesStopsImmediatelyTest"),
        broken("reset_without_window", "ResetWithoutWindow", "stopsAfterMaxRetriesWithoutWindowTest"),
        Mutant(
            "stop_twice",
            (
                (
                    "action stopAgain: bool = all {\n    not(w.alive),\n    w' = w,\n  }",
                    "action stopAgain: bool = stopTwice",
                ),
            ),
            ("stoppedChildStopsOnlyOnceTest",),
            violates=("deadStaysDead", "stopAgain"),
        ),
    ),
)
