"""The fixture of crates/fraktor-actor/specs/logging_filter_marker.qnt (#1160).

Every positive run of the spec. Each mutant starts the spec in one of the
broken modes its `bug*Test` runs check, and keeps the run in which the broken
mode changes what the replay sees.
"""

from __future__ import annotations

from quint_fixtures import Mutant, actor_fixture

RUNS = ("levelSweepTest", "markedAtInfoTest", "markedBelowInfoTest")


def project(field: str, value: object) -> object:
    """Integers as numbers, a set of levels as a sorted list, and each
    published event without `at`, which only the invariant reads."""
    if isinstance(value, dict) and "#bigint" in value:
        return int(value["#bigint"])
    if isinstance(value, dict) and "#set" in value:
        return sorted(project(field, item) for item in value["#set"])
    if field == "published":
        return [{key: project(key, item) for key, item in event.items() if key != "at"} for event in value]
    return value


def broken(mode: str, run: str, violates: tuple[str, str]) -> Mutant:
    """The spec run in `mode` instead of `Fixed`."""
    return Mutant(
        mode, (('pure val MODE: Mode = "Fixed"', f'pure val MODE: Mode = "{mode}"'),), (run,), violates=violates
    )


FIXTURE = actor_fixture(
    "logging_filter_marker",
    runs=RUNS,
    fields=("created", "accepts", "acceptsWithMarker", "published"),
    project=project,
    mutants=(
        broken("BugOffByOne", "levelSweepTest", ("filterFollowsLevel", "init")),
        broken("BugSetupIgnored", "levelSweepTest", ("setupBuildsTheFilter", "init")),
        broken("BugInfoUnfiltered", "markedBelowInfoTest", ("publishedPassFilter", "markedInfo")),
        broken("BugErrorDropsMarker", "markedAtInfoTest", ("publishedCarryMarker", "markedError")),
    ),
)
