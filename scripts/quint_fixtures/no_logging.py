"""The fixture of crates/actor/bundle/specs/interface/no_logging_contract.qnt (#1777).

The positive runs verify that NoLogging disables all log levels, emits zero
events, performs zero formatting evaluations, and keeps MDC empty. Each mutant
activates one defect branch on the steps the spec runs with `"none"`.
"""

from __future__ import annotations

from quint_fixtures import Mutant, actor_fixture

RUNS = ("allLevelsDisabledTest", "logEveryLevelNoOpTest")


def project(field: str, value: object) -> object:
    """Integers as numbers, a set of levels as a sorted list; the rest as is."""
    if isinstance(value, dict) and "#bigint" in value:
        return int(value["#bigint"])
    if isinstance(value, dict) and "#set" in value:
        return sorted(project(field, item) for item in value["#set"])
    return value


FIXTURE = actor_fixture(
    "no_logging",
    runs=RUNS,
    fields=("enabledLevels", "publishedCount", "formatEvaluations", "mdcEmpty"),
    project=project,
    mutants=(
        Mutant(
            "enables_error",
            (('bug == "enables_error"', '(bug == "none" or bug == "enables_error")'),),
            ("allLevelsDisabledTest",),
        ),
        Mutant(
            "emits_event",
            (('bug == "emits_event"', '(bug == "none" or bug == "emits_event")'),),
            ("logEveryLevelNoOpTest",),
        ),
        Mutant(
            "formats_args",
            (('bug == "formats_args"', '(bug == "none" or bug == "formats_args")'),),
            ("logEveryLevelNoOpTest",),
        ),
    ),
)
