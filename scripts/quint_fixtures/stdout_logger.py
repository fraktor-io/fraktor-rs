"""The fixture of crates/actor/kernel/specs/interface/stdout_logger_contract.qnt (#1187).

The runs the replay takes are the positive runs: the `bug*Test` runs show a
defect through a `bug` argument the replay has no call for. Each mutant takes
one defect's branch on the steps the spec runs with `"none"`.
"""

from __future__ import annotations

from quint_fixtures import Mutant, actor_fixture

RUNS = ("systemLifeTest", "defaultLoggersTakeItOffTest", "defaultLoggersNamingItKeepItTest")


def project(field: str, value: object) -> object:
    """Integers as numbers, a set of levels as a sorted list; the rest as is."""
    if isinstance(value, dict) and "#bigint" in value:
        return int(value["#bigint"])
    if isinstance(value, dict) and "#set" in value:
        return sorted(project(field, item) for item in value["#set"])
    return value


FIXTURE = actor_fixture(
    "stdout_logger",
    runs=RUNS,
    fields=("subs", "level"),
    project=project,
    mutants=(
        # The end of the start-up keeps the logger subscribed.
        Mutant(
            "keep_after_start",
            (('bug == "keep_after_start"', '(bug == "none" or bug == "keep_after_start")'),),
            ("systemLifeTest",),
        ),
        # Default loggers that do not name it keep it subscribed.
        Mutant(
            "default_keeps",
            (('bug == "default_keeps"', '(bug == "none" or bug == "default_keeps")'),),
            ("defaultLoggersTakeItOffTest",),
        ),
        # Stopping the default loggers does not set it up again.
        Mutant(
            "no_resetup",
            (
                ('inLoggers or bug == "no_resetup") subs', 'inLoggers or bug == "no_resetup" or bug == "none") subs'),
                ('inLoggers or bug == "no_resetup") level', 'inLoggers or bug == "no_resetup" or bug == "none") level'),
            ),
            ("systemLifeTest",),
        ),
    ),
)
