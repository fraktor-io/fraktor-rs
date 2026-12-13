"""The fixture of crates/fraktor-actor-typed/specs/actor_context_log_real_system.qnt (#2037).

Integers as numbers, and each published entry as `[level, logger, marker, hasCause]`.
"""

from __future__ import annotations

from quint_fixtures import Fixture, Mutant


def project(field: str, value: object) -> object:
    if isinstance(value, dict) and "#bigint" in value:
        return int(value["#bigint"])
    if isinstance(value, dict) and set(value) == {"level", "logger", "marker", "hasCause"}:
        return [project(field, value["level"]), value["logger"], value["marker"], value["hasCause"]]
    if isinstance(value, list):
        return [project(field, item) for item in value]
    return value


FIXTURE = Fixture(
    spec="crates/fraktor-actor-typed/specs/actor_context_log_real_system.qnt",
    out="crates/fraktor-testkit-typed/tests/actor_context_log_real_system_traces.json",
    runs=(
        "defaultInfoAndFilterTest",
        "setLoggerNamePersistsAcrossMessagesAndPostStopTest",
        "tracePublishedAtDebugAndSuppressedBelowTest",
    ),
    fields=("streamLevel", "hasCustomLogger", "customLogger", "published", "alive"),
    project=project,
    mutants=(
        # The #2037 bug itself: real-system context.log() is a NoopActorLogger.
        Mutant(
            "noop_logger",
            (
                (
                    "if (currentStreamLevel < Error or currentStreamLevel > Debug) false\n"
                    "    else if (lvl == Trace) currentStreamLevel == Debug\n"
                    "    else lvl >= Error and lvl <= Debug and lvl <= currentStreamLevel",
                    "false",
                ),
            ),
            runs=("defaultInfoAndFilterTest", "setLoggerNamePersistsAcrossMessagesAndPostStopTest"),
        ),
        # set_logger_name discards the name (the pre-fix empty stub).
        Mutant(
            "ignores_set_logger_name",
            (
                (
                    "hasCustomLogger' = true,\n    customLogger' = name,",
                    "hasCustomLogger' = hasCustomLogger,\n    customLogger' = customLogger,",
                ),
            ),
            runs=("setLoggerNamePersistsAcrossMessagesAndPostStopTest",),
        ),
        # Logger publishes without consulting EventStream::logging_filter().
        Mutant(
            "ignores_stream_level",
            (
                (
                    "if (currentStreamLevel < Error or currentStreamLevel > Debug) false\n"
                    "    else if (lvl == Trace) currentStreamLevel == Debug\n"
                    "    else lvl >= Error and lvl <= Debug and lvl <= currentStreamLevel",
                    "lvl >= Error and lvl <= Trace",
                ),
            ),
            runs=("defaultInfoAndFilterTest",),
        ),
        # The pre-#1719 behavior: Trace is never published even when stream level is Debug.
        Mutant(
            "drops_trace",
            (("else if (lvl == Trace) currentStreamLevel == Debug", "else if (lvl == Trace) false"),),
            runs=("tracePublishedAtDebugAndSuppressedBelowTest",),
        ),
    ),
)
