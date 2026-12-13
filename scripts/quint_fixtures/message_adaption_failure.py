"""The fixture of crates/fraktor-actor-typed/specs/message_adaption_failure.qnt (#2316).

Integers as numbers; statuses, handled messages and signals as strings.
"""

from __future__ import annotations

from quint_fixtures import Fixture, Mutant


def project(field: str, value: object) -> object:
    if isinstance(value, dict) and "#bigint" in value:
        return int(value["#bigint"])
    if isinstance(value, list):
        return [project(field, item) for item in value]
    return value


FIXTURE = Fixture(
    spec="crates/fraktor-actor-typed/specs/message_adaption_failure.qnt",
    out="crates/fraktor-testkit-typed/tests/message_adaption_failure_traces.json",
    runs=(
        "namedChildStopsWithoutParentTest",
        "anonymousChildStopsWithoutParentTest",
        "wrongTypeStopsNamedChildTest",
        "wrongTypeStopsAnonymousChildTest",
        "typedParentStopsUnsupervisedChildTest",
        "handledFailureKeepsChildRunningTest",
        "reenteringHandlerTellsItselfTest",
        "queuedAdaptedPrecedesReenteredTest",
        "droppedRefStillSignalsTest",
    ),
    fields=("status", "starts", "consulted", "handled", "signals"),
    project=project,
    mutants=(
        # Before #2316 a named child, created by the kernel's `actor_of`,
        # inherited its classic parent's strategy, so a failure to adapt a
        # message failed to the parent.
        Mutant(
            "named_fails_to_parent",
            (
                (
                    "  pure def failsToParent(origin: str): bool = origin == FromTyped",
                    "  pure def failsToParent(origin: str): bool = origin != Anonymous",
                ),
            ),
            runs=("namedChildStopsWithoutParentTest",),
        ),
        # The failure escapes the behavior instead of reaching it as a
        # signal, so a behavior never sees it.
        Mutant(
            "failure_skips_behavior",
            (
                (
                    "      signals' = if (delivered) signals.append(signalOf(failure)) else signals,",
                    "      signals' = signals,",
                ),
            ),
            runs=("droppedRefStillSignalsTest",),
        ),
        # The adapted message queued behind a failure that stopped the child
        # is still handled.
        Mutant(
            "handles_behind_stopped",
            (
                (
                    '    val behind = if (queuedBehind and keeps) ["adapted"] else []',
                    '    val behind = if (queuedBehind) ["adapted"] else []',
                ),
            ),
            runs=("anonymousChildStopsWithoutParentTest",),
        ),
    ),
)
