"""The fixture of crates/fraktor-actor-typed/specs/typed_actor_adapter_receive.qnt (#2321)."""

from __future__ import annotations

from quint_fixtures import Fixture, Mutant

FIXTURE = Fixture(
    spec="crates/fraktor-actor-typed/specs/typed_actor_adapter_receive.qnt",
    out="crates/fraktor-testkit-typed/tests/typed_actor_adapter_receive_traces.json",
    runs=(
        "sameKeepsTheBehaviorTest",
        "unhandledKeepsTheBehaviorTest",
        "deferredIsBuiltTest",
        "signalBeforeTheNextMessageTest",
        "loggerNameBeforeFirstLogTest",
        "defaultLoggerTest",
        "childReceivesTest",
        "erasedPayloadTest",
    ),
    fields=(
        "behaviorVersion",
        "lastHandledBy",
        "lastOrder",
        "unhandledCount",
        "lastLogger",
        "childDelivered",
        "payload",
    ),
    mutants=(
        Mutant(
            "empty_decline",
            (("    val preserveDecline = true", "    val preserveDecline = false"),),
            runs=("erasedPayloadTest",),
        ),
        # Bug: the actor takes a message before the supervisor signals that
        # wait, handling them only at their own notice (a fast path that
        # skips the drain).
        Mutant(
            "message_before_pending_signals",
            (("    val drainsBeforeMessage = true", "    val drainsBeforeMessage = false"),),
            runs=("signalBeforeTheNextMessageTest",),
        ),
        # Bug: `same` moves the actor on to a rebuilt behavior instead of
        # keeping the one it runs.
        Mutant(
            "same_replaces_the_behavior",
            (
                (
                    "    if (keepsCurrent(result)) version else version + 1",
                    '    if (result == "unhandled") version else version + 1',
                ),
            ),
            runs=("sameKeepsTheBehaviorTest",),
        ),
        # Bug: `unhandled` moves the actor on instead of keeping its behavior.
        Mutant(
            "unhandled_replaces_the_behavior",
            (
                (
                    "    if (keepsCurrent(result)) version else version + 1",
                    '    if (result == "same") version else version + 1',
                ),
            ),
            runs=("unhandledKeepsTheBehaviorTest",),
        ),
        # Bug: the logger made on first use drops a name set before that use.
        Mutant(
            "logger_drops_name_set_before_first_use",
            (("    val keepsNameOnFirstUse = true", "    val keepsNameOnFirstUse = false"),),
            runs=("loggerNameBeforeFirstLogTest",),
        ),
        # Bug: the reference `spawn` returns loses the child's messages.
        Mutant(
            "child_reference_loses_messages",
            (("    val childGetsMessage = true", "    val childGetsMessage = false"),),
            runs=("childReceivesTest",),
        ),
    ),
)
