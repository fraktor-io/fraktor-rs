"""The fixture of crates/actor/bundle/specs/interface/tracing_logger_message_contract.qnt (#1408)."""

from __future__ import annotations

from quint_fixtures import Mutant, actor_fixture


def tags(_field: str, value: object) -> object:
    """A sum type becomes its tag, so the replay reads plain names."""
    if isinstance(value, dict):
        if set(value) == {"tag", "value"}:
            return value["tag"]
        return {field: tags(field, item) for field, item in value.items()}
    return value


FIXTURE = actor_fixture(
    "tracing_logger_message",
    runs=("errorTakesTheRealCauseMessageTest", "warningTakesAnyCauseMessageTest", "infoAndDebugWriteNullTest"),
    fields=("line",),
    project=tags,
    mutants=(
        # Before #1408: a missing message was logged as empty text.
        Mutant(
            "missing_message_logged_empty",
            (("    | Missing => LoggedNull", "    | Missing => LoggedEmpty"),),
            runs=("errorTakesTheRealCauseMessageTest",),
            violates=("infoAndDebugWriteNull", "step"),
        ),
        # An error without a message is logged without its cause's message.
        Mutant(
            "error_ignores_cause_message",
            (("      else if (event.cause == Real) event.causeMessage", "      else if (false) event.causeMessage"),),
            runs=("errorTakesTheRealCauseMessageTest",),
            violates=("errorTakesRealCauseMessage", "step"),
        ),
        # A warning without a message is logged without its cause's message.
        Mutant(
            "warning_ignores_cause_message",
            (("      else if (event.cause != Absent) event.causeMessage", "      else if (false) event.causeMessage"),),
            runs=("warningTakesAnyCauseMessageTest",),
            violates=("warningTakesAnyCauseMessage", "step"),
        ),
    ),
)
