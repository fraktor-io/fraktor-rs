"""The fixture of crates/actor/testkit-typed/specs/interface/logging_event_message_contract.qnt (#1408)."""

from __future__ import annotations

from quint_fixtures import Fixture, Mutant


def tags(_field: str, value: object) -> object:
    """A sum type becomes its tag, so the replay reads plain names."""
    if isinstance(value, dict):
        if set(value) == {"tag", "value"}:
            return value["tag"]
        return {field: tags(field, item) for field, item in value.items()}
    return value


FIXTURE = Fixture(
    spec="crates/actor/testkit-typed/specs/interface/logging_event_message_contract.qnt",
    out="crates/actor/testkit-typed/tests/logging_event_message_traces.json",
    runs=("onlyAnErrorLeavesOutNoCauseTest", "infoAndDebugFormatNullTest", "missingEmptyAndNullStayApartTest"),
    fields=("check",),
    project=tags,
    mutants=(
        # A warning leaves out a cause named NoCause, as only an error does.
        Mutant(
            "warning_leaves_out_no_cause",
            (
                (
                    "      else if (event.cause != Absent) event.causeMessage",
                    "      else if (event.cause == Real) event.causeMessage",
                ),
            ),
            runs=("onlyAnErrorLeavesOutNoCauseTest",),
            violates=("warningTakesAnyCauseMessage", "step"),
        ),
        # Before #1408: a missing error message was the text null.
        Mutant(
            "missing_error_converted_to_null",
            (
                (
                    "      else if (event.cause == Real) event.causeMessage\n      else Missing\n    | Warning",
                    "      else if (event.cause == Real) event.causeMessage\n      else Null\n    | Warning",
                ),
            ),
            runs=("onlyAnErrorLeavesOutNoCauseTest",),
            violates=("errorTakesRealCauseMessage", "step"),
        ),
        # The contained text and the pattern read a missing message as null.
        Mutant(
            "missing_read_as_null_in_matching",
            (
                (
                    "pure def orEmpty(text: Text): Text = if (text == Missing) Empty else text",
                    "pure def orEmpty(text: Text): Text = if (text == Missing) Null else text",
                ),
            ),
            runs=("missingEmptyAndNullStayApartTest",),
            violates=("textAndPatternReadMissingAsEmpty", "step"),
        ),
        # A custom predicate sees a missing message as empty text.
        Mutant(
            "custom_sees_missing_as_empty",
            (("    | IsMissing => text == Missing", "    | IsMissing => orEmpty(text) == Missing"),),
            runs=("missingEmptyAndNullStayApartTest",),
            violates=("textAndPatternReadMissingAsEmpty", "step"),
        ),
    ),
)
