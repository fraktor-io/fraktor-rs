"""Traces for standalone typed AskPattern request, reply, timeout, drop, and error lifecycle."""

from quint_fixtures import Fixture, Mutant


def project(field: str, value: object) -> object:
    if isinstance(value, dict) and "#bigint" in value:
        return int(value["#bigint"])
    return value


FIXTURE = Fixture(
    spec="crates/actor-typed/kernel/specs/interface/typed_ask_pattern_contract.qnt",
    out="crates/actor-typed-testkit/bundle/tests/typed_ask_pattern_traces.json",
    fields=("targetAlive", "askState", "tempAlive", "deadLetters", "sentRequests"),
    project=project,
    runs=(
        "happyReplyTest",
        "timeoutAndLateReplyTest",
        "statusErrorReplyTest",
        "terminatedTargetTest",
        "zeroTimeoutTest",
        "dropFutureDoesNotCancelTest",
    ),
    mutants=(
        Mutant(
            "late_reply_swallowed",
            (("action lateReply = lateReplyAs(true)", "action lateReply = lateReplyAs(false)"),),
            ("timeoutAndLateReplyTest",),
            violates=("deadLettersMatchUndeliverable", "lateReply"),
        ),
        Mutant(
            "zero_timeout_not_sent",
            (("action askZeroTimeout = askZeroTimeoutAs(true)", "action askZeroTimeout = askZeroTimeoutAs(false)"),),
            ("zeroTimeoutTest",),
            violates=("zeroTimeoutStillSends", "askZeroTimeout"),
        ),
    ),
)
