"""The fixture of crates/actor-typed/kernel/specs/interface/typed_stop_and_mdc_contract.qnt (#425)."""

from __future__ import annotations

from quint_fixtures import Fixture, Mutant


def number(value: object) -> object:
    if isinstance(value, dict) and "#bigint" in value:
        return int(value["#bigint"])
    return value


def project(field: str, value: object) -> object:
    # The replay sees whether the actor runs, its counters, and the MDC its logs carry.
    if field == "actor":
        return {
            "alive": value["phase"] == "running",
            "postStops": number(value["postStops"]),
            "callbackRuns": number(value["callbackRuns"]),
            "startMdc": value["startMdc"],
            "handledMdc": value["handledMdc"],
            "outsideMdc": value["outsideMdc"],
            "failureMdc": value["failureMdc"],
        }
    return value


def mutant(name: str, action: str, term: str) -> Mutant:
    # The broken action joins `step`, so the seeded simulation can take it.
    edit = ("  action step = any {\n", f"  action step = any {{\n    {action},\n")
    return Mutant(name, (edit,), (f"{action}Test",), violates=(term, action))


FIXTURE = Fixture(
    spec="crates/actor-typed/kernel/specs/interface/typed_stop_and_mdc_contract.qnt",
    out="crates/actor-testkit-typed/bundle/tests/typed_stop_and_mdc_traces.json",
    runs=(
        "poisonPillTypedTest",
        "poisonPillAnyTest",
        "poisonPillSelfTest",
        "stopCallbackTest",
        "stopCallbackAfterFailedPostStopTest",
        "initiallyStoppedTest",
        "kitPostStopTest",
        "mdcTest",
    ),
    fields=("actor",),
    project=project,
    mutants=(
        mutant("poison_pill_as_message", "bugPoisonPillAsMessage", "poisonPillIsSignal"),
        mutant(
            "callback_after_failed_post_stop", "bugCallbackAfterFailedPostStop", "callbackOnlyAfterSuccessfulPostStop"
        ),
        mutant("callback_twice", "bugCallbackTwice", "callbackAtMostOnce"),
        mutant("stopped_ignores_post_stop", "bugStoppedIgnoresPostStop", "stoppedRunsCallback"),
        mutant("mdc_not_cleared_on_return", "bugMdcNotClearedOnReturn", "mdcClearedAfterHandling"),
        mutant("failure_log_keeps_message_mdc", "bugFailureLogKeepsMessageMdc", "failureLogHasNoMessageMdc"),
        mutant("inner_mdc_wins", "bugInnerMdcWins", "outerMdcWins"),
        mutant("mdc_replaces_outer_keys", "bugMdcReplacesOuterKeys", "nestedMdcKeepsOuterKeys"),
    ),
)
