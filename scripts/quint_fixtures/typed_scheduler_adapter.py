"""The typed scheduler traces exercise conversion and task delegation (#2272)."""

from quint_fixtures import Fixture, Mutant


def project(_field: str, observation: object) -> object:
    assert isinstance(observation, dict)
    return {name: int(value["#bigint"]) if isinstance(value, dict) else value for name, value in observation.items()}


FIXTURE = Fixture(
    spec="crates/actor-typed/kernel/specs/interface/typed_scheduler_adapter_contract.qnt",
    out="crates/actor-testkit-typed/bundle/tests/typed_scheduler_adapter_traces.json",
    fields=("seen",),
    project=project,
    runs=(
        "roundTripTest",
        "onceTest",
        "fixedDelayTest",
        "fixedRateTest",
        "failureTest",
        "fixedDelayFailureTest",
        "cancelBeforeSubmissionTest",
        "cancelAfterSubmissionTest",
        "closeTest",
        "closeAfterSubmissionTest",
        "reentryTest",
        "reentryAfterCloseTest",
        "rejectTest",
    ),
    mutants=(
        Mutant(
            "wrong_classic",
            (('action roundTrip = roundTripAs("original")', 'action roundTrip = roundTripAs("different")'),),
            ("roundTripTest",),
        ),
        Mutant(
            "wrong_rate",
            (("action complete = completeAs(task.mode, false)", 'action complete = completeAs("delay", false)'),),
            ("fixedRateTest",),
        ),
        Mutant(
            "accepts_closed_reentry",
            (("action complete = completeAs(task.mode, false)", "action complete = completeAs(task.mode, true)"),),
            ("reentryAfterCloseTest",),
        ),
    ),
)
