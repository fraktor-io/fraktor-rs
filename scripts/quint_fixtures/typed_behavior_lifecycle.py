"""The fixture of crates/actor-typed/kernel/specs/interface/typed_behavior_lifecycle_contract.qnt (#2297)."""

from __future__ import annotations

from quint_fixtures import Fixture, Mutant


def number(value: object) -> object:
    if isinstance(value, dict) and "#bigint" in value:
        return int(value["#bigint"])
    return value


def project(field: str, value: object) -> object:
    # The replay sees whether the actor runs and what its counters say.
    if field == "actor":
        counters = ("factoryCalls", "postStops", "handled", "unhandled")
        return {"alive": value["phase"] == "running", **{name: number(value[name]) for name in counters}}
    return value


FIXTURE = Fixture(
    spec="crates/actor-typed/kernel/specs/interface/typed_behavior_lifecycle_contract.qnt",
    out="crates/actor-testkit-typed/bundle/tests/typed_behavior_lifecycle_traces.json",
    runs=(
        "nestedSetupStartsOnceTest",
        "initialSameRejectedTest",
        "initialUnhandledRejectedTest",
        "initialStoppedTest",
        "setupStoppedTest",
        "factoryPanicLeavesDeferredTest",
        "setupSameKeepsReceiveTest",
        "emptyAndIgnoreTest",
        "ignoreSwallowsTest",
        "handlerFactoryPanicTest",
        "handlerSetupStoppedTest",
        "factoryReentersTest",
    ),
    fields=("actor",),
    project=project,
    mutants=(
        Mutant("undefer_on_stop", (), ("bugUndeferOnStopTest",)),
        Mutant("initial_same_accepted", (), ("bugInitialSameAcceptedTest",)),
        Mutant("stopped_skips_post_stop", (), ("bugStoppedSkipsPostStopTest",)),
        Mutant("empty_ignores", (), ("bugEmptyIgnoresTest",)),
    ),
)
