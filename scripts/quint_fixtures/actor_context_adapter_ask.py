"""The fixture of crates/actor-typed/kernel/specs/interface/actor_context_adapter_ask_contract.qnt (#1334)."""

from __future__ import annotations

from quint_fixtures import Fixture, Mutant


def project(_field: str, value: object) -> object:
    if isinstance(value, dict) and "#bigint" in value:
        return int(value["#bigint"])
    if isinstance(value, list):
        return [project(_field, item) for item in value]
    return value


FIXTURE = Fixture(
    spec="crates/actor-typed/kernel/specs/interface/actor_context_adapter_ask_contract.qnt",
    out="crates/actor-testkit-typed/bundle/tests/actor_context_adapter_ask_traces.json",
    runs=(
        "messageAdapterOverwriteTest",
        "spawnAdapterEffectsOrderTest",
        "askRespondAndRejectDoubleCompleteTest",
        "askTimeoutAndZeroTimeoutRejectedTest",
    ),
    fields=(
        "adapterA",
        "adapterB",
        "sharedRefCreated",
        "lastAdapted",
        "askCount",
        "completedAsks",
        "rejectedZeroTimeouts",
        "rejectedDoubleCompletions",
        "effects",
        "lastClass",
        "lastAskId",
    ),
    project=project,
    mutants=(
        # A broken registration that keeps the first adapter instead of
        # replacing it when the same class is registered again.
        Mutant(
            "keeps_first_adapter",
            (
                (
                    'adapterA\' = if (cls == "A") nextFnId else adapterA,',
                    'adapterA\' = if (cls == "A" and adapterA == 0) nextFnId else adapterA,',
                ),
            ),
            runs=("messageAdapterOverwriteTest",),
        ),
        # A broken ask effect that increments completedAsks even on a second
        # completion attempt instead of rejecting it.
        Mutant(
            "allows_double_complete",
            (
                (
                    "completedAsks' = completedAsks,\n    rejectedZeroTimeouts' = rejectedZeroTimeouts,\n    rejectedDoubleCompletions' = rejectedDoubleCompletions + 1,",
                    "completedAsks' = completedAsks + 1,\n    rejectedZeroTimeouts' = rejectedZeroTimeouts,\n    rejectedDoubleCompletions' = rejectedDoubleCompletions,",
                ),
            ),
            runs=("askRespondAndRejectDoubleCompleteTest", "askTimeoutAndZeroTimeoutRejectedTest"),
            violates=("askOneShotConsistent", "rejectDoubleCompleteAsk"),
        ),
    ),
)
