"""The fixture of crates/actor/kernel/specs/interface/ask_deadline_delivery_contract.qnt (#1501).

Positive runs exercise ask deadline delivery when blocking `function_ref`
watchers and piped recipients exceed the core pool size. The mutant takes the
fixed 2-worker pool defect on `submitFastAsk` so the MBT replay proves the real
implementation rejects starvation.
"""

from __future__ import annotations

from quint_fixtures import Mutant, actor_fixture

RUNS = (
    "fastAskDeliveredWhileTwoWatchersBlockTest",
    "fastAskDeliveredWhileWatcherAndPipeBlockTest",
    "threeBlockedAndTwoFastAsksAllProgressTest",
    "idleWorkerReusedAndExcessRetiredTest",
)


def project(_field: str, value: object) -> object:
    if isinstance(value, dict) and "#bigint" in value:
        return int(value["#bigint"])
    return value


FIXTURE = actor_fixture(
    "ask_deadline_delivery",
    runs=RUNS,
    fields=("submittedBlocked", "startedBlocked", "finishedBlocked", "submittedFast", "deliveredFast"),
    project=project,
    mutants=(
        Mutant(
            "fixed_pool_starves_fast_ask",
            (("action submitFastAsk: bool = submitFast(false)", "action submitFastAsk: bool = submitFast(true)"),),
            ("fastAskDeliveredWhileWatcherAndPipeBlockTest",),
            violates=("fastDeliveryNeverStarved", "submitFastAsk"),
        ),
    ),
)
