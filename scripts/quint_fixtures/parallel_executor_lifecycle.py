# SPDX-License-Identifier: Apache-2.0
"""The fixture of crates/actor/kernel/specs/interface/parallel_executor_lifecycle_contract.qnt (#1224, #2209).

Replays the system termination settling, reverse-order callback draining,
closed-callback rejection, and fatal delivery lifecycle runs on a real
`ActorSystem`, plus the two termination negative controls
(`BugFinishWhileActive` and `BugCompleteBeforeCallbacks`).
"""

from __future__ import annotations

from quint_fixtures import Mutant, actor_fixture

RUNS = (
    "terminationWaitsForActiveRunsAndReverseCallbacksTest",
    "closedCallbackRejectsWithOpenSlotTest",
    "fatalDeliveryLifecycleTest",
    "noFatalRestartAfterTerminatedTest",
)


def project(field: str, value: object) -> object:
    """Decode Quint `#bigint` scalars to JSON integers."""
    if isinstance(value, dict) and "#bigint" in value:
        return int(value["#bigint"])
    return value


FIXTURE = actor_fixture(
    "parallel_executor_lifecycle",
    runs=RUNS,
    fields=(
        "activeRuns",
        "endState",
        "fatalState",
        "cbClosed",
        "cbPending",
        "lastCbRan",
        "cbOrderViolation",
        "cbRunning",
        "whenTerminated",
        "lateCbAccepted",
    ),
    project=project,
    mutants=(
        Mutant("bug_finish_while_active", (), runs=("negativeBugFinishWhileActiveTest",)),
        Mutant("bug_complete_before_callbacks", (), runs=("negativeBugCompleteBeforeCallbacksTest",)),
    ),
)
