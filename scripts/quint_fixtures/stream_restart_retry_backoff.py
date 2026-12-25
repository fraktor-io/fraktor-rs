# SPDX-License-Identifier: Apache-2.0
"""Fixture for `crates/stream/kernel/specs/interface/restart_retry_backoff_contract.qnt` (#1893).

The RetryFlow runs are replayed on `RetryFlowCoordinator`; the restart runs wait for
`RestartSource` / `RestartFlow` / `RestartSink`, which need sub-stream inlets and outlets
(#1895).
"""

from __future__ import annotations

from quint_fixtures import Fixture, Mutant


def project(_field: str, value: object) -> object:
    if isinstance(value, dict) and "#bigint" in value:
        return int(value["#bigint"])
    return value


FIXTURE = Fixture(
    spec="crates/stream/kernel/specs/interface/restart_retry_backoff_contract.qnt",
    out="crates/stream/kernel/tests/restart_retry_backoff_traces.json",
    runs=("retryFlowBackoffAndFinishTest", "retrySpuriousInnerPushFailsTest"),
    fields=("elemInProgress", "retryNo", "extUpstreamClosed", "retryStageFailed", "retryStageCompleted"),
    mutants=(
        Mutant(
            name="complete_in_progress",
            edits=(("    retryStageCompleted' = not(elemInProgress),", "    retryStageCompleted' = true,"),),
            runs=("retryFlowBackoffAndFinishTest",),
            violates=("extFinishWaitsForInProgressRetry", "retryExternalUpstreamFinish"),
        ),
    ),
    project=project,
)
