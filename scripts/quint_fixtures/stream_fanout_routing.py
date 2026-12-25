# SPDX-License-Identifier: Apache-2.0
"""Traces of the Broadcast, Balance, Partition, and WireTap junctions."""

from __future__ import annotations

from quint_fixtures import Fixture, Mutant


def project(_field: str, value: object) -> object:
    if isinstance(value, dict) and "#bigint" in value:
        return int(value["#bigint"])
    return value


FIXTURE = Fixture(
    spec="crates/stream/kernel/specs/interface/fanout_routing_contract.qnt",
    out="crates/stream/kernel/tests/fanout_routing_traces.json",
    runs=(
        "broadcastSyncPullPushTest",
        "broadcastNonEagerCancelContinuesTest",
        "balanceWaitForAllReleasesOnCancelTest",
        "partitionOobFailsStageTest",
        "wireTapIgnoresTapCancelTest",
    ),
    fields=("out0Open", "out1Open", "out0Pulled", "out1Pulled", "inPulled", "stageState"),
    mutants=(
        Mutant(
            name="bug_runs",
            edits=(),
            runs=(
                "bugBroadcastPullsWithOneMissingTest",
                "bugBroadcastIgnoresEagerCancelTest",
                "bugBalanceDropsWaitForAllTest",
                "bugWireTapCancelsMainTest",
            ),
        ),
        Mutant(
            name="pull_with_one_missing",
            edits=(
                (
                    "    out0EverPulled' = true,\n    out1EverPulled' = out1EverPulled,\n"
                    "    inPulled' = if (not(out1Open) or out1Pulled) true else inPulled,",
                    "    out0EverPulled' = true,\n    out1EverPulled' = out1EverPulled,\n    inPulled' = true,",
                ),
            ),
            runs=("broadcastSyncPullPushTest",),
            violates=("bcastNeverPullsBeforeAllRunningPulled", "bcastPull0"),
        ),
    ),
    project=project,
)
