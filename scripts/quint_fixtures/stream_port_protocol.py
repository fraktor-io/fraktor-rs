# SPDX-License-Identifier: Apache-2.0
"""Fixture for `crates/fraktor-stream-kernel/specs/port_protocol.qnt`."""

from __future__ import annotations

from quint_fixtures import Fixture, Mutant


def project(_field: str, value: object) -> object:
    if isinstance(value, dict) and "#bigint" in value:
        return int(value["#bigint"])
    return value


FIXTURE = Fixture(
    spec="crates/fraktor-stream-kernel/specs/port_protocol.qnt",
    out="crates/fraktor-stream-kernel/tests/port_protocol_traces.json",
    runs=(
        "singleElementPullPushCompleteTest",
        "failAfterPendingPushDeliversElementFirstTest",
        "cancelBeforePushDeliversCancelOnlyTest",
    ),
    fields=(
        "inReady",
        "pulling",
        "pushing",
        "outReady",
        "inClosed",
        "outClosed",
        "inFailed",
        "pullsDelivered",
        "pushesDelivered",
        "completeDelivered",
        "failDelivered",
        "cancelDelivered",
    ),
    mutants=(
        Mutant(
            name="skip_pull_count",
            edits=(
                (
                    "queued' = false,\n    chasedPush' = chasedPush,\n    chasedPull' = chasedPull,\n    pullsDelivered' = pullsDelivered + 1,",
                    "queued' = false,\n    chasedPush' = chasedPush,\n    chasedPull' = chasedPull,\n    pullsDelivered' = pullsDelivered,",
                ),
            ),
            runs=("singleElementPullPushCompleteTest",),
            violates=("noPushWithoutPull", "pushOutChased"),
        ),
    ),
    project=project,
)
