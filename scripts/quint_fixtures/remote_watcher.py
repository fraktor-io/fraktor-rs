# SPDX-License-Identifier: Apache-2.0
"""Fixture for `crates/fraktor-remote-kernel/specs/remote_watcher.qnt` (#444)."""

from __future__ import annotations

from quint_fixtures import Fixture, Mutant

FIXTURE = Fixture(
    spec="crates/fraktor-remote-kernel/specs/remote_watcher.qnt",
    out="crates/fraktor-remote-kernel/tests/remote_watcher_traces.json",
    runs=(
        "zeroWatchedExcludedFromHeartbeatsTest",
        "singleAddressTerminatedAndQuarantineTriggerTest",
        "reReachableRecoveryBeforeQuarantineTest",
        "quarantineBlocksRecoveryTest",
        "reentrantWatchDeferredDuringPublicationAndStopRejectsTest",
    ),
    fields=(
        "watched1",
        "watched2",
        "reach1",
        "reach2",
        "emitted1",
        "emitted2",
        "stopped",
        "publishing",
        "deferredOps",
        "lastOp",
        "lastNode",
        "lastHasUid",
        "lastHeartbeatSent",
        "lastUnreachableDec",
        "lastRecoveryDec",
        "lastReentrancyDec",
        "lastRemovedLast",
        "lastTriggeredQuarantine",
    ),
    mutants=(
        Mutant(
            name="heartbeat_unwatched",
            edits=(("heartbeatTickWith(node, false)", "heartbeatTickWith(node, true)"),),
            runs=("zeroWatchedExcludedFromHeartbeatsTest",),
            violates=("zeroWatchedExcludedFromHeartbeats", "heartbeatTick"),
        ),
        Mutant(
            name="duplicate_address_terminated",
            edits=(("reapUnreachableWith(node, hasUid, false)", "reapUnreachableWith(node, hasUid, true)"),),
            runs=("singleAddressTerminatedAndQuarantineTriggerTest",),
            violates=("singleAddressTerminated", "reapUnreachable"),
        ),
        Mutant(
            name="recover_quarantined",
            edits=(("recoverReachableWith(node, false)", "recoverReachableWith(node, true)"),),
            runs=("quarantineBlocksRecoveryTest",),
            violates=("quarantineBlocksRecovery", "recoverReachable"),
        ),
        Mutant(
            name="reentrant_during_publish",
            edits=(
                (
                    "action watch(node: int): bool = watchWith(node, false)",
                    "action watch(node: int): bool = watchWith(node, true)",
                ),
            ),
            runs=("reentrantWatchDeferredDuringPublicationAndStopRejectsTest",),
            violates=("publicationSerialized", "watch"),
        ),
    ),
)
