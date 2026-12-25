# SPDX-License-Identifier: Apache-2.0
"""Fixture for `crates/remote/kernel/specs/interface/remote_idle_shutdown_contract.qnt` (#443)."""

from __future__ import annotations

from quint_fixtures import Fixture, Mutant

FIXTURE = Fixture(
    spec="crates/remote/kernel/specs/interface/remote_idle_shutdown_contract.qnt",
    out="crates/remote/kernel/tests/remote_idle_shutdown_traces.json",
    runs=(
        "idleStopAndResumeTest",
        "idleQuarantineTest",
        "quarantineRemovalTest",
        "abortRearmTest",
        "unknownPeerRemovalTest",
        "transportStreamsTimeoutTest",
        "transportSchedulerUnavailableTest",
        "delayedTimerDeliveryTest",
        "delayedTimerStopAndResumeTest",
        "quarantinedEchoControlRestartTest",
    ),
    fields=(
        "lastUsed",
        "now",
        "lastTraffic",
        "ordinary",
        "control",
        "killSwitch",
        "idleNext",
        "stopNext",
        "peerUid",
        "quarantined",
        "compression",
        "tPhase",
        "pending",
        "timeoutArmed",
        "tsCount",
    ),
    mutants=(
        Mutant(
            name="traffic_keeps_idle",
            edits=(
                (
                    "now' = now, lastUsed' = now, lastTraffic' = now,",
                    "now' = now, lastUsed' = lastUsed, lastTraffic' = now,",
                ),
            ),
            runs=("idleStopAndResumeTest",),
            violates=("idleStopRespectsTraffic", "fireTimers"),
        ),
        Mutant(
            name="removal_leaks_idle_timer",
            edits=(
                (
                    "ordinary' = \"removed\", control' = \"removed\", killSwitch' = false, idleNext' = -1,",
                    "ordinary' = \"removed\", control' = \"removed\", killSwitch' = false, idleNext' = idleNext,",
                ),
            ),
            runs=("unknownPeerRemovalTest",),
            violates=("removedHasNoTimers", "removeUnused"),
        ),
        Mutant(
            name="stale_timeout_reshuts_transport",
            edits=(
                (
                    'if (tPhase == "draining") beginTransportShutdown',
                    'if (tPhase == "draining" or tPhase == "shutting_down") beginTransportShutdown',
                ),
            ),
            runs=("transportStreamsTimeoutTest",),
            violates=("transportShutdownAtMostOnce", "streamsTimeout"),
        ),
        Mutant(
            name="delayed_timer_fixed_rate",
            edits=(
                (
                    "idleNext' = if (abort) -1 else if (idleRuns) t + INTERVAL else idleNext,",
                    "idleNext' = if (abort) -1 else if (idleRuns) idleNext + INTERVAL else idleNext,",
                ),
            ),
            runs=("delayedTimerDeliveryTest",),
            violates=("timersInFuture", "fireTimers"),
        ),
        Mutant(
            name="quarantine_keeps_compression",
            edits=(
                (
                    "peerUid' = peerUid, quarantined' = quarantined.union(Set(peerUid)), compression' = compression.exclude(Set(peerUid)),",
                    "peerUid' = peerUid, quarantined' = quarantined.union(Set(peerUid)), compression' = compression,",
                ),
            ),
            runs=("quarantineRemovalTest",),
            violates=("quarantinedHasNoCompression", "quarantine"),
        ),
    ),
)
