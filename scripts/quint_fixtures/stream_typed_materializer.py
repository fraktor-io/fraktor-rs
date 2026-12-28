# SPDX-License-Identifier: Apache-2.0
"""The materializer fixture of crates/stream/kernel/specs/interface/stream_typed_materializer_pubsub_contract.qnt (#257)."""

from __future__ import annotations

from quint_fixtures import Fixture, Mutant

FIXTURE = Fixture(
    spec="crates/stream/kernel/specs/interface/stream_typed_materializer_pubsub_contract.qnt",
    out="crates/stream-typed/kernel/tests/stream_typed_materializer_traces.json",
    runs=(
        "boundMaterializerAbruptTerminationTest",
        "boundMaterializerExplicitShutdownTest",
        "boundMaterializerShutdownPanickingCallbackTest",
        "boundMaterializerShutdownPanickingCallbackTwoStreamsTest",
    ),
    fields=(
        "systemAlive",
        "boundActorAlive",
        "boundMatActive",
        "boundRunningStreams",
        "boundStreamsAbruptlyFailed",
        "boundLifecycleChildAlive",
        "shutdownCallbackPanicked",
        "shutdownPanicEscaped",
        "reentrantDoubleAbrupt",
    ),
    mutants=(
        Mutant("keep_bound_streams_alive", (), ("bugKeepBoundStreamsAliveAfterActorStopTest",)),
        Mutant("reentrant_double_abrupt", (), ("bugReentrantDoubleAbruptTest",)),
        Mutant("shutdown_keeps_lifecycle_child_alive", (), ("bugShutdownKeepsLifecycleChildAliveTest",)),
        Mutant("shutdown_panic_keeps_lifecycle_child_alive", (), ("bugShutdownPanicKeepsLifecycleChildAliveTest",)),
        Mutant("shutdown_panic_stops_at_first_stream", (), ("bugShutdownPanicStopsAtFirstStreamTest",)),
        Mutant("shutdown_rethrows_hook_panic", (), ("bugShutdownRethrowsHookPanicTest",)),
    ),
)
