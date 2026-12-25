# SPDX-License-Identifier: Apache-2.0
"""Fixture for `crates/stream/kernel/specs/interface/io_tcp_contract.qnt` (#708)."""

from quint_fixtures import Mutant, stream_fixture

FIXTURE = stream_fixture(
    "io_tcp",
    fields=("st",),
    runs=(
        "halfCloseAfterWriteAckTest",
        "peerClosedDuringPendingCloseTest",
        "fullCloseCancelDuringWriteDefersCloseTest",
        "upstreamFinishThenCancelSendsCloseTest",
        "fullCloseTest",
        "upstreamFinishBeforeConnectTest",
        "downstreamCancelThenUpstreamFinishTest",
        "failureAbortsConnectionTest",
        "connectFailureFailsPromiseTest",
        "remoteAbortFailsStageTest",
    ),
    mutants=(
        Mutant(
            name="premature_close_in_flight",
            edits=(
                (
                    "else if (st.writeInFlight == 1)\n"
                    "      st' = { ...st, upstreamFinished: true, closePending: true }",
                    "else if (st.writeInFlight == 1)\n"
                    "      st' = { ...st, upstreamFinished: true, sentClose: upstreamFinishCommand(st.downstreamClosed, st.halfClose) }",
                ),
            ),
            runs=("halfCloseAfterWriteAckTest",),
        ),
        Mutant(
            name="confirmed_close_in_full_close",
            edits=(
                (
                    "pure def upstreamFinishCommand(downstreamClosed: bool, halfClose: bool): int =\n"
                    "    if (downstreamClosed or not(halfClose)) 2 else 1",
                    "pure def upstreamFinishCommand(downstreamClosed: bool, halfClose: bool): int =\n"
                    "    if (downstreamClosed) 2 else 1",
                ),
            ),
            runs=("fullCloseTest",),
        ),
        Mutant(
            name="connect_fail_keeps_promise_pending",
            edits=(
                (
                    "action connectFails: bool = all {\n"
                    "    not(terminal), st.connection == 0,\n"
                    "    st' = { ...st, failed: true, promise: 2, promiseCompletions: st.promiseCompletions + 1 },\n"
                    "  }",
                    "action connectFails: bool = all {\n"
                    "    not(terminal), st.connection == 0,\n"
                    "    st' = { ...st, failed: true },\n"
                    "  }",
                ),
            ),
            runs=("connectFailureFailsPromiseTest",),
        ),
    ),
)
