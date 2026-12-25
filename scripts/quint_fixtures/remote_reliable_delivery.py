# SPDX-License-Identifier: Apache-2.0
"""Traces of ReliableDeliverySupervisor gating, reconnect, ACK filtering, and quarantine."""

from quint_fixtures import Fixture, Mutant, project_stream_value

FIXTURE = Fixture(
    spec="crates/remote/kernel/specs/interface/remote_reliable_delivery_contract.qnt",
    out="crates/remote/kernel/tests/remote_reliable_delivery_traces.json",
    runs=(
        "staleAckIgnoredTest",
        "resumeReadingIdleAndGatedTest",
        "reconnectPreservesBufferTest",
        "gateBackoffAndBailoutQuarantineTest",
        "idleSilenceAndFlushTest",
        "activeFlushWaitTest",
    ),
    fields=("st",),
    mutants=(
        Mutant(
            name="stale_ack",
            edits=(("val accept = uidMatches and cumAck <= maxSeq", "val accept = cumAck <= maxSeq"),),
            runs=("staleAckIgnoredTest",),
            violates=("staleAckIgnored", "ackFromReader"),
        ),
        Mutant(
            name="drop_buffer_on_reconnect",
            edits=(("val preserved = st.nonAcked", "val preserved = []"),),
            runs=("reconnectPreservesBufferTest",),
            violates=("reconnectPreservesBuffer", "reconnect"),
        ),
        Mutant(
            name="skip_bailout",
            edits=(
                (
                    "val overdue = and { st.writerTerminated, st.nonAcked.length() > 0, st.bailoutAt >= 0, st.nowMs >= st.bailoutAt }",
                    "val overdue = false",
                ),
            ),
            runs=("gateBackoffAndBailoutQuarantineTest",),
            violates=("bailoutEnforcesMaxGateDuration", "ungate"),
        ),
    ),
    project=project_stream_value,
)
