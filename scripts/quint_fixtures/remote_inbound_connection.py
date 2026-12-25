# SPDX-License-Identifier: Apache-2.0
"""Replay Artery inbound connection framing, envelope drop/continue, signed literals, and control replies."""

from quint_fixtures import Fixture, Mutant, project_stream_value

FIXTURE = Fixture(
    spec="crates/remote/kernel/specs/interface/remote_inbound_connection_contract.qnt",
    out="crates/remote/kernel/tests/remote_inbound_connection_traces.json",
    runs=(
        "decodeFailureDropsAndContinuesTest",
        "endOfInputTest",
        "signedLiteralLengthInConnectionTest",
        "handshakeReplyAlwaysUsesControlStreamTest",
    ),
    fields=("conn",),
    mutants=(
        Mutant(name="disconnect_on_decode_failure", edits=(), runs=("bugDisconnectOnDecodeFailureTest",)),
        Mutant(
            name="disconnect_on_control_decode_failure", edits=(), runs=("bugDisconnectOnControlDecodeFailureTest",)
        ),
        Mutant(name="stop_reading_after_drop", edits=(), runs=("bugStopReadingAfterDropTest",)),
        Mutant(name="stop_reading_after_control_drop", edits=(), runs=("bugStopReadingAfterControlDropTest",)),
        Mutant(name="accept_unsigned_literal_length", edits=(), runs=("bugAcceptUnsignedLiteralLengthTest",)),
        Mutant(name="reply_on_request_lane", edits=(), runs=("bugReplyOnRequestLaneTest",)),
    ),
    project=project_stream_value,
)
