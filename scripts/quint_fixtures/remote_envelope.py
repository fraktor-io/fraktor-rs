# SPDX-License-Identifier: Apache-2.0
"""Fixture for `crates/remote/kernel/specs/interface/remote_envelope_contract.qnt` (#2404).

`literalAndCompressedHeadersTest` binds its wires in a block, which the run parser does not
read, and `bufferCopyTest` has no actions; `envelope_buffer_spec.rs` covers both.
"""

from __future__ import annotations

from quint_fixtures import Fixture, Mutant, project_stream_value

FIXTURE = Fixture(
    spec="crates/remote/kernel/specs/interface/remote_envelope_contract.qnt",
    out="crates/remote/kernel/tests/remote_envelope_traces.json",
    runs=(
        "fixedOffsetsAndMixedTagsTest",
        "metadataAndDeferredInputTest",
        "rejectShortOrFutureHeaderTest",
        "protobufControlLayoutsTest",
        "rejectMalformedSectionsTest",
        "rejectNegativeLiteralLengthTest",
        "closeInFlightTest",
    ),
    fields=("decoder",),
    mutants=(
        # The bug runs themselves: each takes the broken step, which the kernel refuses.
        Mutant(name="bug_decode_short_header", edits=(), runs=("bugDecodeShortHeaderTest",)),
        Mutant(name="bug_decode_wrong_wire_type", edits=(), runs=("bugDecodeWrongWireTypeTest",)),
        Mutant(name="bug_replace_input_during_callback", edits=(), runs=("bugReplaceInputDuringCallbackTest",)),
        # accept_future_version and accept_negative_literal edit a definition the invariant itself
        # uses (highestVersion, longestReadableLiteral), so they carry no `violates`: the replay
        # rejects them, and Apalache rejects the same behavior with mutantFixedStep x
        # fixedHeaderAdmitted and mutantNegativeLiteralStep x payloadAdmitted.
        Mutant(
            name="accept_future_version",
            edits=(("pure val highestVersion = 0", "pure val highestVersion = 1"),),
            runs=("rejectShortOrFutureHeaderTest",),
        ),
        Mutant(
            name="truncate_uid",
            edits=(("action decode = decodeWith(true, true, true)", "action decode = decodeWith(true, true, false)"),),
            runs=("fixedOffsetsAndMixedTagsTest",),
            violates=("fixedHeaderPreserved", "decode"),
        ),
        Mutant(
            name="accept_negative_literal",
            edits=(("pure val longestReadableLiteral = 32767", "pure val longestReadableLiteral = 65535"),),
            runs=("rejectNegativeLiteralLengthTest",),
        ),
        # The ACK row of requiredOuter reads `version` as length-delimited, so the decoder
        # rejects a conforming ACK; conformingControlAccepted lists that layout independently.
        Mutant(
            name="wrong_ack_layout",
            edits=(("else Set(addressKey, varint(2))", "else Set(addressKey, lengthDelimited(2))"),),
            runs=("protobufControlLayoutsTest",),
            violates=("conformingControlAccepted", "decode"),
        ),
        Mutant(
            name="keep_buffer",
            edits=(("action closeDecoder = closeWith(true)", "action closeDecoder = closeWith(false)"),),
            runs=("closeInFlightTest",),
            violates=("stoppedBufferReleased", "closeDecoder"),
        ),
    ),
    project=project_stream_value,
)
