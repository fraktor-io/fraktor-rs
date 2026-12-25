# SPDX-License-Identifier: Apache-2.0
"""Fixture for `crates/stream/kernel/specs/interface/numeric_ack_rounding_contract.qnt` (Classic numeric ACK, #1898)."""

from __future__ import annotations

from quint_fixtures import Mutant, stream_fixture

FIXTURE = stream_fixture(
    "numeric_ack_rounding",
    runs=("directlyRoundedFloatAcknowledgesTest",),
    fields=("sentElements", "completeSent", "lastReply"),
    mutants=(
        Mutant(
            name="round_through_double",
            edits=(
                (
                    "pure def acknowledges(reply: int): bool = reply == roundToGrid(CONFIGURED_LONG, FLOAT_SPACING)",
                    "pure def acknowledges(reply: int): bool =\n"
                    "    reply == roundToGrid(roundToGrid(CONFIGURED_LONG, DOUBLE_SPACING), FLOAT_SPACING)",
                ),
            ),
            violates=("onlyTheDirectlyRoundedReplyAdvances", "step"),
        ),
    ),
)
