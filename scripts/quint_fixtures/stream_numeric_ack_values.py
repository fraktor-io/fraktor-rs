# SPDX-License-Identifier: Apache-2.0
"""Fixture for `crates/stream/kernel/specs/interface/numeric_ack_values_contract.qnt` (Classic numeric ACK, #1898)."""

from __future__ import annotations

from quint_fixtures import Mutant, stream_fixture

FIXTURE = stream_fixture(
    "numeric_ack_values",
    runs=(
        "floatZeroAcrossKindsTest",
        "doubleFiniteAcrossKindsTest",
        "integerZeroAcrossKindsTest",
        "nanNeverAdvancesTest",
    ),
    fields=("configured", "sentElements", "completeSent", "lastReply"),
    mutants=(
        Mutant(
            name="nan_matches_nan",
            edits=(("    | Nan => false\n    | Finite(c)", "    | Nan => reply.value == Nan\n    | Finite(c)"),),
            runs=("nanNeverAdvancesTest",),
            violates=("nanNeverAdvances", "step"),
        ),
        Mutant(
            name="zeros_keep_their_sign",
            edits=(("    | _ => isZero(reply.value)\n  }", "    | _ => reply.value == configured.value\n  }"),),
            runs=("floatZeroAcrossKindsTest",),
        ),
    ),
)
