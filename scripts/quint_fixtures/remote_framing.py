# SPDX-License-Identifier: Apache-2.0
"""Fixture for `crates/remote/kernel/specs/interface/remote_framing_contract.qnt` (#2404)."""

from __future__ import annotations

from quint_fixtures import Fixture, Mutant, project_stream_value

PHASES = ("Magic", "StreamId", "Length", "Body", "Ready", "Emitting", "Closed", "Failed")
BEHINDS = ("NothingBehind", "PrefixBehind", "BodyBehind", "CompleteBehind")
MAGICS = ("", "PEKK", "AKKA", "TEST", "WRON")


def project(field: str, value: object) -> object:
    raw = project_stream_value(field, value)
    if field != "connection" or not isinstance(raw, dict):
        return raw
    prefix = [raw["p0"], raw["p1"], raw["p2"]][: raw["pLen"]]
    return {
        "accepted": ["TEST", "AKKA"] if raw["customAccepted"] else ["PEKK", "AKKA"],
        "behind": {"tag": BEHINDS[raw["behind"]], "value": {"#tup": []}},
        "count": raw["count"],
        "emitting": raw["emitting"],
        "frame": {"declared": raw["fDeclared"], "lane": raw["fLane"], "received": raw["fReceived"]},
        "inputEnded": raw["inputEnded"],
        "lane": raw["lane"],
        "lastFrame": {"declared": raw["lfDeclared"], "lane": raw["lfLane"], "received": raw["lfReceived"]},
        "magic": MAGICS[raw["magic"]],
        "magicBytes": raw["magicBytes"],
        "ownsInput": raw["ownsInput"],
        "phase": {"tag": PHASES[raw["phase"]], "value": {"#tup": []}},
        "prefix": prefix,
        "receivedByEof": raw["receivedByEof"],
    }


FIXTURE = Fixture(
    spec="crates/remote/kernel/specs/interface/remote_framing_contract.qnt",
    out="crates/remote/kernel/tests/remote_framing_traces.json",
    runs=(
        "connectionHeaderTest",
        "legacyAndCustomMagicTest",
        "rejectsWrongHeaderTest",
        "unknownStreamWaitsForFrameTest",
        "chunkedFramesTest",
        "frameLimitsTest",
        "endOfInputTest",
        "endAfterDeliveredFrameTest",
        "endDrainsCompleteFramesTest",
    ),
    fields=("connection",),
    mutants=(
        # The bug runs themselves: each takes the broken step, which the kernel refuses.
        Mutant(name="bug_emit_partial_frame", edits=(), runs=("bugEmitPartialFrameTest",)),
        Mutant(name="bug_read_during_emission", edits=(), runs=("bugReadDuringEmissionTest",)),
        Mutant(
            name="settle_at_length_only",
            edits=(
                ("action finishEmit = finishEmitWith(true, true)", "action finishEmit = finishEmitWith(false, true)"),
            ),
            runs=("endAfterDeliveredFrameTest",),
            violates=("endedInputSettles", "finishEmit"),
        ),
        Mutant(
            name="unconfigured_magic",
            edits=(
                (
                    "readMagicCodeWith(n, magicCode(magic), true, false)",
                    "readMagicCodeWith(n, magicCode(magic), false, false)",
                ),
            ),
            runs=("rejectsWrongHeaderTest",),
            violates=("acceptedConnectionMagic", "readMagic"),
        ),
        Mutant(
            name="default_magic_over_configured",
            edits=(
                (
                    "readMagicCodeWith(n, magicCode(magic), true, false)",
                    "readMagicCodeWith(n, magicCode(magic), true, true)",
                ),
            ),
            runs=("legacyAndCustomMagicTest",),
            violates=("acceptedConnectionMagic", "readMagic"),
        ),
        Mutant(name="unknown_stream", edits=(), runs=("bugRouteUnknownStreamTest",)),
        Mutant(name="discard_complete_at_eof", edits=(), runs=("bugDiscardCompleteAtEofTest",)),
        Mutant(
            name="large_limit",
            edits=(
                (
                    "pure def effectiveLimit(lane: int): int = frameLimit(lane)",
                    "pure def effectiveLimit(lane: int): int = largeMax",
                ),
            ),
            runs=("frameLimitsTest",),
            violates=("boundedFrame", "readLength"),
        ),
        Mutant(
            name="keep_input",
            edits=(("action endInput = endInputWith(true)", "action endInput = endInputWith(false)"),),
            runs=("endOfInputTest",),
            violates=("closedInputReleased", "endInput"),
        ),
    ),
    project=project,
)
