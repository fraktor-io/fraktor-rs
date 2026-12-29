# SPDX-License-Identifier: Apache-2.0
"""The fixture of crates/actor-typed/kernel/specs/interface/behavior_or_else_contract.qnt (#1552)."""

from __future__ import annotations

from quint_fixtures import Fixture, Mutant


def project(_field: str, value: object) -> object:
    if isinstance(value, dict) and "#bigint" in value:
        return int(value["#bigint"])
    return value


FIXTURE = Fixture(
    spec="crates/actor-typed/kernel/specs/interface/behavior_or_else_contract.qnt",
    out="crates/actor-testkit-typed/bundle/tests/behavior_or_else_traces.json",
    runs=(
        "firstMatchingSequenceTest",
        "overlappingFirstMatchPriorityTest",
        "unhandledFallthroughPreservesStateTest",
        "stopHandlerHaltsBehaviorTest",
        "inFlightErrorPreservesStateTest",
    ),
    fields=(
        "alive",
        "c1",
        "c2",
        "c3",
        "lastMsg",
        "lastMatched",
        "lastInvokedCount",
        "lastReply",
        "unhandledCount",
        "inFlightErr",
        "postStopDelivered",
    ),
    project=project,
    mutants=(
        # Bug: continues invoking handler 2 on overlapping PingShared after handler 1 already matched.
        Mutant(
            "continue_after_first_match",
            (("    val sharedContinueToSecond = false", "    val sharedContinueToSecond = true"),),
            runs=("overlappingFirstMatchPriorityTest",),
        ),
        # Bug: reverses priority on overlapping PingShared so handler 2 runs instead of handler 1.
        Mutant(
            "reverse_handler_priority",
            (("    val sharedMatched = 1", "    val sharedMatched = 2"),),
            runs=("overlappingFirstMatchPriorityTest",),
        ),
        # Bug: replies Pong(1) on first Ping2 but discards matched handler's next state back to 0.
        Mutant(
            "discard_matched_next_state",
            (("    val nextC2 = replyC2", "    val nextC2 = 0"),),
            runs=("firstMatchingSequenceTest",),
        ),
        # Bug: rewinds another handler's counter to 0 when handler 2 matches.
        Mutant(
            "rewind_other_handler_state",
            (("    val nextC1AfterPing2 = c1", "    val nextC1AfterPing2 = 0"),),
            runs=("firstMatchingSequenceTest",),
        ),
        # Bug: ignores `!is_alive` when a matching handler returns stopped.
        Mutant(
            "ignore_stop_from_handler",
            (("    val aliveAfterStop1 = false", "    val aliveAfterStop1 = true"),),
            runs=("stopHandlerHaltsBehaviorTest",),
        ),
        # Bug: mutates handler 2 counter even when an in-flight ActorError occurs.
        Mutant(
            "commit_on_handler_error",
            (("    val nextC2AfterErr = c2", "    val nextC2AfterErr = c2 + 1"),),
            runs=("inFlightErrorPreservesStateTest",),
        ),
    ),
)
