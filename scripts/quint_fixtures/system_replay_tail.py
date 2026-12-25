"""The fixture of crates/actor/kernel/specs/impl/system_replay_tail_impl.qnt."""

from __future__ import annotations

from quint_fixtures import actor_fixture

FIXTURE = actor_fixture(
    "system_replay_tail",
    runs=(
        "replayTailTest",
        "suppressedTailTest",
        "nestedResumeKeepsTheStashTest",
        "stashDroppedTest",
        "droppedTailTest",
    ),
    fields=("s",),
)
