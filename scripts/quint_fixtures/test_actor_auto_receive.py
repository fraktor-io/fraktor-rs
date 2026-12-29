"""The fixture of crates/actor-testkit/bundle/specs/interface/test_actor_auto_receive_contract.qnt."""

from __future__ import annotations

from quint_fixtures import Fixture, Mutant


def project(_field: str, value: object) -> object:
    if isinstance(value, dict) and "#bigint" in value:
        return int(value["#bigint"])
    return value


def with_mutation(name: str, variant: str, runs: tuple[str, ...]) -> Mutant:
    return Mutant(name, (("pure val mutation: Mutation = Correct", f"pure val mutation: Mutation = {variant}"),), runs)


FIXTURE = Fixture(
    spec="crates/actor-testkit/bundle/specs/interface/test_actor_auto_receive_contract.qnt",
    out="crates/actor-testkit/bundle/tests/test_actor_auto_receive_traces.json",
    runs=(
        "identifyIsAnsweredByTheTargetTest",
        "killStopsTheWatchedTargetTest",
        "stopLeavesTheQueueToDeadLettersTest",
        "identifyFromAnotherThreadIsAnsweredTest",
        "identifyFromAnotherThreadAfterStopIsAnsweredTest",
        "killFromAnotherThreadStopsTheWatchedTargetTest",
        "messageInHandGoesToDeadLettersTest",
        "autoPilotChainsUntilNoAutoPilotTest",
        "spawnChildWithStrategyTest",
        "watchWhenQueueNonEmptyPreservesOrderTest",
        "lastSenderReplyOrderTest",
    ),
    fields=(
        "running",
        "watched",
        "deadLetters",
        "terminated",
        "identified",
        "unidentified",
        "senderFailed",
        "lettersBeforeTerminated",
        "killErrors",
        "autoPilotHandled",
        "spawnedChildren",
        "supervisedChildren",
        "nonEmptyWatchOrdered",
        "repliedToSender",
        "repliedToFuture",
    ),
    project=project,
    mutants=(
        with_mutation(
            "identify_is_a_message",
            "QueueIdentify",
            ("identifyIsAnsweredByTheTargetTest", "stopLeavesTheQueueToDeadLettersTest"),
        ),
        with_mutation("kill_is_a_message", "QueueKill", ("killStopsTheWatchedTargetTest",)),
        with_mutation(
            "queue_is_kept",
            "KeepQueueButCount",
            (
                "identifyIsAnsweredByTheTargetTest",
                "killStopsTheWatchedTargetTest",
                "stopLeavesTheQueueToDeadLettersTest",
            ),
        ),
        with_mutation(
            "sender_enters_the_system",
            "FailSender",
            ("identifyFromAnotherThreadIsAnsweredTest", "killFromAnotherThreadStopsTheWatchedTargetTest"),
        ),
        with_mutation(
            "stopped_thread_identify_no_reply",
            "SkipStoppedThreadIdentity",
            ("identifyFromAnotherThreadAfterStopIsAnsweredTest",),
        ),
        with_mutation("in_hand_is_kept", "LoseInHandButCount", ("messageInHandGoesToDeadLettersTest",)),
        with_mutation(
            "terminated_first",
            "TerminatedFirst",
            ("killStopsTheWatchedTargetTest", "stopLeavesTheQueueToDeadLettersTest"),
        ),
        with_mutation(
            "kill_is_silent",
            "SilentKill",
            ("killStopsTheWatchedTargetTest", "killFromAnotherThreadStopsTheWatchedTargetTest"),
        ),
        with_mutation("auto_pilot_continues_after_stop", "ContinueAutoPilot", ("autoPilotChainsUntilNoAutoPilotTest",)),
        with_mutation("spawn_ignores_strategy", "IgnoreStrategy", ("spawnChildWithStrategyTest",)),
        with_mutation(
            "watch_non_empty_drops_terminated", "DropLateTerminated", ("watchWhenQueueNonEmptyPreservesOrderTest",)
        ),
        with_mutation("reply_uses_stale_sender", "UseStaleReplySender", ("lastSenderReplyOrderTest",)),
    ),
)
