"""The fixture of crates/actor/bundle/specs/interface/pipe_to_and_forward_contract.qnt (#1545).

The runs the replay takes are the positive runs: the `bug*Test` runs show a
defect through a `bug` argument the replay has no call for. Each mutant takes
one defect's branch on the steps the spec runs with `"none"`.
"""

from __future__ import annotations

from quint_fixtures import Mutant, actor_fixture

RUNS = (
    "pipeToActorRefSuccessAndSenderTest",
    "pipeToActorRefFailureTest",
    "pipeToSelectionSuccessFailureAndSenderTest",
    "pipeToStoppedTargetDeadLettersTest",
    "forwardOnTellTest",
    "forwardOnAskWithPipeToTest",
    "stopChainHolderDeadLettersTest",
    "allActionsReachableTest",
)


def project(field: str, value: object) -> object:
    """Integers as numbers; a delivery without `via`, which the replay cannot
    tell apart (the step that sends names the route)."""
    if isinstance(value, dict) and "#bigint" in value:
        return int(value["#bigint"])
    if field == "lastDelivery":
        return {key: project(key, value[key]) for key in ("kind", "sender", "target")}
    return value


def taken(defect: str) -> tuple[str, str]:
    """The edit that takes the branch of `defect` on every step."""
    return (f'bug == "{defect}"', f'(bug == "none" or bug == "{defect}")')


FIXTURE = actor_fixture(
    "pipe_to_and_forward",
    runs=RUNS,
    fields=(
        "pipePending",
        "fwdHop",
        "lastDelivery",
        "deadLetters",
        "lastDeadLetterSender",
        "originTellReplies",
        "askCompleted",
    ),
    project=project,
    mutants=(
        # `forward` sends with the forwarding actor as the sender.
        Mutant("forward_overwrites_sender", (taken("forward_overwrites_sender"),), ("forwardOnTellTest",)),
        # A failed future sends nothing.
        Mutant("pipe_drops_failure", (taken("pipe_drops_failure"),), ("pipeToActorRefFailureTest",)),
        # A failed future sends its error without `Status.Failure`.
        Mutant("pipe_raw_failure", (taken("pipe_raw_failure"),), ("pipeToActorRefFailureTest",)),
        # A piped value goes out with no sender. Only the success branch takes it.
        Mutant(
            "pipe_drops_sender",
            (
                (
                    'val effectiveSender = if (bug == "pipe_drops_sender") NoSender else pipeSender\n    val delivery =\n'
                    "      if (targetLive) {",
                    'val effectiveSender = if (bug == "none" or bug == "pipe_drops_sender") NoSender else pipeSender\n'
                    "    val delivery =\n      if (targetLive) {",
                ),
            ),
            ("pipeToActorRefSuccessAndSenderTest",),
        ),
    ),
)
