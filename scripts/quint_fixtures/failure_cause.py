"""The fixture of crates/actor/kernel/specs/interface/failure_cause_contract.qnt."""

from __future__ import annotations

from quint_fixtures import Mutant, actor_fixture

RUNS = (
    "restartHandsTheThrownValueToTheHooksTest",
    "aFailedPostRestartWrapsTheRestartCauseTest",
    "escalateHandsTheSameValueUpAndToTheSurvivorTest",
    "aThrowingDeciderEscalatesItsOwnValueTest",
    "preRestartRepliesToFailingSenderTest",
    "postStopRepliesToFailingSenderTest",
)

# Each mutant runs `init` in one of the spec's broken modes, for the runs
# whose observed causes that mode changes.
FIXTURE = actor_fixture(
    "failure_cause",
    runs=RUNS,
    fields=("w",),
    mutants=tuple(
        Mutant(name, (("action init = initWith(Fixed)", f"action init = initWith({mode})"),), runs)
        for name, mode, runs in (
            ("kind_only", "KindOnly", ("restartHandsTheThrownValueToTheHooksTest",)),
            ("drops_original", "DropsOriginal", ("aFailedPostRestartWrapsTheRestartCauseTest",)),
            ("post_restart_without_cause", "PostRestartWithoutCause", ("restartHandsTheThrownValueToTheHooksTest",)),
            # #1542: the hooks lose the sender of the failing message.
            (
                "clears_sender_before_pre_restart",
                "ClearsSenderBeforePreRestart",
                ("preRestartRepliesToFailingSenderTest",),
            ),
            ("clears_sender_before_post_stop", "ClearsSenderBeforePostStop", ("postStopRepliesToFailingSenderTest",)),
        )
    ),
    project=lambda field, value: {"seen": value["seen"]},
)
