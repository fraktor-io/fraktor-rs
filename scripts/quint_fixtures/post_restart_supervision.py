"""The fixture of crates/actor/kernel/specs/impl/post_restart_supervision_impl.qnt."""

from __future__ import annotations

from quint_fixtures import Mutant, actor_fixture

# The runs from `init` whose failures the parent decides at once.
FIXTURE = actor_fixture(
    "post_restart_supervision",
    runs=(
        "theDefaultParentStopsTheInstalledInstanceTest",
        "customRestartUsesTheSameUidAndSkipsTheFailedInstanceHookTest",
        "retryBudgetExhaustionStopsTheCurrentInstanceTest",
        "fatalSurvivesSuccessAndNextReceiveFailureTest",
        "preRestartPanicDoesNotSetFatalTest",
        "inlinePanicResumesFatalChildWithTheChildFailureAsCauseTest",
        "causedResumeForANonfatalInstanceOnlyUnsuspendsTest",
    ),
    fields=("w",),
    # Each mutant runs `init` in one of the spec's broken modes, for the
    # runs whose observed state that mode changes.
    mutants=tuple(
        Mutant(name, (("action init = initWith(Fixed)", f"action init = initWith({mode})"),), runs)
        for name, mode, runs in (
            ("clears_fatal", "ClearsFatalOnSuccess", ("fatalSurvivesSuccessAndNextReceiveFailureTest",)),
            ("overwrites_fatal", "OverwritesFatalOnFailure", ("fatalSurvivesSuccessAndNextReceiveFailureTest",)),
            (
                "skips_final_hook",
                "SkipsFinalHook",
                ("theDefaultParentStopsTheInstalledInstanceTest", "retryBudgetExhaustionStopsTheCurrentInstanceTest"),
            ),
            (
                "resumes_fatal_without_restart",
                "ResumesFatalWithoutRestart",
                ("inlinePanicResumesFatalChildWithTheChildFailureAsCauseTest",),
            ),
            ("omits_refused_retry", "OmitsRefusedRetry", ("retryBudgetExhaustionStopsTheCurrentInstanceTest",)),
        )
    ),
)
