"""The fixture of crates/actor/bundle/specs/interface/escalate_supervision_contract.qnt."""

from __future__ import annotations

from quint_fixtures import Mutant, actor_fixture

# run: (mutant, the helper's fixed body, its body before #631).
MUTANTS = {
    "escalationIsPublishedOnlyWhereItIsDecidedTest": (
        "publish_before_escalate",
        "pure def beforeEscalation(x: World, child: str, cause: str): World = x",
        'pure def beforeEscalation(x: World, child: str, cause: str): World = publish(x, "error", child, cause)',
    ),
    "anEscalatedFailureKeepsTheChildsCauseTest": (
        "wrap_escalated_cause",
        "pure def escalatedCause(escalator: str, cause: str): str = cause",
        'pure def escalatedCause(escalator: str, cause: str): str = if (escalator == "p") "pWrap" else "userWrap"',
    ),
    "theUserHookRunsForEveryTopLevelEndTest": (
        "no_user_hook",
        '{ ...ended, o: { ...ended.o, hooks: ended.o.hooks.append("p") } }',
        "ended",
    ),
}


FIXTURE = actor_fixture(
    "escalate_supervision",
    runs=(*MUTANTS, "aThrowingUserDeciderStopsTheUserGuardianTest"),
    fields=("observed",),
    mutants=tuple(Mutant(name, ((fixed, broken),), (run,)) for run, (name, fixed, broken) in MUTANTS.items()),
)
