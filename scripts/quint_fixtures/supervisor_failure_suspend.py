"""The fixture of crates/fraktor-actor/specs/supervisor_failure_suspend.qnt."""

from quint_fixtures import Mutant, actor_fixture

FIXTURE = actor_fixture(
    "supervisor_failure_suspend",
    runs=("deciderStartsDuringSuspendTest", "descendantsSuspendBeforeDecisionTest"),
    fields=("s",),
    mutants=(
        Mutant(
            "processes_while_suspended",
            (("val delivered = not(s.workerSuspended)", "val delivered = true"),),
            ("descendantsSuspendBeforeDecisionTest",),
            violates=("noPongWhileSuspended", "pingWhileSuspended"),
        ),
    ),
)
