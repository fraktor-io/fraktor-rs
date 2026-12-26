"""The fixture of crates/actor/kernel/specs/interface/death_watch_debug_contract.qnt."""

from quint_fixtures import Mutant, actor_fixture

FIXTURE = actor_fixture(
    "death_watch_debug",
    runs=(
        "registrationChangesTest",
        "lifecycleDisabledTest",
        "supervisionOrderTest",
        "supervisionDisabledTest",
        "lifecycleRestartAndStopTest",
        "lifecycleStopWithoutChildTest",
    ),
    fields=("registration", "supervision"),
    mutants=(
        Mutant("missing_logs", (), ("missingLogsTest",)),
        Mutant("no_supervise", (), ("noSuperviseTest",)),
        Mutant("log_while_stopping", (), ("logWhileStoppingTest",)),
        Mutant("missing_lifecycle_log", (), ("missingLifecycleLogTest",)),
    ),
)
