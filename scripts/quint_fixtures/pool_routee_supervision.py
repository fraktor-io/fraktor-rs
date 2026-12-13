"""The fixture of crates/fraktor-actor/specs/pool_routee_supervision.qnt."""

from quint_fixtures import Mutant, actor_fixture

FIXTURE = actor_fixture(
    "pool_routee_supervision",
    runs=(
        "poolEscalatesTest",
        "customRestartTest",
        "customStopRemovesAndStopsRouterTest",
        "suppliedDirectEscalatesTest",
        "suppliedFromConfigEscalatesTest",
    ),
    fields=("pool",),
    mutants=(
        Mutant("restart_in_pool", (), ("restartInPoolTest",)),
        Mutant("grown_restarts_alone", (), ("grownRestartsAloneTest",)),
        Mutant("custom_restart_escalates", (), ("customRestartEscalatesTest",)),
        Mutant("custom_stop_keeps_routee", (), ("customStopKeepsRouteeTest",)),
        Mutant("custom_stop_keeps_router_alive", (), ("customStopKeepsRouterAliveTest",)),
        Mutant("supplied_default", (), ("suppliedDirectDefaultTest", "suppliedFromConfigDefaultTest")),
        Mutant("supplied_swallowed", (), ("suppliedDirectSwallowedTest", "suppliedFromConfigSwallowedTest")),
    ),
)
