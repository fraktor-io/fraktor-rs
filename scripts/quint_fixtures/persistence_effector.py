"""The fixture of crates/fraktor-persistence-domain/specs/persistence_effector.qnt.

Every positive run of the spec. Each mutant starts the spec as one of the
broken effectors its `bug*Test` runs check, and keeps the run in which the
broken effector changes what the replay sees.
"""

from __future__ import annotations

from quint_fixtures import Fixture, Mutant

RUNS = (
    "recoverThenPersistTest",
    "fullStashOverflowsTest",
    "stopDuringRecoveryTest",
    "stopDuringWriteTest",
    "illegalEventChangesNothingTest",
)


def project(_field: str, value: object) -> object:
    if isinstance(value, dict) and "#bigint" in value:
        return int(value["#bigint"])
    return value


def broken(bug: str, run: str, violates: tuple[str, str]) -> Mutant:
    """The spec run as the broken effector `bug` instead of `Fixed`."""
    return Mutant(bug, (('pure val BUG: str = "Fixed"', f'pure val BUG: str = "{bug}"'),), (run,), violates=violates)


FIXTURE = Fixture(
    spec="crates/fraktor-persistence-domain/specs/persistence_effector.qnt",
    out="crates/fraktor-persistence-domain/tests/persistence_effector_traces.json",
    runs=RUNS,
    fields=("phase", "stopRequested", "stashed", "decision", "accepted", "writesJournal", "retainsWrites"),
    project=project,
    mutants=(
        broken("BugCompletionDropsStop", "stopDuringWriteTest", ("stopIsNeverLost", "persistCompleted")),
        broken("BugStashWhileStopping", "stopDuringRecoveryTest", ("stashIsBounded", "command")),
        broken("BugStoppedTakesEvents", "stopDuringRecoveryTest", ("stoppedIsTerminal", "recoveryCompleted")),
        broken("BugOverflowStashes", "fullStashOverflowsTest", ("stashIsBounded", "command")),
        broken("BugDeferredRetains", "stopDuringRecoveryTest", ("modeDecidesWhatIsKept", "init")),
    ),
)
