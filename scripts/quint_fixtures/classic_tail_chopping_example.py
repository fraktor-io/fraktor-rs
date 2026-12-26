"""Classic tail chopping traces, including replies after the first outcome."""

from quint_fixtures import Fixture, Mutant

FIXTURE = Fixture(
    spec="crates/actor/kernel/specs/boundary/classic_tail_chopping_example_boundary.qnt",
    out="examples/tests/fixtures/classic_tail_chopping_example_traces.json",
    runs=("primaryTest", "backupTest", "primaryWinsRaceTest", "timeoutTest"),
    fields=("seen", "stopped"),
    mutants=(
        Mutant(
            "reply_after_stop",
            (("val accept = not(stopped)", "val accept = true"),),
            runs=("backupTest",),
            violates=("oneOutcome", "reply"),
        ),
        Mutant(
            "early_backup",
            (("elapsed == 1", "elapsed == 0"),),
            runs=("timeoutTest",),
            violates=("delayedBackup", "tick"),
        ),
        Mutant(
            "early_timeout",
            (("elapsed == 4", "elapsed == 3"),),
            runs=("timeoutTest",),
            violates=("finalDeadline", "tick"),
        ),
    ),
)
