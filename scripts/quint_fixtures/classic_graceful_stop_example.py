"""Quint traces for the classic graceful stop example."""

from quint_fixtures import Fixture, Mutant, project_stream_value

FIXTURE = Fixture(
    spec="crates/actor/kernel/specs/boundary/classic_graceful_stop_example_boundary.qnt",
    out="examples/tests/fixtures/classic_graceful_stop_example_traces.json",
    runs=("runningJobTest", "shutdownHandledTest", "gracefulStopTest"),
    fields=("seen", "deliveries"),
    project=project_stream_value,
    mutants=(
        Mutant(
            "dropped_job",
            (('pure def forwards(p: str): bool = p == "running"', "pure def forwards(p: str): bool = false"),),
            runs=("runningJobTest",),
            violates=("forwardedAllJobs", "job"),
        ),
        Mutant(
            "unrefused_late_job",
            (('pure def refuses(p: str): bool = p == "shuttingDown"', "pure def refuses(p: str): bool = false"),),
            runs=("gracefulStopTest",),
            violates=("refusedAllLateJobs", "deliverCoordinator"),
        ),
        Mutant(
            "stop_on_shutdown",
            (('if (p == "running") "shuttingDown" else p', 'if (p == "running") "stopped" else p'),),
            runs=("shutdownHandledTest",),
            violates=("stopsAfterWorker", "deliverCoordinator"),
        ),
    ),
)
