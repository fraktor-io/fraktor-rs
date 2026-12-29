"""The fixture of crates/actor-testkit/bundle/specs/interface/console_reporter_contract.qnt (#739)."""

from __future__ import annotations

from quint_fixtures import Fixture, Mutant

SPEC = "crates/actor-testkit/bundle/specs/interface/console_reporter_contract.qnt"

# The runs that keep the output lock contract and end in a state a real kit
# reaches. Left out (mbt-replays/ lists each with its reason): the runs
# with the contract off that end in a deadlock, which a real kit would not
# leave, and the runs that end in `.fail()`, which show a step the model
# refuses and leave no state to replay. `quint test` still checks them all.
RUNS = (
    "zeroIntervalStartsNoThreadTest",
    "noConsoleStartsNoThreadTest",
    "reportThenShutdownTest",
    "shutdownDuringALongWaitTest",
    "theFlagIsSetWhileAReportPrintsTest",
    "concurrentShutdownWaitsForTheJoinTest",
    "secondShutdownDoesNothingTest",
    "dropWithoutShutdownStopsTheThreadTest",
    "dropAfterShutdownDoesNothingTest",
    "aCallerReportWaitsForTheThreadsReportTest",
    "aHolderOtherThanTheDropperOnlyDelaysTheDropTest",
    "aHolderOtherThanTheStopperOnlyDelaysTheStopTest",
    "releasingTheWriterBeforeTheStopTest",
    # The contract is off, but with no thread and a re-entrant writer the
    # holder's own report goes through.
    "aReentrantWriterLetsItsHolderPrintTest",
    "theThreadWakesToStopOnceTheStopLockIsFreeTest",
    "theThreadWakesToReportOnceTheStopLockIsFreeTest",
)


def project(field: str, value: object) -> object:
    """Integers, variant tags, and maps of them; a call is idle, in the call, or returned."""
    if isinstance(value, dict) and "#bigint" in value:
        return int(value["#bigint"])
    if isinstance(value, dict) and "tag" in value:
        return value["tag"]
    if isinstance(value, dict) and "#map" in value:
        entries = {key: project(field, entry) for key, entry in value["#map"]}
        if field == "calls":
            return {key: tag if tag in ("Idle", "Returned") else "InCall" for key, tag in entries.items()}
        return entries
    return value


FIXTURE = Fixture(
    spec=SPEC,
    out="crates/actor-testkit/bundle/tests/console_reporter_traces.json",
    runs=RUNS,
    fields=(
        "console",
        "positiveInterval",
        "writer",
        "writerLock",
        "thread",
        "calls",
        "printing",
        "reports",
        "callerReports",
    ),
    project=project,
    mutants=(
        # The kit starts the thread whenever Console is on, also at a zero interval.
        Mutant(
            "thread_at_zero_interval",
            (
                (
                    "thread' = if (console and positiveInterval) Waiting else NotStarted,",
                    "thread' = if (console) Waiting else NotStarted,",
                ),
                (
                    "handle' = if (console and positiveInterval) Running else Joined,",
                    "handle' = if (console) Running else Joined,",
                ),
            ),
            ("zeroIntervalStartsNoThreadTest",),
        ),
        # The thread leaves on the flag without its final report.
        Mutant(
            "no_final_report",
            (
                (
                    "thread' = FinalReporting,\n    printing' = printing.set(ReporterThread, WantsTheOutput),\n"
                    "    reports' = reports + 1,",
                    "thread' = Finished,\n    printing' = printing,\n    reports' = reports,",
                ),
                (
                    "action finalReport = wakeToStop.then(takeTheOutput(ReporterThread)).then(finishPrinting(ReporterThread))",
                    "action finalReport = wakeToStop",
                ),
            ),
            ("shutdownDuringALongWaitTest", "dropWithoutShutdownStopsTheThreadTest"),
        ),
        # A stop after the join joins again instead of returning.
        Mutant(
            "second_stop_joins",
            (("| Joined => Returned", "| Joined => Joiner"),),
            ("secondShutdownDoesNothingTest", "dropAfterShutdownDoesNothingTest"),
        ),
        # The code before #346: only the caller that takes the JoinHandle
        # joins; a concurrent stop that finds the thread joining returns at
        # once. The run ends where B returns, while the thread has not left.
        Mutant(
            "concurrent_stop_returns_early",
            (("| Joining => WaitingForTheJoin", "| Joining => Returned"),),
            ("concurrentShutdownWaitsForTheJoinTest",),
            (("concurrentShutdownWaitsForTheJoinTest", ("finalReport", 'joinReturn("A")', 'waitReturn("B")')),),
        ),
    ),
)
