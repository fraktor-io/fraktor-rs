"""The fixture of crates/actor/kernel/specs/impl/calling_thread_dispatch_impl.qnt (#259).

The replay takes the six positive runs. Three runs are not replayed:
`sendWhileAnotherThreadRunsTest` and `syncSendStoppedBySuspendTest` stop a
run in the middle, which the replay cannot do (it runs a send to its end in
one step), and `resumeAfterDeferralWaitsForADriveTest` (the temporary
difference #1831) suspends the actor while its run is queued, which the
replay's suspend (a failing message) cannot do without a drive; `calling_thread_drive_test` and
`calling_thread_cross_thread_stress_test` send while another thread runs the
actor. Each mutant switches `init` to one of
the mistakes the design avoids, and drops the steps of the run that the
mistake makes impossible, so the copy stops where the mistake shows.
"""

from __future__ import annotations

from quint_fixtures import Mutant, actor_fixture

RUNS = (
    "sendRunsOnTheSenderTest",
    "reentrantSendIsDeferredTest",
    "sendFromAnotherThreadWhilePermitTakenTest",
    "suspendedSendRunsOnResumeTest",
    "directReceiveQueuesTheSelfSendTest",
    "spawnStartsWithTheHandleTest",
)


def project(field: str, value: object) -> object:
    """Integers as numbers, lists and sets as lists, sets sorted."""
    if isinstance(value, dict) and "#bigint" in value:
        return int(value["#bigint"])
    if isinstance(value, dict) and "#set" in value:
        return sorted(project(field, item) for item in value["#set"])
    if isinstance(value, list):
        return [project(field, item) for item in value]
    return value


def mode(name: str) -> tuple[str, str]:
    """The edit that starts every run in mode `name`."""
    return ("action init = initWith(Fixed)", f"action init = initWith({name})")


FIXTURE = actor_fixture(
    "calling_thread_dispatch",
    runs=RUNS,
    fields=(
        "runner",
        "suspended",
        "processed",
        "returnedUnprocessed",
        "senderFailed",
        "ranInsideDirect",
        "spawned",
        "startedWithoutHandle",
    ),
    project=project,
    mutants=(
        # The behavior before #259: a send only submits the run, so the
        # sender's send returns before the actor handles the message.
        Mutant(
            "always_submit",
            (mode("AlwaysSubmit"),),
            runs=("sendRunsOnTheSenderTest",),
            skips=(("sendRunsOnTheSenderTest", ('process("T1")', 'finishRun("T1")')),),
            violates=("deferredOnlyWhenPermitTaken", "send"),
        ),
        # A re-entrant send runs the actor again inside the handler that sent it.
        Mutant(
            "nested_run",
            (
                mode("NestedRun"),
                # The nested run handles both messages in one step, so the
                # run takes one step fewer.
                (
                    '.then(send("T1", 1))\n      .then(process("T1"))\n      .then(process("T1"))',
                    '.then(send("T1", 1))\n      .then(process("T1"))',
                ),
            ),
            runs=("reentrantSendIsDeferredTest",),
            violates=("echoAfterItsSender", "process"),
        ),
        # A send to a suspended actor runs it. The sender runs the actor where
        # the resume would, so the run's steps move to the sender's thread.
        Mutant(
            "run_while_suspended",
            (
                mode("RunWhileSuspended"),
                (
                    '.then(send("T2", 2))\n      .then(resume("T1"))\n      .then(process("T1"))\n      .then(finishRun("T1"))',
                    '.then(send("T2", 2))\n      .then(process("T2"))\n      .then(finishRun("T2"))',
                ),
            ),
            runs=("suspendedSendRunsOnResumeTest",),
            violates=("nothingWhileSuspended", "process"),
        ),
        # Resume does not run what was queued while the actor was suspended.
        Mutant(
            "resume_idle",
            (mode("ResumeIdle"),),
            runs=("suspendedSendRunsOnResumeTest",),
            skips=(("suspendedSendRunsOnResumeTest", ('process("T1")', 'finishRun("T1")')),),
            violates=("noStrandedMessages", "resume"),
        ),
        # #1257: a sender on a thread that does not hold the permit enters the
        # system while another thread holds it and fails.
        Mutant(
            "sender_enters",
            (mode("SenderEnters"),),
            runs=("sendFromAnotherThreadWhilePermitTakenTest",),
            skips=(("sendFromAnotherThreadWhilePermitTakenTest", ('process("T2")', 'finishRun("T2")')),),
            violates=("senderNeverFails", "send"),
        ),
        # A send from inside a direct receive runs the actor while the direct
        # receive has its cell out (the kernel's I1 panic, #259).
        Mutant(
            "run_inside_direct",
            (mode("RunInsideDirect"),),
            runs=("directReceiveQueuesTheSelfSendTest",),
            skips=(("directReceiveQueuesTheSelfSendTest", ('drive("T1")', 'process("T1")', 'finishRun("T1")')),),
            violates=("noRunInsideDirect", "directReceive"),
        ),
        # A spawned test actor starts before its handle is attached.
        Mutant(
            "start_before_handle",
            (mode("StartBeforeHandle"),),
            runs=("spawnStartsWithTheHandleTest",),
            violates=("startsWithItsHandle", "spawn"),
        ),
    ),
)
