"""The fixture of crates/actor/kernel/specs/impl/dispatcher_interceptor_impl.qnt (#1750)."""

from __future__ import annotations

from quint_fixtures import Mutant, actor_fixture

FIXTURE = actor_fixture(
    "dispatcher_interceptor",
    runs=(
        "suspendedActorTest",
        "nestedSuspendTest",
        "processesWhatItReceivesTest",
        "doubleStopTest",
        "sendAfterStopTest",
        "reentrantRegisterSendTest",
        "dropUnclosedMailboxTest",
        "closeDuringRegisterTest",
        "closeBeforeRegisterTest",
        "failedSpawnCloseTest",
    ),
    fields=(
        "suspendCount",
        "queued",
        "inFlight",
        "registers",
        "unregisters",
        "received",
        "processed",
        "suspensions",
        "resumes",
        "badEmptyCell",
        "badUnregisterOrder",
    ),
    mutants=(
        Mutant("double_unregister", (), ("doubleUnregisterTest",)),
        Mutant("skip_suspended", (), ("skipSuspendedTest",)),
        Mutant("process_while_suspended", (), ("processWhileSuspendedTest",)),
        Mutant("register_before_cell", (), ("registerBeforeCellTest",)),
        Mutant("drop_skips_unregister", (), ("dropSkipsUnregisterTest",)),
        Mutant("unregister_during_register", (), ("unregisterDuringRegisterTest",)),
        Mutant("failed_spawn_unregisters", (), ("failedSpawnUnregistersTest",)),
        Mutant("close_before_register_skips_unregister", (), ("closeBeforeRegisterSkipsUnregisterTest",)),
    ),
)
