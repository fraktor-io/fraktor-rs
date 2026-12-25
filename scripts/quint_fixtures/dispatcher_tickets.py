"""The fixture of crates/actor/kernel/specs/impl/dispatcher_tickets_impl.qnt."""

from __future__ import annotations

from quint_fixtures import Mutant, actor_fixture

FIXED_TAKE_BACK = 'val takeBack = m != "g" and not(terminating) and queued.get(m) == id'
KEEP_NO_TICKET = ("parked' = if (takeBack) parked else parked + 1,", "parked' = parked,")

FIXTURE = actor_fixture(
    "dispatcher_tickets",
    runs=(
        "takenReservationKeepsATicketTest",
        "refusedReservationIsTakenBackTest",
        "refusedNoticeKeepsATicketTest",
        "refusalWhileTerminatingKeepsTheRunTest",
    ),
    fields=("queued", "sched", "tickets", "parked", "running", "reported"),
    mutants=(
        # Before #1564 a refusal took every run of the refused mailbox out of the
        # list, whichever reservation it stood for, also while the termination
        # drives the work by hand, and kept no ticket.
        Mutant(
            "takes_by_mailbox",
            ((FIXED_TAKE_BACK, 'val takeBack = m != "g" and queued.get(m) != 0'), KEEP_NO_TICKET),
            runs=("takenReservationKeepsATicketTest", "refusalWhileTerminatingKeepsTheRunTest"),
        ),
        Mutant(
            "takes_back_while_terminating",
            ((FIXED_TAKE_BACK, 'val takeBack = m != "g" and queued.get(m) == id'),),
            runs=("refusalWhileTerminatingKeepsTheRunTest",),
        ),
    ),
)
