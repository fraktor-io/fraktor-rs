"""The fixture of crates/fraktor-actor/specs/system_scheduler_drive.qnt (#1421).

Every positive run of the spec; the two `bug*Test` runs show the defects
with bug actions the replay does not take. Each mutant changes the drives
and keeps the runs whose steps stay enabled.
"""

from __future__ import annotations

from quint_fixtures import Mutant, actor_fixture

RUNS = (
    "scheduledWorkFiresOnRunUntilIdleTest",
    "timerFiresOnRunOneTest",
    "weakDriverFiresTest",
    "waitingMessageGoesBeforeFiredWorkTest",
)


def project(field: str, value: object) -> object:
    """Integers and lists of them; the flag as is."""
    if isinstance(value, dict) and "#bigint" in value:
        return int(value["#bigint"])
    if isinstance(value, list):
        return [project(field, entry) for entry in value]
    return value


FIXTURE = actor_fixture(
    "system_scheduler_drive",
    runs=RUNS,
    fields=("delivered", "lastDelivered"),
    project=project,
    mutants=(
        # The code before #962 (#938): a drive does not move the scheduler, so
        # the due work never fires.
        Mutant(
            "drive_skips_scheduler",
            (
                ("box.concat(ready.foldl(List(), (entries, m) => entries.append(Payload(m))))", "box"),
                (
                    "pure def dueAfterFiring(ready: List[int]): List[int] = List()",
                    "pure def dueAfterFiring(ready: List[int]): List[int] = ready",
                ),
            ),
            ("scheduledWorkFiresOnRunUntilIdleTest", "timerFiresOnRunOneTest", "weakDriverFiresTest"),
        ),
        # The drive fires the due work after it delivers, so the messages the
        # work sends wait for the next call.
        Mutant(
            "fired_after_delivery",
            (
                ("runOneWith(afterFiring(mailbox, due), List()),", "runOneWith(mailbox, due),"),
                ("val readyForAll = afterFiring(mailbox, due)", "val readyForAll = mailbox"),
                (
                    "mailbox' = List(),\n      delivered' = handled._2,",
                    "mailbox' = afterFiring(List(), due),\n      delivered' = handled._2,",
                ),
            ),
            ("scheduledWorkFiresOnRunUntilIdleTest", "timerFiresOnRunOneTest", "weakDriverFiresTest"),
        ),
    ),
)
