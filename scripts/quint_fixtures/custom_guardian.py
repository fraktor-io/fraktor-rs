"""The fixture of crates/fraktor-actor/specs/custom_guardian.qnt (#734)."""

from __future__ import annotations

from quint_fixtures import Mutant, actor_fixture


def project(_field: str, value: object) -> object:
    if isinstance(value, dict) and "#bigint" in value:
        return int(value["#bigint"])
    return value


ENDS_WITH_THE_GUARDIAN = (
    "endSystem, refused' = refused, accepted' = accepted, told' = told }",
    "guardian' = \"stopped\", child' = \"stopped\", service' = service, ended' = ended, outcome' = outcome,"
    " log' = [\"child\", \"guardian\"], refused' = refused, accepted' = accepted, told' = told }",
)

FIXTURE = actor_fixture(
    "custom_guardian",
    runs=(
        "guardianStopsItselfTest",
        "guardianTakesAPoisonPillTest",
        "guardianFailsTest",
        "terminateStopsTheGuardianTest",
    ),
    fields=("guardian", "child", "service", "ended", "outcome", "log", "refused", "accepted", "told"),
    project=project,
    mutants=(
        # The guardian's own end leaves the system running: `/system` does not
        # follow `/user`.
        Mutant(
            "guardian_end_keeps_system",
            tuple(
                (
                    f"action {name} = all {{ not(ended), {ENDS_WITH_THE_GUARDIAN[0]}",
                    f"action {name} = all {{ not(ended), {ENDS_WITH_THE_GUARDIAN[1]}",
                )
                for name in ("stopGuardian", "poisonGuardian", "failGuardian")
            ),
            ("guardianStopsItselfTest", "guardianTakesAPoisonPillTest", "guardianFailsTest"),
            violates=("endsWithTheGuardian", "poisonGuardian"),
        ),
        # A top-level actor from outside is accepted, as on a system without a
        # guardian of its own.
        Mutant(
            "outside_accepted",
            (
                (
                    "    refused' = refused + 1,\n    accepted' = accepted,\n",
                    "    refused' = refused,\n    accepted' = accepted + 1,\n",
                ),
            ),
            ("guardianStopsItselfTest", "terminateStopsTheGuardianTest"),
            violates=("neverAccepted", "createOutside"),
        ),
        # The end stops `/system` first and the child last.
        Mutant(
            "reversed_end_order",
            (('log\' = ["child", "guardian", "service"],', 'log\' = ["service", "guardian", "child"],'),),
            violates=("endsInOrder", "terminate"),
        ),
        # The end fails `when_terminated`, as a failure of the root guardian does.
        Mutant(
            "root_fails", (('outcome\' = "ok",', 'outcome\' = "failed",'),), violates=("rootNeverFails", "terminate")
        ),
    ),
)
