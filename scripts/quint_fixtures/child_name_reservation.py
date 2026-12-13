# SPDX-License-Identifier: Apache-2.0
"""Project the child name reservation runs onto the reply, the holder of each name and the listed children (#2326)."""

from quint_fixtures import Mutant, actor_fixture


def number(value):
    return int(value["#bigint"])


def project(field, value):
    if field == "holder":
        held = {number(key): number(item) for key, item in value["#map"]}
        return [held[0], held[1]]
    if field == "children":
        return [number(item) for item in value]
    return number(value)


FIXTURE = actor_fixture(
    "child_name_reservation",
    runs=("reservedNameTest", "childrenByNameTest", "stoppingSoleChildTest", "reuseBothNamesTest"),
    fields=("reply", "holder", "children"),
    project=project,
    mutants=(
        Mutant(
            "stop_frees_name",
            (
                (
                    "settleTo(holder, stopping.set(n, true), made, NO_REPLY, owed)",
                    "settleTo(holder.set(n, NONE), stopping, made, NO_REPLY, owed)",
                ),
            ),
            ("reservedNameTest",),
            violates=("heldWhileOwed", "stop"),
        ),
        Mutant(
            "termination_keeps_name",
            (("Map(0 -> terminated(holder, stopping, 0), 1 -> terminated(holder, stopping, 1))", "holder"),),
            ("reservedNameTest",),
            violates=("heldWhileOwed", "settle"),
        ),
        Mutant(
            "duplicate_accepted",
            (
                (
                    "settleTo(holder, stopping, made, REJECTED, owed)",
                    "settleTo(holder.set(n, made), stopping, made + 1, made, owed)",
                ),
            ),
            ("reservedNameTest",),
            violates=("heldWhileOwed", "spawn"),
        ),
        Mutant(
            "children_by_creation",
            (("    else [0, 1]", "    else if (h.get(0) < h.get(1)) [0, 1] else [1, 0]"),),
            ("childrenByNameTest",),
            violates=("childrenByName", "spawn"),
        ),
    ),
)
