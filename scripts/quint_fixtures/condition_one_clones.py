# SPDX-License-Identifier: Apache-2.0
"""The fixture of crates/actor/kernel/specs/impl/condition_one_clones_impl.qnt (#1158)."""

from __future__ import annotations

from quint_fixtures import Mutant, actor_fixture

QUEUED = "| Queued => tell.concat([release(2)])"
WINS = "| Wins => tell.concat([clone(1), walkBack, release(2), release(1)])"

FIXTURE = actor_fixture(
    "condition_one_clones",
    runs=("winsSectionsTest", "queuedSectionTest", "refusedSectionsTest", "everyPathTest"),
    fields=("path", "pc", "clones", "upgrades", "live", "sections"),
    mutants=(
        # The queued envelope also holds its recipient
        # (scripts/quint_condition_one_mutants.py).
        Mutant(
            "retained_recipient",
            ((QUEUED, "| Queued => tell.concat([clone(2), release(2)])"),),
            runs=("queuedSectionTest",),
        ),
        # The run a winning send reserved is never dropped.
        Mutant(
            "leaked_run",
            ((WINS, "| Wins => tell.concat([clone(1), walkBack, release(2)])"),),
            runs=("winsSectionsTest",),
        ),
    ),
)
