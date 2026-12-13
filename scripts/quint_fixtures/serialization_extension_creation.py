# SPDX-License-Identifier: Apache-2.0
"""Pekko serialization startup and two negative controls (#1759)."""

from quint_fixtures import Mutant, actor_fixture

FIXTURE = actor_fixture(
    "serialization_extension_creation",
    runs=(
        "twoAliasesSameInstanceTest",
        "duplicateIdTest",
        "reentrantFactoryTest",
        "missingFactoryTest",
        "panickedFactoryTest",
    ),
    fields=("state",),
    mutants=(
        Mutant(
            "overwrite_duplicate",
            (("else Conflict\n", "else Insert\n"),),
            ("duplicateIdTest",),
            violates=("firstOwnerKept", "registerSerializer"),
        ),
        Mutant(
            "publish_after_reentry",
            (
                (
                    "phase: Failed, failure: Reentry, expectedFailure: Reentry",
                    "phase: Ready, failure: Reentry, expectedFailure: Reentry",
                ),
            ),
            ("reentrantFactoryTest",),
            violates=("failedCreationNeverPublished", "factoryAccessesExtension"),
        ),
    ),
)
