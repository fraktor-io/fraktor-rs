# SPDX-License-Identifier: Apache-2.0
"""Broken completion input table for ledger/tools/mixed_completion_test_fixture.py."""

from mixed_completion_test_workspace import excluded, not_built


def without(record, key):
    return {name: value for name, value in record.items() if name != key}


FOUR = ("one", "two", "three", "four")
EXCLUDED = [excluded("three")]
NOT_BUILT = [not_built("four")]
BROKEN_INPUTS = {
    "original_has_five_cases": ((*FOUR, "five"), EXCLUDED, NOT_BUILT, ("5",)),
    "excluded_unapproved": (FOUR, [without(excluded("three"), "approved_by")], NOT_BUILT, ("excluded",)),
    "not_built_unapproved": (FOUR, EXCLUDED, [without(not_built("four"), "approved_by")], ("not_built",)),
    "not_built_without_alternative": (FOUR, EXCLUDED, [without(not_built("four"), "alternative")], ("not_built",)),
    "carried_also_excluded": (FOUR, [excluded("one")], NOT_BUILT, ("one", "excluded")),
    "carried_also_not_built": (FOUR, EXCLUDED, [not_built("one")], ("one", "not_built")),
    "excluded_also_not_built": (FOUR, EXCLUDED, [not_built("three")], ("three", "not_built")),
    "excluded_also_not_built_with_spaces": (
        FOUR,
        EXCLUDED,
        [not_built(" three ")],
        ("cases.not_built has an unapproved or duplicate record",),
    ),
}
