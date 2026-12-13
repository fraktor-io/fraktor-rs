# SPDX-License-Identifier: Apache-2.0
"""Project each FrequencyList step onto the public Rust API observations."""

from quint_fixtures import Mutant, actor_fixture


def number(value: dict) -> int:
    return int(value["#bigint"])


def project(_field: str, state: dict) -> dict:
    frequency = [number(key) for bucket in state["buckets"] for key in bucket["keys"]]
    members = sorted(number(key) for key, entry in state["entries"]["#map"] if number(entry["accesses"]) > 0)
    return {
        "frequency": frequency,
        "reverse_frequency": frequency[::-1],
        "oldest_first": [number(key) for key in state["oldestFirst"]],
        "newest_first": [number(key) for key in state["newestFirst"]],
        "members": members,
        "len": len(members),
        "empty": not members,
        "removed": [number(key) for key in state["removed"]],
        "unsupported": state["unsupported"],
    }


FIXTURE = actor_fixture(
    "frequency_list",
    runs=(
        "movesBetweenBucketsTest",
        "updatesBothRecencyDirectionsTest",
        "recencyWindowsExcludeTheCutoffTest",
        "agingPromotesNewKeysPastOlderEntriesTest",
        "agingCanFallAfterSkippingTest",
        "disabledRecencyRejectsRemovalTest",
    ),
    fields=("s",),
    project=project,
    mutants=(
        Mutant(
            "no_promotion",
            (("buckets: moved,", "buckets: if (old >= 0) state.buckets else moved,"),),
            ("movesBetweenBucketsTest",),
        ),
        Mutant(
            "stale_reverse_recency",
            (
                (
                    "newestFirst: if (state.trackRecency)",
                    "newestFirst: if (entry.accesses > 0) state.newestFirst else if (state.trackRecency)",
                ),
            ),
            ("updatesBothRecencyDirectionsTest",),
        ),
        Mutant("no_aging", (("age: nextAge,", "age: state.age,"),), ("agingPromotesNewKeysPastOlderEntriesTest",)),
    ),
)
