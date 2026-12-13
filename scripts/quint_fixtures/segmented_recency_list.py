# SPDX-License-Identifier: Apache-2.0
"""The observable states of the Pekko cases and their negative controls (#1550)."""

from typing import cast

from quint_fixtures import Mutant, actor_fixture


def observations(_field: str, state: object) -> dict[str, object]:
    record = cast(dict[str, object], state)
    return {name: record[name] for name in ("segments", "removed")}


FIXTURE = actor_fixture(
    "segmented_recency_list",
    runs=("twoSegmentsTest", "fourSegmentsTest", "updatedLimitsTest", "overallRecencyTest", "deferredLimitsTest"),
    fields=("state",),
    project=observations,
    mutants=(
        Mutant(
            "demotes_newest",
            (
                (
                    "val demoted = protected.slice(0, count)\n    val kept = protected.slice(count, protected.length())",
                    "val split = protected.length() - count\n"
                    "    val demoted = protected.slice(split, protected.length())\n"
                    "    val kept = protected.slice(0, split)",
                ),
            ),
            runs=("twoSegmentsTest",),
        ),
        Mutant(
            "skips_rebalance",
            (
                (
                    "val adjusted = [3, 2, 1].foldl(state.segments, (segments, level) =>\n"
                    "      if (level < segments.length()) adjust(segments, state.limits, level) else segments)",
                    "val adjusted = state.segments",
                ),
            ),
            runs=("deferredLimitsTest",),
        ),
        Mutant(
            "reverses_expiry",
            (("val removed = expired", "val removed = expired.foldl([], (out, key) => [key].concat(out))"),),
            runs=("overallRecencyTest",),
        ),
    ),
)
