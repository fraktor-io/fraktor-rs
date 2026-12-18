"""The fixture of tools/xtask/specs/quint_shards_balance.qnt (#1065).

The replay in tools/xtask/xtask/tests/quint_shards_balance_mbt.rs runs the
real `xtask quint-shards` on every state, so each field is written as plain
JSON: integers as numbers, a list as an array, a set as a sorted array.
"""

from __future__ import annotations

from quint_fixtures import Fixture, Mutant


def plain(value: object) -> object:
    if isinstance(value, dict) and "#bigint" in value:
        return int(value["#bigint"])
    if isinstance(value, dict) and "#set" in value:
        return sorted(plain(item) for item in value["#set"])
    if isinstance(value, dict):
        return {key: plain(item) for key, item in value.items()}
    if isinstance(value, list):
        return [plain(item) for item in value]
    return value


FIXTURE = Fixture(
    spec="tools/xtask/specs/quint_shards_balance.qnt",
    out="tools/xtask/xtask/tests/data/quint_shards_balance_traces.json",
    runs=("outlierTest", "balancedTest", "workersTest", "emptyTest"),
    # The fixed runs are in the instance quint_shards_balance_runs, which names each variable by its module.
    fields=tuple(
        f"quint_shards_balance_runs::quint_shards_balance::{name}"
        for name in ("weights", "shards", "workers", "budget", "report")
    ),
    mutants=(
        # An item at the budget counts as an outlier.
        Mutant(
            "outlier_at_budget",
            (("outliers: ws.indices().filter(i => ws[i] > b),", "outliers: ws.indices().filter(i => ws[i] >= b),"),),
            violates=("outliersExact", "measure"),
        ),
        # kEff from one worker per shard: more shards than the workers need.
        Mutant(
            "k_eff_ignores_workers",
            (
                (
                    "else if (ceilDiv(total, wMax * w) == 0) 1\n    else ceilDiv(total, wMax * w)",
                    "else if (ceilDiv(total, wMax) == 0) 1\n    else ceilDiv(total, wMax)",
                ),
            ),
            violates=("kEffIsMinimal", "measure"),
        ),
        # A split of exactly kEff shards counts as over-sharded.
        Mutant(
            "over_sharded_at_k_eff",
            (("overSharded: k > kEffOf(total, wMax, w),", "overSharded: k >= kEffOf(total, wMax, w),"),),
            violates=("overShardedExact", "reshard"),
        ),
    ),
    project=lambda field, value: plain(value),
    main="quint_shards_balance_runs",
)
