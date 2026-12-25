# SPDX-License-Identifier: Apache-2.0
"""The fixture of crates/actor/bundle/specs/interface/dispatcher_fallback_executor_contract.qnt."""

from __future__ import annotations

from quint_fixtures import Mutant, actor_fixture

FIXTURE = actor_fixture(
    "dispatcher_fallback_executor",
    runs=(
        "balancingInheritsDefaultExecutorTest",
        "poolDispatcherResolvesAndInheritsTest",
        "plainConfigInheritsDefaultsTest",
    ),
    fields=(
        "balancingSlot",
        "poolDispSlot",
        "plainSlot",
        "nextSlot",
        "lastLookupOk",
        "lastPoolSlot",
        "lastParallelism",
        "lastThroughput",
    ),
    mutants=(
        # Before #1753, a config-only balancing dispatcher did not inherit the default executor.
        Mutant(
            "no_fallback_for_balancing",
            (
                (
                    (
                        "if (balancingSlot == 0 and defaultHasPool) all {\n"
                        "      balancingSlot' = nextSlot,\n"
                        "      nextSlot' = nextSlot + 1,\n"
                        "      lastPoolSlot' = nextSlot,"
                    ),
                    (
                        "if (false) all {\n"
                        "      balancingSlot' = nextSlot,\n"
                        "      nextSlot' = nextSlot + 1,\n"
                        "      lastPoolSlot' = nextSlot,"
                    ),
                ),
            ),
        ),
        # Before #1754, a deployment pool-dispatcher was not recognized as configured.
        Mutant(
            "pool_dispatcher_not_configured",
            (
                (
                    (
                        "    plainSlot' = plainSlot,\n"
                        "    lastLookupOk' = true,\n"
                        "    lastParallelism' = POOL_DISP_OWN_PARALLELISM,\n"
                        "    lastThroughput' = POOL_DISP_OWN_THROUGHPUT,\n"
                        "    if (poolDispSlot == 0 and defaultHasPool) all {"
                    ),
                    (
                        "    plainSlot' = plainSlot,\n"
                        "    lastLookupOk' = false,\n"
                        "    lastParallelism' = 0,\n"
                        "    lastThroughput' = 0,\n"
                        "    if (false) all {"
                    ),
                ),
            ),
        ),
        # Before #88, pool-dispatcher blindly inherited default parallelism and throughput.
        Mutant(
            "ignores_own_executor_settings",
            (
                (
                    (
                        "    lastParallelism' = POOL_DISP_OWN_PARALLELISM,\n"
                        "    lastThroughput' = POOL_DISP_OWN_THROUGHPUT,"
                    ),
                    "    lastParallelism' = DEFAULT_PARALLELISM,\n    lastThroughput' = DEFAULT_THROUGHPUT,",
                ),
            ),
        ),
    ),
)
