# SPDX-License-Identifier: Apache-2.0
"""The fixture of crates/actor-typed/kernel/specs/interface/typed_extensions_contract.qnt (#431)."""

from __future__ import annotations

from quint_fixtures import Fixture, Mutant

FIXTURE = Fixture(
    spec="crates/actor-typed/kernel/specs/interface/typed_extensions_contract.qnt",
    out="crates/actor-typed-testkit/bundle/tests/typed_extensions_traces.json",
    runs=("idempotentRegisterTest", "overrideSetupTest", "failedCreationNoRetryTest", "startupMissingTest"),
    fields=("status", "createCount", "source", "startupFailed", "lastOutcome"),
    mutants=(
        Mutant(
            "retries_failed_creation",
            (
                (
                    "  action registerFailed(k: int): bool = all {\n"
                    '    not(startupFailed), status.get(k) == "failed",\n'
                    "    status' = status, hasOverride' = hasOverride, source' = source,\n"
                    "    createCount' = createCount,",
                    "  action registerFailed(k: int): bool = all {\n"
                    '    not(startupFailed), status.get(k) == "failed",\n'
                    "    status' = status, hasOverride' = hasOverride, source' = source,\n"
                    "    createCount' = createCount.set(k, createCount.get(k) + 1),",
                ),
            ),
            runs=("failedCreationNoRetryTest",),
            violates=("failedNeverRetries", "registerFailed"),
        ),
        Mutant(
            "ignores_setup_override",
            (
                (
                    'source\' = source.set(k, if (hasOverride.get(k)) "override" else "default"),',
                    'source\' = source.set(k, "default"),',
                ),
            ),
            runs=("overrideSetupTest",),
            violates=("createdHasSource", "finishCreateOk"),
        ),
    ),
)
