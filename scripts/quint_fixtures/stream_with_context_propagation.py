# SPDX-License-Identifier: Apache-2.0
"""Fixture for `crates/stream/kernel/specs/interface/with_context_propagation_contract.qnt` (#1893).

`withContextCoreOpsTest` is replayed; the alsoTo / wireTap actions wait for a side sink
graph (#1891).
"""

from __future__ import annotations

from quint_fixtures import Fixture, Mutant


def project(_field: str, value: object) -> object:
    if isinstance(value, dict) and "#bigint" in value:
        return int(value["#bigint"])
    return value


FIXTURE = Fixture(
    spec="crates/stream/kernel/specs/interface/with_context_propagation_contract.qnt",
    out="crates/stream/kernel/tests/with_context_propagation_traces.json",
    runs=("withContextCoreOpsTest",),
    fields=(
        "pairCount",
        "ctxSwapped",
        "mapConcatExpanded",
        "mapConcatOriginCtxKept",
        "groupedElemLen",
        "groupedCtxLen",
        "unsafeViaPaired",
    ),
    mutants=(
        Mutant(
            name="swap_ctx",
            edits=(
                (
                    "  action mapOrFilterPreserveCtx: bool = all {\n    pairCount < 3,\n    pairCount' = pairCount + 1,\n    ctxSwapped' = ctxSwapped,",
                    "  action mapOrFilterPreserveCtx: bool = all {\n    pairCount < 3,\n    pairCount' = pairCount + 1,\n    ctxSwapped' = true,",
                ),
            ),
            violates=("ctxPreservedAcrossMapAndFilter", "mapOrFilterPreserveCtx"),
        ),
    ),
    project=project,
)
