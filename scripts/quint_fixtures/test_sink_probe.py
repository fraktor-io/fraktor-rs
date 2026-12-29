# SPDX-License-Identifier: Apache-2.0
"""Fixture for `crates/stream-testkit/bundle/specs/interface/test_sink_probe_contract.qnt`."""

from __future__ import annotations

from quint_fixtures import Fixture, Mutant


def project(_field: str, value: object) -> object:
    if isinstance(value, dict) and "#bigint" in value:
        return int(value["#bigint"])
    if isinstance(value, list):
        return [project(_field, item) for item in value]
    return value


FIXTURE = Fixture(
    spec="crates/stream-testkit/bundle/specs/interface/test_sink_probe_contract.qnt",
    out="crates/stream-testkit/bundle/tests/test_sink_probe_traces.json",
    runs=(
        "expectNextElementsThenCompleteTest",
        "expectNextOrErrorAcceptsErrorTest",
        "expectErrorAcceptsErrorTest",
        "expectNextOrErrorRejectsWrongElementTest",
        "expectErrorRejectsNextTest",
        "expectCompleteRejectsErrorTest",
        "expectCompleteRejectsNextTest",
        "expectNextPFRejectsUnmatchedTest",
        "expectNextChainingPFRejectsUnmatchedTest",
        "expectNextWithTimeoutPFTimesOutTest",
        "expectNextChainingPFWithinTimesOutTest",
        "toStrictFailsOnErrorWithPrefixTest",
    ),
    fields=("verdict", "failure", "collected"),
    mutants=(
        Mutant(
            name="lenient",
            edits=(
                (
                    'consumeHead("expectComplete", 0, nextSignal.kind == "complete", "mismatch")',
                    'consumeHead("expectComplete", 0, nextSignal.kind != "next", "mismatch")',
                ),
                ('failure\' = "timeout",', 'failure\' = "mismatch",'),
                (
                    "collected' = queue.slice(0, queue.length() - 1).foldl([], (acc, s) => acc.append(s.value)),",
                    "collected' = [],",
                ),
            ),
            runs=(
                "expectCompleteRejectsErrorTest",
                "expectNextWithTimeoutPFTimesOutTest",
                "toStrictFailsOnErrorWithPrefixTest",
            ),
        ),
    ),
    project=project,
)
