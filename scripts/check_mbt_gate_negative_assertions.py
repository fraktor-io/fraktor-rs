# SPDX-License-Identifier: Apache-2.0
"""Find replay differences that an assertion requires on every successful branch."""

from __future__ import annotations

from collections.abc import Callable

from bug_pr_mbt_routes import closing_index
from check_mbt_gate_negative_syntax import assertion_operands, next_symbol, ungroup

ReplayIds = frozenset[int]


def expected_error(body: list[str], operand: range) -> bool:
    """Recognize an Err with a concrete error value."""
    span = ungroup(body, operand)
    opening = next_symbol(body, span.start, {"("})
    if not span.start < opening < span.stop or body[opening - 1] != "Err":
        return False
    if closing_index(body, opening) != span.stop - 1:
        return False
    payload = body[opening + 1 : span.stop - 1]
    return bool(payload) and payload not in (["_"], [".", "."], ["(", ")"])


def boolean_terms(body: list[str], span: range) -> dict[str, list[int]]:
    operators: dict[str, list[int]] = {"|": [], "&": []}
    start = span.start
    while (index := next_symbol(body, start, {"|", "&"})) < span.stop:
        token = body[index]
        if body[index + 1 : index + 2] == [token]:
            operators[token].append(index)
            start = index + 2
        else:
            start = index + 1
    return operators


def split_terms(span: range, separators: list[int]) -> list[range]:
    starts = [span.start, *(index + 2 for index in separators)]
    return [range(start, end) for start, end in zip(starts, [*separators, span.stop])]


def expected_comparison(body: list[str], left: range, right: range, results: Callable[[range], ReplayIds]) -> ReplayIds:
    if expected_error(body, right):
        return results(left)
    if expected_error(body, left):
        return results(right)
    return frozenset()


def required_in_expression(
    body: list[str], operand: range, reads: dict[int, ReplayIds], results: Callable[[range], ReplayIds]
) -> ReplayIds:
    span = ungroup(body, operand)
    operators = boolean_terms(body, span)
    if operators["|"]:
        terms = split_terms(span, operators["|"])
        return frozenset.intersection(*(required_in_expression(body, term, reads, results) for term in terms))
    if operators["&"]:
        terms = split_terms(span, operators["&"])
        return frozenset().union(*(required_in_expression(body, term, reads, results) for term in terms))
    evidence = frozenset().union(*(reads[index] for index in span if index in reads))
    cursor = span.start
    while (index := next_symbol(body, cursor, {"=", "!"})) < span.stop:
        if body[index : index + 2] in (["=", "="], ["!", "="]):
            return evidence | expected_comparison(body, range(span.start, index), range(index + 2, span.stop), results)
        cursor = index + 1
    return evidence


def compared_replays(
    body: list[str],
    payload_reads: dict[int, ReplayIds],
    call_comparisons: dict[int, ReplayIds],
    results: Callable[[range], ReplayIds],
) -> ReplayIds:
    reads = dict(payload_reads)
    effects = dict(call_comparisons)
    for index, called in call_comparisons.items():
        reads[index] = reads.get(index, frozenset()) | called
    for macro, arguments, operands in reversed(list(assertion_operands(body))):
        comparisons = set()
        for span in operands:
            comparisons.update(required_in_expression(body, span, reads, results))
        if macro in {"assert_eq", "assert_ne"} and len(operands) == 2:
            comparisons.update(expected_comparison(body, operands[0], operands[1], results))
        for index in arguments:
            reads.pop(index, None)
            effects.pop(index, None)
        effects[arguments.stop] = reads[arguments.stop] = frozenset(comparisons)
    return frozenset().union(*effects.values())
