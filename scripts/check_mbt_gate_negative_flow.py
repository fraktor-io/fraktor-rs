# SPDX-License-Identifier: Apache-2.0
"""Follow replay results through the Rust code executed by a negative control."""

from __future__ import annotations

from collections import defaultdict
from collections.abc import Callable, Iterator
from dataclasses import dataclass

from bug_pr_mbt_routes import CLOSERS, OPENERS, closing_index, rust_identifier
from check_mbt_gate_negative_assertions import ReplayIds, compared_replays
from check_mbt_gate_negative_syntax import (
    ASSERT_ARGUMENTS,
    Binding,
    ClosureSpan,
    RustPath,
    argument_spans,
    call_name_index,
    call_path,
    closure_span,
    deferred_item_end,
    if_branches,
    let_binding,
    match_arms,
    next_symbol,
    reassignment,
    ungroup,
)

STATUS_METHODS = {"is_err", "is_ok"}
PRESENCE_METHODS = STATUS_METHODS | {"is_some", "is_none"}
ERROR_METHODS = {"err", "expect_err", "unwrap_err"}
BORROW_METHODS = {"as_ref", "as_mut", "as_deref", "as_deref_mut", "clone"}
RESULT_METHODS = {"inspect", "inspect_err", "map", "map_err"}
CALLBACK_METHODS = {"any", "all", "find", "find_map", "for_each", "position", "is_some_and", "is_ok_and", "is_err_and"}


def is_named_replay(name: str) -> bool:
    return name == "replay" or name.startswith("replay_")


def immediate_tokens(body: list[str]) -> Iterator[tuple[int, str]]:
    index = 0
    while index < len(body):
        token = body[index]
        closure = closure_span(body, index) if token == "|" else None
        end = closure.end if closure else deferred_item_end(body, index)
        if end is None:
            yield index, token
        index = end if end is not None and end > index else index + 1


def checked_trace_loop(body: list[str]) -> bool:
    """Find replay code that reads each recorded action and checks its effect."""
    for index, token in immediate_tokens(body):
        if token not in {"for", "while"}:
            continue
        opening = next_symbol(body, index + 1, {"{", ";", "}"})
        if body[opening : opening + 1] != ["{"]:
            continue
        end = closing_index(body, opening)
        if end is None:
            continue
        loop = [piece for _, piece in immediate_tokens(body[opening + 1 : end])]
        reads_action = any(
            left == "." and right in {"action", "action_taken", "input"} for left, right in zip(loop, loop[1:])
        )
        if reads_action and not {"Err", "panic", "?", *ASSERT_ARGUMENTS}.isdisjoint(loop):
            return True
    return False


@dataclass(frozen=True)
class Closure:
    parameters: tuple[tuple[str, ...], ...]
    body: tuple[str, ...]
    captures: tuple[tuple[str, Value], ...]


@dataclass(frozen=True)
class Value:
    results: ReplayIds = frozenset()
    errors: ReplayIds = frozenset()
    closures: frozenset[Closure] = frozenset()

    def join(self, other: Value) -> Value:
        return Value(self.results | other.results, self.errors | other.errors, self.closures | other.closures)


UNKNOWN = Value()


@dataclass(frozen=True)
class Observation:
    returned: Value = UNKNOWN
    statuses: ReplayIds = frozenset()
    comparisons: ReplayIds = frozenset()
    driven: ReplayIds = frozenset()

    @classmethod
    def replay(cls, source: int) -> Observation:
        ids = frozenset({source})
        return cls(returned=Value(results=ids), driven=ids)


def parameter_values(parameters: tuple[tuple[str, ...], ...], arguments: tuple[Value, ...]) -> dict[str, Value]:
    return {
        name: arguments[index] if index < len(arguments) else UNKNOWN
        for index, group in enumerate(parameters)
        for name in group
    }


class ReplayValues:
    """Track values separately from the observations made about them."""

    def __init__(
        self,
        body: list[str],
        parameters: dict[str, Value],
        result_of: Callable[[RustPath, tuple[Value, ...]], Observation],
        new_replay: Callable[[], int],
    ) -> None:
        self.body = body
        self.result_of = result_of
        self.new_replay = new_replay
        self.values = [UNKNOWN] * len(body)
        self.payload_reads: dict[int, ReplayIds] = {}
        self.call_comparisons: dict[int, ReplayIds] = {}
        self.scopes: list[tuple[int, dict[str, Value]]] = [(len(body), parameters)]
        self.groups: list[int] = []
        self.bindings: dict[int, list[Binding]] = defaultdict(list)
        self.matches: dict[int, list[tuple[int, int, tuple[str, ...]]]] = defaultdict(list)
        self.returns: list[range] = []
        self.manual = Observation.replay(new_replay()) if checked_trace_loop(body) else Observation()
        self.driven = set(self.manual.driven)
        self.statuses: set[int] = set()

    def mark(self, index: int, value: Value) -> None:
        self.values[index] = value
        if value.errors:
            self.payload_reads[index] = value.errors

    def forward(self, index: int, receiver: int) -> None:
        self.payload_reads.pop(receiver, None)
        self.mark(index, self.values[receiver])

    def observe_call(self, index: int, called: Observation) -> None:
        self.statuses.update(called.statuses)
        self.driven.update(called.driven)
        if called.comparisons:
            previous = self.call_comparisons.get(index, frozenset())
            self.call_comparisons[index] = previous | called.comparisons

    def invoke(self, index: int, function: Value, arguments: tuple[Value, ...] = ()) -> tuple[Value, ReplayIds]:
        returned = UNKNOWN
        driven = set()
        for closure in function.closures:
            scope = dict(closure.captures)
            scope.update(parameter_values(closure.parameters, arguments))
            invoked = ReplayValues(list(closure.body), scope, self.result_of, self.new_replay).scan()
            self.observe_call(index, invoked)
            returned = returned.join(invoked.returned)
            driven.update(invoked.driven)
        return returned, frozenset(driven)

    def method_result(self, index: int, name: str, receiver: int, arguments: tuple[Value, ...]) -> None:
        value = self.values[receiver]
        if name in CALLBACK_METHODS or (value.results and name in RESULT_METHODS):
            for callback in arguments:
                parameter = (
                    (Value(errors=value.results | value.errors),)
                    if name in {"is_err_and", "map_err", "inspect_err"}
                    else ()
                )
                self.invoke(index, callback, parameter)
        if name in PRESENCE_METHODS:
            self.payload_reads.pop(receiver, None)
            if name in STATUS_METHODS:
                self.statuses.update(value.results)
        elif name in BORROW_METHODS or (value.errors and name in {"expect", "unwrap"}):
            self.forward(index, receiver)
        elif value.results and name in RESULT_METHODS:
            self.forward(index, receiver)
        elif value.results and name in ERROR_METHODS:
            self.mark(index, Value(errors=value.results))
        elif is_named_replay(name):
            called = Observation.replay(self.new_replay())
            self.observe_call(index, called)
            self.mark(index, called.returned)

    def finish_call(self, index: int, opening: int) -> None:
        name_index = call_name_index(self.body, opening)
        before = self.body[opening - 1] if opening else ""
        spelling = self.body[name_index] if name_index >= 0 else ""
        name = rust_identifier(spelling)
        arguments = tuple(self.value(span) for span in argument_spans(self.body, opening + 1, index))
        if not name.isidentifier() or spelling in {"if", "in", "match", "return", "while"}:
            if before == ")":
                value, _ = self.invoke(index, self.values[opening - 1], arguments)
                self.mark(index, value)
            elif before != "!" and opening + 1 < index:
                self.forward(index, index - 1)
        elif name_index >= 2 and self.body[name_index - 1] == ".":
            self.method_result(index, name, name_index - 2, arguments)
        elif (scope := self.owner(name)) is not None and call_path(self.body, name_index) == (name,):
            value, _ = self.invoke(index, scope[name], arguments)
            self.mark(index, value)
        elif name == "catch_unwind" and arguments:
            _, driven = self.invoke(index, arguments[0])
            self.mark(index, Value(results=driven))
        elif name == "AssertUnwindSafe" and arguments:
            self.mark(index, arguments[0])
        elif self.manual.driven and name in {"Ok", "Err"}:
            self.mark(index, self.manual.returned)
        else:
            called = self.result_of(call_path(self.body, name_index), arguments)
            self.observe_call(index, called)
            self.mark(index, called.returned)

    def assign(self, index: int) -> None:
        for binding in self.bindings.get(index, ()):
            value = self.values[binding.value_end - 1] if binding.value_end is not None else UNKNOWN
            if binding.error_pattern:
                value = Value(errors=value.results)
            for name in binding.names:
                target = self.owner(name) if binding.reassign else self.scopes[-1][1]
                if target is not None:
                    target[name] = value

    def owner(self, name: str) -> dict[str, Value] | None:
        return next((scope for _, scope in reversed(self.scopes) if name in scope), None)

    def read_name(self, index: int, token: str) -> None:
        name = rust_identifier(token)
        previous = self.body[index - 1] if index else ""
        if not name.isidentifier() or previous in {".", ":"}:
            return
        if (scope := self.owner(name)) is not None:
            self.mark(index, scope[name])

    def value(self, span: range) -> Value:
        span = ungroup(self.body, span)
        return self.values[span.stop - 1] if span else UNKNOWN

    def defer_closure(self, closure: ClosureSpan) -> None:
        captures: dict[str, Value] = {}
        for _, scope in self.scopes:
            captures.update(scope)
        deferred = Closure(
            closure.parameters, tuple(self.body[closure.body.start : closure.body.stop]), tuple(captures.items())
        )
        self.mark(closure.end - 1, Value(closures=frozenset({deferred})))

    def visit_if(self, start: int, then: range, otherwise: range | None) -> int:
        self.visit(range(start + 1, then.start))
        original = [(scope, scope.copy()) for _, scope in self.scopes]
        self.visit(then)
        then_scopes = [scope.copy() for scope, _ in original]
        for scope, before in original:
            scope.update(before)
        if otherwise is not None:
            self.visit(otherwise)
        for (scope, before), after_then in zip(original, then_scopes):
            for name in before:
                scope[name] = scope[name].join(after_then[name])
        last = (otherwise or then).stop - 1
        self.mark(last, self.value(then).join(self.value(otherwise) if otherwise is not None else UNKNOWN))
        return last + 1

    def visit_token(self, index: int, token: str) -> None:
        for end, scrutinee, names in self.matches.get(index, ()):
            value = Value(errors=self.values[scrutinee].results)
            self.scopes.append((end, dict.fromkeys(names, value)))
        if token in OPENERS:
            self.groups.append(index)
            if token == "{":
                close = closing_index(self.body, index)
                self.scopes.append((close + 1 if close is not None else len(self.body), {}))
        self.assign(index)
        binding = let_binding(self.body, index) if token == "let" else reassignment(self.body, index)
        if binding:
            end, assignment = binding
            self.bindings[end].append(assignment)
        elif token == "match":
            opening = next_symbol(self.body, index + 1, {"{"})
            for start, end, names in match_arms(self.body, opening):
                self.matches[start].append((end, opening - 1, names))
        elif token == "return":
            end = next_symbol(self.body, index + 1, {";", "}"})
            self.returns.append(range(index + 1, end))
        elif token in CLOSERS and self.groups:
            opening = self.groups.pop()
            if token == ")":
                self.finish_call(index, opening)
            elif token == "}" and opening + 1 < index:
                self.forward(index, index - 1)
        else:
            self.read_name(index, token)

    def visit(self, span: range) -> None:
        index = span.start
        while index < span.stop:
            while index >= self.scopes[-1][0]:
                self.scopes.pop()
            token = self.body[index]
            if token == "if" and (branches := if_branches(self.body, index)):
                index = self.visit_if(index, *branches)
            elif token == "|" and (closure := closure_span(self.body, index)) and closure.end > index:
                self.defer_closure(closure)
                index = closure.end
            elif (end := deferred_item_end(self.body, index)) is not None:
                index = end
            else:
                self.visit_token(index, token)
                index += 1

    def scan(self) -> Observation:
        span = range(len(self.body))
        self.visit(span)
        returned = self.value(span)
        for value in self.returns:
            returned = returned.join(self.value(value))
        comparisons = compared_replays(
            self.body, self.payload_reads, self.call_comparisons, lambda operand: self.value(operand).results
        )
        return Observation(returned, frozenset(self.statuses), comparisons, frozenset(self.driven))
