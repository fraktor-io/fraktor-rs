#!/usr/bin/env python3
"""Counted Rust tests that carry `#[ignore]` (issue #1609).

The two-stage rule of 2026-12-06: a case whose test still carries `#[ignore]`
is not a ported case, and a node with such a case is not green. The ledger
equation, the green check of `ledger_node_check` and `rollup.is_done` all read
the counted tests through `ignored_counted_tests`.
"""

from collections import namedtuple
from pathlib import Path

from ledger_case_fields import _check_not_counted
from ledger_case_names import case_from_comments, parse_case_string
from ledger_case_paths import _resolve_repo_path
from ledger_rust_source import parse_rust_tests

OUTSIDE = "cases_outside_test_file"
NOT_COUNTED = "tests_not_counted"

# source is "main", "outside" or "carried"; label is `file::test`.
IgnoredTest = namedtuple("IgnoredTest", ("source", "label"))


def carried_test(tests, entry):
    """The one Rust test a `cases.carried` entry names, or None.

    Matches the case name against the test comments first, then the function
    name, as `ledger_node_check` does for duplicate carried tests.
    """
    name = entry.get("name")
    if not (isinstance(name, str) and name.strip()):
        return None
    wanted = parse_case_string(name.strip())
    matches = [
        test
        for test in tests
        if case_from_comments(test.comments, section_heading=test.section_heading, allow_bare_quoted=True) == wanted
    ]
    if len(matches) != 1:
        matches = [test for test in tests if test.name.split("::")[-1] == wanted[1]]
    return matches[0] if len(matches) == 1 else None


def _mapping(value):
    return value if isinstance(value, dict) else {}


def _list(value):
    return value if isinstance(value, list) else []


def _tests(repo_root, file):
    resolved = _resolve_repo_path(repo_root, file) if isinstance(file, str) and file else None
    if resolved is None or not resolved.is_file():
        return resolved, []
    return resolved, parse_rust_tests(resolved) or []


def carried_names(cases):
    """The non-blank names of `cases.carried`, as `ledger_node_check._check_carried` collects them."""
    return [
        entry["name"].strip()
        for entry in _list(cases.get("carried"))
        if isinstance(entry, dict) and isinstance(entry.get("name"), str) and entry["name"].strip()
    ]


def ignored_counted_tests(node, repo_root):
    """Every counted test of the node that carries `#[ignore]`, as `IgnoredTest`.

    Counted tests are the main file's tests that `_check_not_counted` does not
    deduct (the same deduction the ledger equation uses), the
    `rust.cases_outside_test_file` tests, and the `cases.carried` tests in
    other files. Unreadable files count nothing; the ledger check reports them
    on its own.
    """
    repo_root = Path(repo_root)
    rust, cases = _mapping(node.get("rust")), _mapping(node.get("cases"))
    found = []
    main_file = rust.get("test_file")
    resolved_main, main_tests = _tests(repo_root, main_file)
    not_counted = rust.get(NOT_COUNTED)
    deducted = set(
        _check_not_counted(
            not_counted if isinstance(not_counted, list) else None,
            [test.name for test in main_tests],
            "",
            [],
            repo_root=repo_root,
            carried=bool(carried_names(cases)),
        )
    )
    found += [
        IgnoredTest("main", f"{main_file}::{test.name}")
        for test in main_tests
        if test.ignored and test.name not in deducted
    ]
    for entry in _list(rust.get(OUTSIDE)):
        entry = _mapping(entry)
        file, name = entry.get("file"), entry.get("test")
        _resolved, tests = _tests(repo_root, file)
        found += [
            IgnoredTest("outside", f"{file}::{test.name}") for test in tests if test.name == name and test.ignored
        ]
    for entry in _list(cases.get("carried")):
        entry = _mapping(entry)
        file = entry.get("rust_test")
        resolved, tests = _tests(repo_root, file)
        if resolved is None or resolved == resolved_main:
            continue
        test = carried_test(tests, entry)
        if test is not None and test.ignored:
            found.append(IgnoredTest("carried", f"{file}::{test.name}"))
        elif test is None and any(other.ignored for other in tests):
            # The entry names no single test, so it may be the ignored one: count it as ignored.
            found.append(
                IgnoredTest(
                    "carried", f"{file} ({entry.get('name')!r} names no single test, and the file has #[ignore] tests)"
                )
            )
    return found
