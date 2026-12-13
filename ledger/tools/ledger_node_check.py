#!/usr/bin/env python3
"""Node-level ledger checks for the #225 case accounting (issue #225).

Verifies, for every node that registers a main test file, the equation

    ported = main #[test] functions
           - rust.tests_not_counted entries
           + rust.cases_outside_test_file entries
           + cases.carried entries whose rust_test is a different file
    - those counted tests that carry #[ignore] (#1609)

together with the recorded counts and the approval record shapes.
"""

from pathlib import Path

from conditional_exclusion import conditional_exclusion_problems
from ledger_case_fields import NOT_COUNTED, OUTSIDE, _approved_names, _check_not_counted, _is_int, green_count_problems
from ledger_case_paths import _resolve_repo_path
from ledger_ignored_cases import carried_test, ignored_counted_tests
from ledger_outside_check import _check_outside, _check_overlaps
from ledger_rust_cases import parse_rust_tests


def _track_carried_test(resolved, entry, seen, index, prefix, errors):
    """Reject two carried entries that resolve to the same Rust test."""
    test = carried_test(parse_rust_tests(resolved) or [], entry)
    if test is None:
        return
    key = (str(resolved), test.name)
    if key in seen:
        errors.append(
            prefix + f"cases.carried[{index}] resolves to the same Rust test {test.name} as another carried case"
        )
    seen.add(key)


def _check_carried(cases, test_file, repo_root, prefix, errors):
    """Return (external carried count, carried case names)."""
    carried = cases.get("carried")
    if carried is not None and not isinstance(carried, list):
        errors.append(prefix + "cases.carried must be an array")
        return 0, []
    resolved_main = _resolve_repo_path(repo_root, test_file) if isinstance(test_file, str) and test_file else None
    external = 0
    names = []
    seen = set()
    for index, entry in enumerate(carried or []):
        if not isinstance(entry, dict):
            errors.append(prefix + f"cases.carried[{index}] must be a mapping")
            continue
        name = entry.get("name")
        if isinstance(name, str) and name.strip():
            names.append(name.strip())
        rust_test = entry.get("rust_test")
        if not (isinstance(rust_test, str) and rust_test.strip()):
            errors.append(prefix + f"cases.carried[{index}].rust_test must be a non-empty string")
            continue
        resolved = _resolve_repo_path(repo_root, rust_test)
        if resolved is None:
            errors.append(prefix + f"cases.carried[{index}].rust_test {rust_test} must be a repository-relative path")
            continue
        if not resolved.is_file():
            errors.append(prefix + f"cases.carried[{index}].rust_test {rust_test} does not name an existing file")
            continue
        if resolved_main is None or resolved != resolved_main:
            external += 1
        _track_carried_test(resolved, entry, seen, index, prefix, errors)
    return external, names


def _check_counts(
    node, cases, computed, original_cases, prefix, errors, carried_count=0, candidate=False, unstarted=False
):
    """Check the recorded counts against the computed ported count."""
    total, ported, passing = cases.get("total"), cases.get("ported"), cases.get("passing")
    for key, value in (("total", total), ("ported", ported), ("passing", passing)):
        if value is not None and not _is_int(value):
            errors.append(prefix + f"cases.{key} must be an integer or null, got {value!r}")
    if any(_is_int(value) and value < 0 for value in (total, ported, passing)):
        errors.append(prefix + "cases counts must not be negative")
    if candidate:
        ported = passing = None
    elif ported is None:
        consistent = _is_int(total) and computed is not None and total == computed
        if not (unstarted or consistent):
            errors.append(prefix + f"cases.ported must be an integer; the ledger equation gives {computed}")
    if _is_int(ported) and ported != computed:
        errors.append(prefix + f"cases.ported is {ported} but the ledger equation gives {computed}")
    if _is_int(ported) and _is_int(total) and ported > total:
        errors.append(prefix + f"cases.ported {ported} exceeds cases.total {total}")
    if _is_int(passing) and _is_int(ported) and passing > ported:
        errors.append(prefix + f"cases.passing {passing} exceeds cases.ported {ported}")
    if original_cases is not None and not candidate:
        if not _is_int(total):
            errors.append(prefix + f"cases.total must be an integer when the original has {len(original_cases)} cases")
        elif total != len(original_cases):
            errors.append(prefix + f"cases.total is {total} but the original has {len(original_cases)} cases")
    if node.get("status") != "green":
        return
    errors.extend(green_count_problems(cases, carried_count, prefix))


def check_node(node, repo_root, pekko_root, source_verified, completion=False):
    """Return the static violations of one ledger node (list of strings)."""
    repo_root = Path(repo_root)
    prefix = f"{node.get('id')}: "
    errors = []
    errors.extend(conditional_exclusion_problems(node, repo_root, prefix=prefix, completion=completion))
    rust = node.get("rust")
    if rust is not None and not isinstance(rust, dict):
        return [prefix + "rust must be a mapping"]
    rust = rust if isinstance(rust, dict) else {}
    cases = node.get("cases")
    if cases is not None and not isinstance(cases, dict):
        return [prefix + "cases must be a mapping"]
    cases = cases if isinstance(cases, dict) else {}
    status = node.get("status")
    for key in ("excluded", "not_built"):
        value = cases.get(key)
        if value is not None and not isinstance(value, list):
            errors.append(prefix + f"cases.{key} must be an array or null, got {value!r}")
    import mixed_completion

    outside, not_counted = rust.get(OUTSIDE), rust.get(NOT_COUNTED)
    if OUTSIDE in rust and not isinstance(outside, list):
        errors.append(prefix + f"rust.{OUTSIDE} must be an array, got {outside!r}")
        outside = None
    if NOT_COUNTED in rust and not isinstance(not_counted, list):
        errors.append(prefix + f"rust.{NOT_COUNTED} must be an array, got {not_counted!r}")
        not_counted = None
    unstarted_row = (
        status in ("unported", "red")
        and cases.get("total") is None
        and cases.get("ported") is None
        and cases.get("passing") is None
        and not outside
        and not not_counted
        and cases.get("carried") in (None, [])
    )
    if not unstarted_row:
        errors.extend(mixed_completion.category_overlap_errors(cases, prefix))
    test_file = rust.get("test_file")
    candidate = completion and status != "green"
    ignored = ignored_counted_tests(node, repo_root)
    if ignored and status == "green":
        errors.append(
            prefix + "a green node has counted tests under #[ignore], which are not "
            f"ported cases (#1609): {', '.join(test.label for test in ignored)}"
        )
    error_state = {
        "node": node,
        "cases": cases,
        "repo_root": repo_root,
        "prefix": prefix,
        "errors": errors,
        "candidate": candidate,
        "ignored": ignored,
    }
    if not isinstance(test_file, str) or not test_file:
        error_state.update({"outside": outside, "not_counted": not_counted})
        return _check_without_main_file(error_state)
    main_path = repo_root / test_file
    main_tests = parse_rust_tests(main_path) if main_path.is_file() else None
    if main_tests is None:
        errors.append(prefix + f"main test file {test_file} is missing or unreadable")
        carried_external, carried_names = _check_carried(cases, test_file, repo_root, prefix, errors)
        _check_counts(node, cases, None, None, prefix, errors, carried_count=len(carried_names), candidate=candidate)
        return errors
    error_state.update(
        {
            "outside": outside,
            "not_counted": not_counted,
            "pekko_root": pekko_root,
            "source_verified": source_verified,
            "completion": completion,
        }
    )
    return _check_main_file(error_state, main_tests, test_file)


def _check_without_main_file(state):
    """Check a row that registers no main test file."""
    node, cases, errors = state["node"], state["cases"], state["errors"]
    outside, not_counted = state["outside"], state["not_counted"]
    repo_root, prefix = state["repo_root"], state["prefix"]
    if outside:
        errors.append(prefix + f"rust.{OUTSIDE} is registered without a main test_file")
    if not_counted:
        errors.append(prefix + f"rust.{NOT_COUNTED} is registered without a main test_file")
    carried_external, carried_names = _check_carried(cases, None, repo_root, prefix, errors)
    unstarted = node.get("status") != "green" and not outside and not not_counted and not carried_names
    # Without a main file only the carried tests are counted (outside entries are an error above).
    ignored_carried = sum(1 for test in state["ignored"] if test.source == "carried")
    _check_counts(
        node,
        cases,
        carried_external - ignored_carried,
        None,
        prefix,
        errors,
        carried_count=len(carried_names),
        candidate=state["candidate"],
        unstarted=unstarted,
    )
    return errors


def _check_main_file(state, main_tests, test_file):
    """Check a row that registers a main test file."""
    node, cases, errors = state["node"], state["cases"], state["errors"]
    outside, not_counted = state["outside"], state["not_counted"]
    repo_root, pekko_root = state["repo_root"], state["pekko_root"]
    source_verified, prefix = state["source_verified"], state["prefix"]
    status = node.get("status")
    carried_external, carried_names = _check_carried(cases, test_file, repo_root, prefix, errors)
    deducted = _check_not_counted(
        not_counted, [t.name for t in main_tests], prefix, errors, repo_root=repo_root, carried=bool(carried_names)
    )
    outside_entries, original_cases = [], None
    if outside:
        env = {
            "test_file": test_file,
            "repo_root": repo_root,
            "pekko_root": pekko_root,
            "source_verified": source_verified,
            "prefix": prefix,
            "errors": errors,
        }
        outside_entries, original_cases = _check_outside(node, outside, env)
    if outside:
        data = {
            "cases": cases,
            "outside_entries": outside_entries,
            "carried_names": carried_names,
            "main_tests": main_tests,
            "deducted": deducted,
            "original_cases": original_cases,
        }
        _check_overlaps(data, prefix, errors)
    if state["completion"]:
        import mixed_completion

        if not outside:
            _total, original_cases = mixed_completion.original_case_total(
                node.get("id"), pekko_root, source_verified, prefix, errors
            )
        for kind in ("excluded", "not_built"):
            _names, valid = _approved_names(cases.get(kind), kind)
            if not valid:
                errors.append(prefix + f"cases.{kind} has an unapproved or duplicate record")
    computed = (
        len(main_tests) - len(deducted) + (len(outside) if outside else 0) + carried_external - len(state["ignored"])
    )
    unstarted = (
        status in ("unported", "red")
        and cases.get("total") is None
        and cases.get("passing") is None
        and not outside
        and not not_counted
        and not carried_names
    )
    _check_counts(
        node,
        cases,
        computed,
        original_cases,
        prefix,
        errors,
        carried_count=len(carried_names),
        candidate=state["candidate"],
        unstarted=unstarted,
    )
    return errors


def check_nodes(nodes, repo_root, pekko_root, completion_ids=None):
    """Run check_node over all nodes, verifying the original source once."""
    repo_root = Path(repo_root)
    pekko_root = Path(pekko_root)
    completion_ids = set(completion_ids or ())
    needs_source = bool(completion_ids) or any(
        isinstance(n, dict)
        and isinstance(n.get("rust"), dict)
        and isinstance(n["rust"].get(OUTSIDE), list)
        and bool(n["rust"][OUTSIDE])
        for n in nodes
    )
    source_verified = True
    source_error = None
    if needs_source:
        import pekko_baseline

        try:
            baseline = pekko_baseline.load()
            pekko_baseline.source_tag(baseline, pekko_root)
        except Exception as error:  # noqa: BLE001 - reported as a ledger rejection
            source_verified = False
            source_error = str(error)
    errors = []
    if needs_source and not source_verified:
        errors.append(f"pekko source verification failed: {source_error}")
    for node in nodes:
        if not isinstance(node, dict):
            errors.append(f"ledger node is not a mapping: {node!r}")
            continue
        errors.extend(
            check_node(node, repo_root, pekko_root, source_verified, completion=node.get("id") in completion_ids)
        )
    return errors
