#!/usr/bin/env python3
"""Checks for rust.cases_outside_test_file (issue #225).

Validates the files, module paths, comments and original cases of the
outside entries, and rejects a case counted in the main file and outside.

Each outside file is checked against the crate that contains it, not the
crate of the main test file: a case may live in another crate of the
workspace (#950, after the kernel moved to fraktor-actor-kernel).
"""

from pathlib import Path

from ledger_case_fields import OUTSIDE, _is_int
from ledger_case_names import canonical_case, case_from_comments, parse_case_string
from ledger_case_paths import _own_crate_dir, _resolve_repo_path
from ledger_rust_cases import build_module_map, parse_rust_tests, read_scala_cases


def _original_cases(node_id, pekko_root, source_verified, prefix, errors):
    """Return the original's case set, or None when it cannot be used."""
    if not source_verified:
        errors.append(
            prefix + "the Pekko source is not a verified current baseline; "
            "cases outside the main test file cannot be checked"
        )
        return None
    original_path = Path(pekko_root) / str(node_id)
    if not original_path.is_file():
        errors.append(prefix + f"original source {node_id} is missing")
        return None
    read = read_scala_cases(original_path, require_heading=True)
    if read.unreadable is not None:
        errors.append(
            prefix + f"original source {node_id} uses a grammar that cannot be fully accounted for ({read.unreadable})"
        )
        return None
    return read.cases


def _allows_bare_quoted(node):
    """A developed row must name the heading; a not-yet-recorded row may not."""
    cases = node.get("cases") if isinstance(node.get("cases"), dict) else {}
    return node.get("status") != "green" and not _is_int(cases.get("ported"))


def _check_outside_entry(entry, ctx, errors):
    """Validate one outside entry; return its parsed case or None."""
    prefix, label = ctx["prefix"], ctx["label"]
    if not isinstance(entry, dict):
        errors.append(prefix + f"{label} must be a mapping")
        return None
    case, file, test = entry.get("case"), entry.get("file"), entry.get("test")
    for key, value in (("case", case), ("file", file), ("test", test)):
        if not (isinstance(value, str) and value.strip()):
            errors.append(prefix + f"{label}.{key} must be a non-empty string")
    if not all(isinstance(v, str) and v.strip() for v in (case, file, test)):
        return None
    parsed_case = parse_case_string(case)
    canon = canonical_case(parsed_case, ctx["original_cases"])
    if canon in ctx["seen_cases"]:
        errors.append(prefix + f"{label} duplicates the case {case}")
    ctx["seen_cases"].add(canon)
    resolved_file = _resolve_repo_path(ctx["repo_root"], file)
    if resolved_file is None:
        errors.append(prefix + f"{label}.file {file} must be a repository-relative path")
        return None
    if (resolved_file, test) in ctx["seen_functions"]:
        errors.append(prefix + f"{label} duplicates the function {test} in {file}")
    ctx["seen_functions"].add((resolved_file, test))
    if ctx["resolved_main"] is not None and resolved_file == ctx["resolved_main"]:
        errors.append(
            prefix + f"{label}.file {file} is the main test file; cases outside the main test file must live elsewhere"
        )
        return None
    crate_dir = _own_crate_dir(ctx["repo_root"], resolved_file)
    crate_src = crate_dir / "src" if crate_dir is not None else None
    if crate_src is None or crate_src not in resolved_file.parents or not resolved_file.name.endswith("_test.rs"):
        errors.append(prefix + f"{label}.file {file} is not a *_test.rs under the src of the crate that contains it")
        return None
    if not resolved_file.is_file():
        errors.append(prefix + f"{label}.file {file} does not exist")
        return None
    module_maps = ctx["module_maps"]
    if crate_src not in module_maps:
        module_maps[crate_src] = build_module_map(crate_src)
    module_paths = module_maps[crate_src].get(str(resolved_file), [])
    if len(module_paths) != 1:
        errors.append(
            prefix + f"{label}.file {file} is not reached by exactly one module path from the crate entry point"
        )
    matches = [t for t in (parse_rust_tests(resolved_file) or []) if t.name == test]
    if len(matches) != 1:
        errors.append(prefix + f"{label}.test {test} does not match exactly one test function in {file}")
        return None
    attributed = case_from_comments(
        matches[0].comments, section_heading=matches[0].section_heading, allow_bare_quoted=ctx["allow_bare_quoted"]
    )
    if attributed != parsed_case:
        errors.append(
            prefix + f"{label} case {case} does not match the comment before {test} in {file} (found {attributed})"
        )
    if ctx["original_cases"] is not None:
        if canon not in ctx["original_cases"]:
            errors.append(prefix + f"{label} case {case} is not a case of the original")
    return parsed_case


def _check_outside(node, outside, env):
    """Validate the outside field; return (entries, original case set)."""
    test_file, repo_root = env["test_file"], env["repo_root"]
    prefix, errors = env["prefix"], env["errors"]
    original_cases = _original_cases(node.get("id"), env["pekko_root"], env["source_verified"], prefix, errors)
    ctx = {
        "prefix": prefix,
        "test_file": test_file,
        "repo_root": repo_root,
        "resolved_main": _resolve_repo_path(repo_root, test_file),
        "original_cases": original_cases,
        "allow_bare_quoted": _allows_bare_quoted(node),
        "module_maps": {},
        "seen_cases": set(),
        "seen_functions": set(),
    }
    entries = []
    for index, entry in enumerate(outside):
        ctx["label"] = f"rust.{OUTSIDE}[{index}]"
        parsed = _check_outside_entry(entry, ctx, errors)
        if parsed is not None:
            entries.append(parsed)
    return entries, original_cases


def _check_overlaps(data, prefix, errors):
    """Reject the same original case appearing in two categories."""
    cases, outside_entries = data["cases"], data["outside_entries"]
    carried_names, main_tests = data["carried_names"], data["main_tests"]
    deducted, original_cases = data["deducted"], data["original_cases"]

    def canon(raw):
        return canonical_case(parse_case_string(raw), original_cases)

    outside_canon = {canonical_case(c, original_cases) for c in outside_entries}
    for key in ("excluded", "not_built"):
        records = cases.get(key)
        if isinstance(records, list):
            for record in records:
                if isinstance(record, dict) and isinstance(record.get("name"), str):
                    if canon(record["name"].strip()) in outside_canon:
                        errors.append(prefix + f"case {record['name']} is in both rust.{OUTSIDE} and cases.{key}")
    for name in carried_names:
        if canon(name) in outside_canon:
            errors.append(prefix + f"case {name} is in both rust.{OUTSIDE} and cases.carried")
    for test in main_tests:
        if test.name in deducted:
            continue
        attributed = case_from_comments(test.comments, section_heading=test.section_heading, allow_bare_quoted=True)
        if attributed is None:
            errors.append(prefix + f"the case of main test {test.name} cannot be determined from its preceding comment")
            continue
        resolved = canonical_case(attributed, original_cases)
        if original_cases is not None and resolved not in original_cases:
            errors.append(
                prefix + f"the case of main test {test.name} ({attributed[0]}: "
                f"{attributed[1]}) is not a case of the original"
            )
        elif resolved in outside_canon:
            errors.append(
                prefix + f"case {attributed[0]}: {attributed[1]} is counted in the main file and in rust." + OUTSIDE
            )
