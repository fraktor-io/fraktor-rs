#!/usr/bin/env python3
"""Mixed completion judgement for ledger rows (issue #271, design section 4).

A row that mixes ported cases with approved excluded / not_built
categories and carried cases completes only when the original count,
the #225 ported count and this run's passing evidence agree. Shared by
ledger_case_check (the static side) and verify_green (the candidate
side). Nothing here writes the ledger.
"""

import json
import re
import subprocess
from pathlib import Path

import ledger_case_check
from ledger_ignored_cases import ignored_counted_tests
from ledger_rust_cases import parse_rust_tests, read_scala_cases


def category_overlap_errors(cases, prefix):
    """Reject a case name (stripped of surrounding space) in two categories.

    Covers the three pairs carried/excluded, carried/not_built and
    excluded/not_built. Case-name normalisation against the original
    and membership in the original are a separate issue's scope.
    """

    def names_of(key):
        records = cases.get(key)
        if not isinstance(records, list):
            return []
        return [
            record["name"].strip()
            for record in records
            if isinstance(record, dict) and isinstance(record.get("name"), str) and record["name"].strip()
        ]

    errors = []
    for key in ("carried", "excluded", "not_built"):
        names = names_of(key)
        for name in sorted({n for n in names if names.count(n) > 1}):
            errors.append(prefix + f"case {name} is duplicated in cases.{key}")
    pools = {key: set(names_of(key)) for key in ("carried", "excluded", "not_built")}
    for first, second in (("carried", "excluded"), ("carried", "not_built"), ("excluded", "not_built")):
        for name in sorted(pools[first] & pools[second]):
            errors.append(prefix + f"case {name} is in both cases.{first} and cases.{second}")
    return errors


def original_case_total(node_id, pekko_root, source_verified, prefix, errors):
    """Return (original case total, case set) for a completion check, or (None, None).

    Scala cases are counted by the shared parser, which must account
    for the whole file. Java cases share verify_red's @Test count.
    A missing original, an unverified source, or a grammar the parser
    cannot fully account for appends an error and returns None.
    """
    if not source_verified:
        errors.append(
            prefix + "the Pekko source is not a verified current baseline; the original case count cannot be checked"
        )
        return None, None
    original_path = Path(pekko_root) / str(node_id)
    if not original_path.is_file():
        errors.append(prefix + f"original source {node_id} is missing")
        return None, None
    if str(node_id).endswith(".java"):
        import verify_red

        total = verify_red.count_original_cases(str(node_id))
        if total is None:
            errors.append(prefix + f"original source {node_id} uses a grammar that cannot be fully accounted for")
            return None, None
        return total, {("java", index) for index in range(total)}
    read = read_scala_cases(original_path)
    if read.unreadable is not None:
        errors.append(
            prefix + f"original source {node_id} uses a grammar that cannot be fully accounted for ({read.unreadable})"
        )
        return None, None
    return len(read.cases), read.cases


def computed_ported(node, repo_root):
    """The #225 ported count of one node, or None when it cannot be counted."""
    repo_root = Path(repo_root)
    rust = node.get("rust") if isinstance(node.get("rust"), dict) else {}
    cases = node.get("cases") if isinstance(node.get("cases"), dict) else {}
    test_file = rust.get("test_file")
    if not isinstance(test_file, str) or not test_file:
        return None
    main_path = repo_root / test_file
    main_tests = parse_rust_tests(main_path) if main_path.is_file() else None
    if main_tests is None:
        return None
    errors = []
    carried_external, carried_names = ledger_case_check._check_carried(
        cases, test_file, repo_root, f"{node.get('id')}: ", errors
    )
    if errors:
        return None
    deducted = ledger_case_check._check_not_counted(
        rust.get(ledger_case_check.NOT_COUNTED),
        [t.name for t in main_tests],
        f"{node.get('id')}: ",
        errors,
        repo_root=repo_root,
        carried=bool(carried_names),
    )
    if errors:
        return None
    outside = rust.get(ledger_case_check.OUTSIDE)
    return (
        len(main_tests)
        - len(deducted)
        + (len(outside) if isinstance(outside, list) else 0)
        + carried_external
        - len(ignored_counted_tests(node, repo_root))
    )


def _run_target_binary(crate: str, test_file: str):
    """Run one test file's binary; return (passed, failed, ignored) or None."""
    stem = Path(test_file).stem
    try:
        proc = subprocess.run(
            ["cargo", "test", "-p", crate, "--test", stem], capture_output=True, text=True, timeout=540
        )
    except Exception:  # noqa: BLE001
        return None
    out = proc.stdout + proc.stderr
    results = re.findall(
        r"^test result: (ok|FAILED)\. (\d+) passed; (\d+) failed; "
        r"(\d+) ignored;",
        out,
        re.MULTILINE,
    )
    if not results:
        return None
    passed = sum(int(r[1]) for r in results)
    failed = sum(int(r[2]) for r in results)
    ignored = sum(int(r[3]) for r in results)
    if proc.returncode != 0 or failed or any(r[0] != "ok" for r in results):
        return None
    return passed, failed, ignored


class CandidateRejected(Exception):
    """A static contradiction found while collecting this run's evidence."""


def _binary_statuses(crate: str, test_file: str):
    """Per-test statuses of one test file's binary, or None on failure."""
    stem = Path(test_file).stem
    try:
        proc = subprocess.run(
            ["cargo", "test", "-p", crate, "--test", stem], capture_output=True, text=True, timeout=540
        )
    except Exception:  # noqa: BLE001
        return None
    if proc.returncode != 0:
        return None
    statuses = {}
    for line in (proc.stdout + proc.stderr).splitlines():
        m = re.match(r"^test (\S+)(?: - should panic)? \.\.\. (ok|ignored|FAILED)\s*$", line.strip())
        if m:
            statuses[m.group(1)] = m.group(2)
    return statuses


def _candidate_passing(crate: str, target: dict):
    """Passing evidence for a completion candidate, from this run's tests.

    Counts the main file's counted tests and the carried tests in other
    files, each once, by their fully qualified file. An ignored counted
    test is not passing evidence. Returns the passing count, or None
    for an ordinary (non-ledger) failure.
    """
    from ledger_rust_cases import parse_rust_tests

    rust = target.get("rust") if isinstance(target.get("rust"), dict) else {}
    cases = target.get("cases") if isinstance(target.get("cases"), dict) else {}
    prefix = f"{target.get('id')}: "
    test_file = rust.get("test_file")
    main_path = Path(test_file) if isinstance(test_file, str) else None
    main_tests = parse_rust_tests(main_path) if main_path is not None and main_path.is_file() else None
    if main_tests is None:
        return None
    resolved_main = main_path.resolve() if main_path is not None else None
    deducted = {entry.get("test") for entry in (rust.get("tests_not_counted") or []) if isinstance(entry, dict)}
    counted = [test for test in main_tests if test.name not in deducted]
    statuses = _binary_statuses(crate, test_file)
    if statuses is None:
        return None
    passed_main = 0
    for test in counted:
        if statuses.get(test.name) != "ok":
            return None
        passed_main += 1
    passing = passed_main
    carried = cases.get("carried") if isinstance(cases.get("carried"), list) else []
    external = []
    for entry in carried:
        if isinstance(entry, dict) and isinstance(entry.get("rust_test"), str):
            resolved = Path(entry["rust_test"]).resolve()
            if resolved_main is None or resolved != resolved_main:
                external.append(entry)
    if external:
        from ledger_rust_cases import case_from_comments, parse_case_string

        statuses_by_file = {}
        seen_carried_tests = set()
        for entry in external:
            path = Path(entry["rust_test"]).resolve()
            key = str(path)
            if key not in statuses_by_file:
                file_statuses = _binary_statuses(crate, entry["rust_test"])
                if file_statuses is None:
                    return None
                statuses_by_file[key] = file_statuses
            file_tests = parse_rust_tests(path) if path.is_file() else None
            if file_tests is None:
                return None
            wanted = parse_case_string(str(entry.get("name", "")).strip())
            matches = [
                t
                for t in file_tests
                if case_from_comments(t.comments, section_heading=t.section_heading, allow_bare_quoted=True) == wanted
            ]
            if len(matches) != 1:
                leaf = str(entry.get("name", "")).strip()
                matches = [t for t in file_tests if t.name.split("::")[-1] == leaf]
            if len(matches) != 1:
                return None
            test_key = (key, matches[0].name)
            if test_key in seen_carried_tests:
                raise CandidateRejected(
                    prefix + "two carried cases resolve to the same Rust test "
                    f"{matches[0].name}; the ledger cannot count it twice"
                )
            seen_carried_tests.add(test_key)
            if statuses_by_file[key].get(matches[0].name) != "ok":
                return None
            passing += 1
    outside = rust.get("cases_outside_test_file")
    if isinstance(outside, list):
        passing += len(outside)
    return passing


def _approved_counts(cases, prefix):
    """Return (approved counts, rejection detail) for excluded and not_built."""
    counts = {}
    for kind in ("excluded", "not_built"):
        names, valid = ledger_case_check._approved_names(cases.get(kind), kind)
        if not valid:
            return None, prefix + f"cases.{kind} has an unapproved or duplicate record"
        counts[kind] = len(names)
    return counts, None


def _completion_payload(verified, passing):
    return {
        "node": verified["node"],
        "source_tag": verified["tag"],
        "source_commit": verified["commit"],
        "total": verified["total"],
        "ported": verified["ported"],
        "passing": passing,
    }


def _green_completion(crate, target, cases, verified, prefix):
    """Judge a green row from its stored counts and this run's evidence."""
    ported = verified["ported"]
    stored = (cases.get("total"), cases.get("ported"), cases.get("passing"))
    if stored != (verified["total"], ported, ported):
        return "rejected", (
            prefix + f"stored counts {stored} do not match the verified "
            f"completion (total={verified['total']}, ported={ported}, "
            f"passing={ported})"
        )
    try:
        evidence = _candidate_passing(crate, target)
    except CandidateRejected as error:
        return "rejected", str(error)
    if evidence != ported:
        return "ordinary", prefix + "the target tests do not supply the passing evidence"
    return "ok", _completion_payload(verified, ported)


def _saved_result_passing(crate, target, verified, prefix):
    """Return (kind, payload) for the saved already-green result, or ("none", None)."""
    result_path = Path(".fraktor-state/already-green-result.json")
    if not result_path.is_file():
        return "none", None
    try:
        saved = json.loads(result_path.read_text(encoding="utf-8"))
    except (OSError, ValueError):
        return "none", None
    if not (isinstance(saved, dict) and saved.get("classification") == "already_green"):
        return "none", None
    mismatches = []
    if saved.get("node") != verified["node"]:
        mismatches.append(f"node is {saved.get('node')}")
    if saved.get("source_tag") != verified["tag"]:
        mismatches.append(f"source_tag is {saved.get('source_tag')}")
    if saved.get("source_commit") != verified["commit"]:
        mismatches.append(f"source_commit is {saved.get('source_commit')}")
    if saved.get("original_cases") != verified["total"]:
        mismatches.append(f"original_cases is {saved.get('original_cases')}, not {verified['total']}")
    if mismatches:
        return "rejected", prefix + "the already-green result does not match this row: " + "; ".join(mismatches)
    saved_passing = saved.get("passed")
    if not isinstance(saved_passing, int):
        return "rejected", prefix + "the already-green result has no passing count"
    try:
        current = _candidate_passing(crate, target)
    except CandidateRejected as error:
        return "rejected", str(error)
    if current is None:
        return "ordinary", prefix + "the target tests do not supply the passing evidence"
    if current != saved_passing:
        return (
            "rejected",
            prefix + "the already-green result does not match this run: " + f"passed is {saved_passing}, not {current}",
        )
    return "ok", current


def completion_for_single(crate: str, target: dict):
    """Judge one response or ledger-fallback row as a mixed completion.

    Returns ("ok", verified counts), ("rejected", detail) for a static
    contradiction, or ("ordinary", detail) when the target tests do not
    supply the passing evidence. Nothing is written to the ledger.
    """
    import pekko_baseline

    node_id = target.get("id")
    prefix = f"{node_id}: "
    try:
        baseline = pekko_baseline.load()
        tag = pekko_baseline.source_tag(baseline, pekko_baseline.source_root())
    except Exception as error:  # noqa: BLE001
        return "rejected", prefix + f"the Pekko source is not a verified current baseline: {error}"
    errors: list[str] = []
    total, _cases = original_case_total(node_id, pekko_baseline.source_root(), True, prefix, errors)
    if total is None:
        return "rejected", "; ".join(errors) if errors else prefix + "the original cannot be counted"
    ported = computed_ported(target, Path.cwd())
    if ported is None:
        return "rejected", prefix + "the ported count cannot be computed from the main test file"
    cases = target.get("cases") if isinstance(target.get("cases"), dict) else {}
    overlap_errors = category_overlap_errors(cases, prefix)
    if overlap_errors:
        return "rejected", "; ".join(overlap_errors)
    approved_counts, approval_error = _approved_counts(cases, prefix)
    if approval_error is not None:
        return "rejected", approval_error
    verified = {"node": node_id, "tag": tag, "commit": baseline.commit, "total": total, "ported": ported}
    if target.get("status") == "green":
        return _green_completion(crate, target, cases, verified, prefix)
    kind, payload = _saved_result_passing(crate, target, verified, prefix)
    if kind in ("rejected", "ordinary"):
        return kind, payload
    passing = payload
    if passing is None:
        try:
            passing = _candidate_passing(crate, target)
        except CandidateRejected as error:
            return "rejected", str(error)
        if passing is None:
            return "ordinary", prefix + "the target tests do not supply the passing evidence"
    carried = cases.get("carried") if isinstance(cases.get("carried"), list) else []
    if (
        passing != ported
        or total != ported + approved_counts["excluded"] + approved_counts["not_built"]
        or ported < len(carried)
    ):
        return "rejected", (
            prefix + f"completion counts (total={total}, ported={ported}, "
            f"passing={passing}) do not satisfy total == ported + approved "
            f"excluded ({approved_counts['excluded']}) + approved "
            f"not_built ({approved_counts['not_built']}) with passing == ported"
        )
    return "ok", _completion_payload(verified, passing)
