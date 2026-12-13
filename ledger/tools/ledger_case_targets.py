#!/usr/bin/env python3
"""Per-target helpers for the ledger case checks (issue #225).

classify_target backs verify_red's static gate for one response row;
full_names_for_outside backs verify_green's --exact evidence runs.
The node checks themselves live in ledger_case_check.
"""

from pathlib import Path

from ledger_case_check import (
    NOT_COUNTED,
    OUTSIDE,
    check_nodes,
    check_without_pyyaml,
    find_node,
    lineage_errors_for_nodes,
    load_ledger,
    node_exceptions,
)
from ledger_case_paths import _own_crate_dir, _resolve_repo_path
from ledger_rust_cases import build_module_map
from ledger_test_runs import test_run_for


def full_names_for_outside(node, repo_root):
    """Return ([(test run, full test name)], errors) for a node's outside cases.

    Each case is run where the tests of the crate that contains its file run
    (ledger_test_runs.TEST_RUNS). The full name joins that run's prefix, the
    module path that reaches the file from the crate entry point, and the
    in-file test name.
    """
    repo_root = Path(repo_root)
    rust = node.get("rust") if isinstance(node.get("rust"), dict) else {}
    outside = rust.get(OUTSIDE)
    if not isinstance(outside, list) or not outside:
        return [], []
    module_maps = {}
    names = []
    errors = []
    for entry in outside:
        if not isinstance(entry, dict):
            continue
        file, test = entry.get("file"), entry.get("test")
        if not (isinstance(file, str) and isinstance(test, str)):
            continue
        resolved = _resolve_repo_path(repo_root, file)
        crate_dir = _own_crate_dir(repo_root, resolved) if resolved is not None else None
        if crate_dir is None:
            errors.append(f"{node.get('id')}: cannot find the crate of {file}")
            continue
        run, reason = test_run_for(repo_root, crate_dir)
        if run is None:
            errors.append(f"{node.get('id')}: no test run reaches {file}: {reason}")
            continue
        if crate_dir not in module_maps:
            module_maps[crate_dir] = build_module_map(crate_dir / "src")
        paths = module_maps[crate_dir].get(str(resolved), [])
        if len(paths) != 1:
            errors.append(f"{node.get('id')}: {file} is not reached by exactly one module path")
            continue
        names.append((run, run.full_name(paths[0], test)))
    return names, errors


def classify_target(ledger_path, node_id, crate, test_file, repo_root, pekko_root):
    """Classify one target row for verify_red (issue #225).

    Returns (classification, detail). classification is None when the row
    passes and carries no exception field, ledger_rejected when the row
    fails the shared static check or disagrees with the response, and
    manual_verification_required when the row is sound but its raw cargo
    count cannot be recorded automatically. A ledger the strict loader
    refuses is rejected when the exception fields are involved or when
    the text is not parseable YAML at all; other refusals (duplicate
    keys, aliases) keep the legacy behaviour of the approval counters,
    which detect those problems themselves.
    """
    try:
        nodes, error = load_ledger(ledger_path)
    except ImportError:
        detail = check_without_pyyaml(ledger_path, node_id)
        return ("ledger_rejected", detail) if detail is not None else (None, "")
    if error is not None:
        try:
            text = Path(ledger_path).read_text(encoding="utf-8")
        except OSError:
            text = ""
        if OUTSIDE in text or NOT_COUNTED in text:
            return "ledger_rejected", error
        try:
            import yaml

            yaml.load(text, Loader=yaml.SafeLoader)
        except (yaml.YAMLError, ValueError):
            return "ledger_rejected", error
        return None, ""
    matches = find_node(nodes, node_id)
    if len(matches) > 1:
        return "ledger_rejected", f"{node_id}: the ledger has {len(matches)} rows with this id"
    if not matches:
        return None, ""
    target = matches[0]
    rust = target.get("rust") if isinstance(target.get("rust"), dict) else {}
    if rust.get("crate") is not None and rust.get("crate") != crate:
        return "ledger_rejected", (
            f"{node_id}: response crate {crate} does not match the ledger crate {rust.get('crate')}"
        )
    if rust.get("test_file") is not None and rust.get("test_file") != test_file:
        return "ledger_rejected", (
            f"{node_id}: response test_file {test_file} does not match the ledger test_file {rust.get('test_file')}"
        )
    errors = check_nodes([target], repo_root, pekko_root)
    errors.extend(lineage_errors_for_nodes(ledger_path, nodes, [node_id]))
    if errors:
        return "ledger_rejected", "; ".join(errors)
    if node_exceptions(target):
        return "manual_verification_required", (
            f"{node_id}: the row carries cases outside the main test file, "
            "tests_not_counted or carried cases, so a raw cargo count "
            "cannot be recorded automatically"
        )
    return None, ""
