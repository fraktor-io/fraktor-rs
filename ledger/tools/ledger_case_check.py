#!/usr/bin/env python3
"""Static ledger checks for cases outside the main test file (issue #225).

Shared by pekko_baseline.check-ledger, verify_red, verify_green and
record_already_green. The node checks live in ledger_node_check, the
outside field in ledger_outside_check, the approval and reason fields in
ledger_case_fields, and the no-PyYAML guard in ledger_no_yaml. This module
keeps the import surface those callers use and reads the ledger.
"""

from pathlib import Path

from ledger_case_fields import (
    NOT_COUNTED,
    NOT_COUNTED_KINDS,
    OUTSIDE,
    _approved_count,
    _approved_names,
    _check_not_counted,
)
from ledger_case_paths import _crate_dir
from ledger_no_yaml import check_without_pyyaml
from ledger_node_check import _check_carried, _check_counts, check_node, check_nodes

__all__ = (
    "NOT_COUNTED",
    "NOT_COUNTED_KINDS",
    "OUTSIDE",
    "_approved_count",
    "_approved_names",
    "_check_carried",
    "_check_counts",
    "_check_not_counted",
    "_crate_dir",
    "check_node",
    "check_nodes",
    "check_without_pyyaml",
    "find_node",
    "lineage_errors_for_nodes",
    "load_ledger",
    "node_exceptions",
)


def load_ledger(path):
    """Return (nodes, error). nodes is None when the ledger cannot be read."""
    import excluded_approvals
    import yaml

    try:
        text = Path(path).read_text(encoding="utf-8")
    except OSError as error:
        return None, f"{path}: {error}"
    try:
        doc = yaml.load(text, Loader=excluded_approvals.ledger_loader()) or {}
    except (yaml.YAMLError, ValueError) as error:
        return None, f"{path}: invalid ledger YAML: {error}"
    nodes = doc.get("nodes") if isinstance(doc, dict) else None
    if not isinstance(nodes, list):
        return None, f"{path}: ledger has no nodes list"
    return nodes, None


def find_node(nodes, node_id):
    return [n for n in nodes if isinstance(n, dict) and n.get("id") == node_id]


def node_exceptions(node):
    """True when the node carries a non-empty exception field."""
    if not isinstance(node, dict):
        return False
    rust = node.get("rust") if isinstance(node.get("rust"), dict) else {}
    cases = node.get("cases") if isinstance(node.get("cases"), dict) else {}
    for value in (rust.get(OUTSIDE), rust.get(NOT_COUNTED), cases.get("carried")):
        if isinstance(value, list) and value:
            return True
    return False


def lineage_errors_for_nodes(ledger_path, nodes, target_ids):
    """Return the lineage problems of the target rows only (issue #463 A7/M1).

    ``nodes`` is the whole ledger so a predecessor's successor is resolved
    against the real rows. Problems are filtered to the target ids; the
    ledger-wide ``retired`` key is returned only when a target carries cases.
    """
    import lineage

    target_ids = set(target_ids)
    try:
        retired = lineage.load_retired(str(ledger_path))
        problems = lineage.lineage_problems(nodes, retired)
    except Exception as error:  # noqa: BLE001 - an unreadable ledger is a rejection
        return [f"the lineage of the ledger cannot be checked: {error}"]
    carried = any(
        isinstance(node, dict)
        and node.get("id") in target_ids
        and isinstance(node.get("cases"), dict)
        and isinstance(node["cases"].get("carried"), list)
        and node["cases"]["carried"]
        for node in nodes
    )
    keys = set(target_ids)
    if carried:
        keys.add("retired")
    errors = []
    for key in sorted(keys):
        for problem in problems.get(key, []):
            errors.append(f"{key}: {problem}")
    return errors
