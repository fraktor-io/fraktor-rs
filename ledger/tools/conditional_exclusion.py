#!/usr/bin/env python3
# SPDX-License-Identifier: Apache-2.0
"""台帳ノードの条件付き除外（conditional_exclusion）の検証。

条件付き除外が登録されたノードは、必須の代替試験・Quint 不変条件のすべてが
`fulfilled: true`（かつ根拠 `evidence` 付き）になるまで、完了状態
（`green` / `do_not_port` / `not_built`）へ遷移できないことを機械検証する。
"""

from __future__ import annotations

from pathlib import Path

from excluded_approvals import is_approved_by_human
from ledger_case_paths import _resolve_repo_path

BLOCKED_STATUSES = ("green", "do_not_port", "not_built")
ALLOWED_ALTERNATIVE_KINDS = ("scaladsl_port", "rust_test", "quint_invariant", "rust_doc_test", "compile_test")


def _is_non_empty_str(value) -> bool:
    return isinstance(value, str) and bool(value.strip())


def _check_inquiry_doc(doc_path, repo_root: Path | None, prefix: str, errors: list[str]) -> None:
    if not _is_non_empty_str(doc_path):
        errors.append(prefix + "conditional_exclusion.inquiry_doc must be a non-empty string")
        return
    if repo_root is None:
        return
    docs_root = (Path(repo_root) / "docs").resolve()
    resolved = _resolve_repo_path(repo_root, doc_path)
    if resolved is None or docs_root not in resolved.parents or not resolved.is_file():
        errors.append(prefix + f"conditional_exclusion.inquiry_doc {doc_path!r} must name an existing file under docs/")


def _check_alternative(alt, index: int, prefix: str, errors: list[str]) -> bool:
    """Validate one alternative item and return True iff it is fulfilled."""
    label = f"conditional_exclusion.alternatives[{index}]"
    if not isinstance(alt, dict):
        errors.append(prefix + f"{label} must be a mapping")
        return False
    kind = alt.get("kind")
    if kind not in ALLOWED_ALTERNATIVE_KINDS:
        errors.append(prefix + f"{label}.kind {kind!r} is not one of {ALLOWED_ALTERNATIVE_KINDS}")
    for field in ("target", "description"):
        if not _is_non_empty_str(alt.get(field)):
            errors.append(prefix + f"{label}.{field} must be a non-empty string")
    fulfilled = alt.get("fulfilled")
    if type(fulfilled) is not bool:
        errors.append(prefix + f"{label}.fulfilled must be a boolean, got {fulfilled!r}")
        return False
    if fulfilled and not _is_non_empty_str(alt.get("evidence")):
        errors.append(prefix + f"{label}.evidence is required when fulfilled is true")
        return False
    return fulfilled


def conditional_exclusion_problems(
    node: dict, repo_root: Path | None = None, *, prefix: str = "", completion: bool = False
) -> list[str]:
    """Return validation violations for a node's conditional_exclusion block."""
    if not isinstance(node, dict):
        return []
    ce = node.get("conditional_exclusion")
    if ce is None:
        return []
    if not isinstance(ce, dict):
        return [prefix + f"conditional_exclusion must be a mapping, got {ce!r}"]

    errors: list[str] = []
    for field in ("bundle", "decision", "reason"):
        if not _is_non_empty_str(ce.get(field)):
            errors.append(prefix + f"conditional_exclusion.{field} must be a non-empty string")
    if not is_approved_by_human(ce):
        errors.append(prefix + "conditional_exclusion requires non-empty approved_by and YYYY-MM-DD approved_at")
    _check_inquiry_doc(ce.get("inquiry_doc"), repo_root, prefix, errors)

    alternatives = ce.get("alternatives")
    if not isinstance(alternatives, list) or not alternatives:
        errors.append(prefix + "conditional_exclusion.alternatives must be a non-empty array")
        unfulfilled = 1
    else:
        unfulfilled = sum(
            0 if _check_alternative(alt, idx, prefix, errors) else 1 for idx, alt in enumerate(alternatives)
        )

    status = node.get("status")
    if (status in BLOCKED_STATUSES or completion) and (unfulfilled > 0 or errors):
        errors.append(
            prefix
            + f"conditional_exclusion has {unfulfilled} unfulfilled alternative(s); "
            + f"node cannot be {status!r} until all alternatives are fulfilled"
        )
    return errors
