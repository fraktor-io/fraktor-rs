#!/usr/bin/env python3
"""Repository path resolution for the ledger case checks (issue #225)."""

from pathlib import Path


def _resolve_repo_path(repo_root, raw_path):
    """Resolve a repository-relative path; None for absolute or escaping paths."""
    if not isinstance(raw_path, str) or not raw_path.strip():
        return None
    candidate = Path(raw_path)
    if candidate.is_absolute():
        return None
    root = Path(repo_root).resolve()
    try:
        resolved = (root / candidate).resolve()
    except (OSError, RuntimeError):
        return None
    if resolved != root and root not in resolved.parents:
        return None
    return resolved


def _crate_dir(repo_root, test_file):
    """Return the crate directory of a test file, or None when there is none."""
    current = (repo_root / test_file).parent
    root = repo_root.resolve()
    while True:
        if (current / "Cargo.toml").is_file():
            return current
        if current.resolve() == root or current.parent == current:
            return None
        current = current.parent


def _own_crate_dir(repo_root, resolved_file):
    """Return the directory of the crate that contains a resolved file, or None."""
    root = Path(repo_root).resolve()
    crate_dir = _crate_dir(root, resolved_file.relative_to(root))
    return crate_dir.resolve() if crate_dir is not None else None
