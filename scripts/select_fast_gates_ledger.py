#!/usr/bin/env python3
# SPDX-License-Identifier: Apache-2.0
"""Dynamic ledger and MBT registration readers for fast-gate selection."""

from __future__ import annotations

import json
import posixpath
import subprocess
import sys
from collections.abc import Callable
from fnmatch import fnmatchcase
from pathlib import Path

from select_fast_gates_inputs import LEDGER_NODES


def _dicts(value: object) -> list[dict]:
    return [item for item in value if isinstance(item, dict)] if isinstance(value, list) else []


def _ledger_inputs_from_doc(doc: object) -> tuple[set[str], tuple[str, ...]]:
    """Collect the Rust files check-ledger reads from a loaded ledger/nodes.yaml."""
    nodes = _dicts(doc.get("nodes") if isinstance(doc, dict) else None)
    rusts = [node["rust"] for node in nodes if isinstance(node.get("rust"), dict)]
    outside = [entry.get("file") for rust in rusts for entry in _dicts(rust.get("cases_outside_test_file"))]
    carried = [
        entry.get("rust_test")
        for node in nodes
        if isinstance(node.get("cases"), dict)
        for entry in _dicts(node["cases"].get("carried"))
    ]
    exact = {
        posixpath.normpath(path)
        for path in [rust.get("test_file") for rust in rusts] + outside + carried
        if isinstance(path, str) and path
    }
    globs = {
        f"{posixpath.normpath(path).split('/src/', 1)[0]}/src/*.rs"
        for path in outside
        if isinstance(path, str) and "/src/" in path
    }
    return exact, tuple(sorted(globs))


_PYYAML_CHILD = (
    "import json, sys; from pathlib import Path; sys.path.insert(0, sys.argv[1]); "
    "import select_fast_gates_ledger as s; "
    "exact, globs = s.ledger_registered_inputs(Path(sys.argv[2])); "
    "print(json.dumps([sorted(exact), list(globs)]))"
)


def parse_registered_inputs(output: str) -> tuple[set[str], tuple[str, ...]] | None:
    """Parse the `[exact_paths, crate_src_globs]` JSON printed by _PYYAML_CHILD, or None if it is not that."""
    try:
        exact, globs = json.loads(output)
    except (ValueError, TypeError):
        return None
    pair = all(isinstance(paths, list) and all(isinstance(path, str) for path in paths) for paths in (exact, globs))
    return (set(exact), tuple(globs)) if pair else None


def ledger_registered_inputs(ledger_path: Path = LEDGER_NODES) -> tuple[set[str], tuple[str, ...]]:
    """Return (exact_paths, crate_src_globs) of ledger/nodes.yaml, read through `uv run --with pyyaml` without PyYAML."""
    if not ledger_path.is_file():
        return set(), ()
    try:
        import yaml
    except ImportError:
        result = subprocess.run(
            [
                "uv",
                "run",
                "--quiet",
                "--with",
                "pyyaml",
                "python3",
                "-c",
                _PYYAML_CHILD,
                str(Path(__file__).resolve().parent),
                str(ledger_path),
            ],
            capture_output=True,
            text=True,
            check=False,
        )
        if (inputs := parse_registered_inputs(result.stdout) if result.returncode == 0 else None) is not None:
            return inputs
        print(
            f"info: could not read {ledger_path} with PyYAML; any crate Rust change selects ledger\n{result.stderr}",
            file=sys.stderr,
        )
        return set(), ("crates/*.rs",)
    try:
        text = ledger_path.read_text(encoding="utf-8")
        # The C parser gives the same document in a fraction of the time where PyYAML was built with it.
        doc = yaml.load(text, Loader=getattr(yaml, "CSafeLoader", yaml.SafeLoader))
    except (yaml.YAMLError, ValueError):
        return set(), ("crates/*.rs",)  # an unreadable ledger: every crate Rust change selects ledger
    return _ledger_inputs_from_doc(doc)


def ledger_path_matcher(ledger_path: Path = LEDGER_NODES) -> Callable[[str], bool]:
    """Return a predicate matching paths read by pekko_baseline.py check-ledger."""
    exact_paths, src_globs = ledger_registered_inputs(ledger_path)
    return lambda path: path in exact_paths or any(fnmatchcase(path, pattern) for pattern in src_globs)


def registered_mbt_inputs(root: Path = Path(".")) -> set[str]:
    """Return the replay sources and generators named by `mbt-replays/*.json`."""
    paths: set[str] = set()
    for registration in (root / "mbt-replays").glob("*.json"):
        try:
            data = json.loads(registration.read_text(encoding="utf-8"))
        except ValueError:
            continue
        if not isinstance(data, dict):
            continue
        for field in ("source", "generator"):
            path = data.get(field)
            if isinstance(path, str) and path:
                paths.add(posixpath.normpath(path))
    return paths
