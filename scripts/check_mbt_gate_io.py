# SPDX-License-Identifier: Apache-2.0
"""Scope and stateful file coverage for std and Tokio MBT."""

from __future__ import annotations

import re
from collections import Counter
from collections.abc import Sequence
from pathlib import Path

from bug_pr_mbt_routes import rust_tokens
from check_mbt_gate_negative_syntax import generic_end
from check_mbt_gate_scan import ReplayEntry, Violation, fail, iter_repo_files, lex_rust, strip_cfg_test, strip_comments
from workspace_crates import WorkspaceCrate, load_workspace_crates

IO_ADAPTOR_CRATE_ORDER = ("fraktor-actor-adaptor-std", "fraktor-actor-adaptor-tokio")
IO_ADAPTOR_CRATE_NAMES = frozenset(IO_ADAPTOR_CRATE_ORDER)


def resolve_io_adaptor_crates(crates: Sequence[WorkspaceCrate]) -> dict[str, str]:
    """Map each required `io-adaptor` crate name present in `crates` to its workspace-relative directory."""
    return {c.name: c.rel_dir for c in crates if c.name in IO_ADAPTOR_CRATE_NAMES}


def io_adaptor_prefixes(crates: Sequence[WorkspaceCrate]) -> tuple[str, ...]:
    """Return `<rel_dir>/` prefixes for all resolved `io-adaptor` crates."""
    dirs = resolve_io_adaptor_crates(crates)
    return tuple(f"{dirs[name]}/" for name in IO_ADAPTOR_CRATE_ORDER if name in dirs)


STATEFUL_PRIMITIVE_RE = re.compile(
    r"\b(?:Mutex|Condvar|Notify|Waker|Atomic[A-Za-z0-9_]*|spawn_blocking|BinaryHeap|VecDeque|mpsc)\b"
    r"|thread::(?:spawn|park|park_timeout)\b"
    r"|thread_local!"
)
PUB_TYPE_RE = re.compile(r"\bpub(?:\([^)]*\))?\s+(?:struct|enum|trait)\s+([A-Za-z_][A-Za-z0-9_]*)")
PUB_FN_LINE_RE = re.compile(r"^\s*pub(?:\([^)]*\))?\s+fn\s+([A-Za-z_][A-Za-z0-9_]*)")


def is_io_adaptor_replay(entry: ReplayEntry, io_prefixes: tuple[str, ...] = ()) -> bool:
    """Return True if a replay entry belongs to or references the `io-adaptor` layer."""
    data = entry.data
    if data.get("layer") == "io-adaptor":
        return True
    if any(
        isinstance(name, str) and name in IO_ADAPTOR_CRATE_NAMES
        for name in (data.get("target_crate"), data.get("package"))
    ):
        return True
    return bool(io_prefixes) and any(
        isinstance(data.get(field), str) and data[field].startswith(io_prefixes) for field in ("source", "spec")
    )


def select_io_adaptor_replays(
    replays: dict[str, ReplayEntry], io_prefixes: tuple[str, ...] = ()
) -> dict[str, ReplayEntry]:
    """Return all `io-adaptor` replays plus any existing `negative_controls` entries they reference."""
    selected = {rid: entry for rid, entry in replays.items() if is_io_adaptor_replay(entry, io_prefixes)}
    for entry in list(selected.values()):
        controls = entry.data.get("negative_controls")
        if isinstance(controls, list):
            for ref_id in controls:
                if isinstance(ref_id, str) and ref_id in replays and ref_id not in selected:
                    selected[ref_id] = replays[ref_id]
    return selected


def top_level_pub_symbols(clean_body: str) -> set[str]:
    """Return public types/traits and depth-0 free functions (excluding `impl` methods like `new`)."""
    symbols = set(PUB_TYPE_RE.findall(clean_body))
    depth = 0
    for line in clean_body.splitlines():
        if depth == 0:
            found = PUB_FN_LINE_RE.match(line)
            if found:
                symbols.add(found.group(1))
        depth += line.count("{") - line.count("}")
    return symbols


def implements_drop(source: str) -> bool:
    tokens = list(rust_tokens(source))
    for index, token in enumerate(tokens):
        if token != "impl":
            continue
        start = index + 1
        if tokens[start : start + 1] == ["<"]:
            end = generic_end(tokens, start)
            if end is None:
                continue
            start = end + 1
        if tokens[start : start + 2] == ["Drop", "for"]:
            return True
        if tokens[start : start + 2] == [":", ":"]:
            start += 2
        if tokens[start : start + 1] in (["core"], ["std"]) and tokens[start + 1 : start + 8] == [
            ":",
            ":",
            "ops",
            ":",
            ":",
            "Drop",
            "for",
        ]:
            return True
    return False


def io_adaptor_file_covered(
    rel_path: str,
    test_stem: str,
    pub_symbols: set[str],
    positive_io_entries: list[ReplayEntry],
    source_cache: dict[str, str],
) -> bool:
    """Return True if a stateful `io-adaptor` file is covered by at least one positive `io-adaptor` replay."""
    for entry in positive_io_entries:
        target_files = entry.data.get("target_files")
        if isinstance(target_files, list) and rel_path in target_files:
            return True
        source_rel = entry.data.get("source")
        if not isinstance(source_rel, str):
            continue
        if test_stem and Path(source_rel).stem in (f"{test_stem}_mbt_test", f"{test_stem}_replay_test"):
            return True
        source_text = source_cache.get(source_rel, "")
        if any(re.search(rf"\b{re.escape(sym)}\b", source_text) for sym in pub_symbols):
            return True
    return False


def check_io_adaptor_coverage(
    root: Path,
    replays: dict[str, ReplayEntry],
    violations: list[Violation],
    *,
    require_unique_names: bool = False,
    crates: Sequence[WorkspaceCrate] | None = None,
) -> None:
    """Require every stateful/concurrent file in `adaptor-std`/`adaptor-tokio` to be covered by an `io-adaptor` MBT."""
    resolved_crates = load_workspace_crates(root) if crates is None else crates
    io_dirs = resolve_io_adaptor_crates(resolved_crates)
    positive_by_crate: dict[str, list[ReplayEntry]] = {}
    source_cache: dict[str, str] = {}
    for entry in replays.values():
        if entry.data.get("layer") != "io-adaptor" or entry.data.get("role") != "positive":
            continue
        crate = entry.data.get("target_crate")
        if isinstance(crate, str):
            positive_by_crate.setdefault(crate, []).append(entry)
        source_rel = entry.data.get("source")
        if isinstance(source_rel, str) and source_rel not in source_cache:
            src_file = root / source_rel
            source_cache[source_rel] = lex_rust(src_file.read_text(encoding="utf-8"))[1] if src_file.is_file() else ""
    for crate_name in IO_ADAPTOR_CRATE_ORDER:
        rel_crate_dir = io_dirs.get(crate_name)
        if rel_crate_dir is None:
            fail(
                violations,
                "IO_ADAPTOR_CRATE_MISSING",
                crate_name,
                f"required io-adaptor crate `{crate_name}` is missing from workspace metadata",
            )
            continue
        src_dir = root / rel_crate_dir / "src"
        if not src_dir.is_dir():
            fail(
                violations,
                "IO_ADAPTOR_CRATE_MISSING",
                f"{rel_crate_dir}/src",
                f"required io-adaptor crate `{crate_name}` has no `src/` directory",
            )
            continue
        entries = positive_by_crate.get(crate_name, [])
        sources = {
            path: strip_cfg_test(strip_comments(path.read_text(encoding="utf-8")))
            for path in iter_repo_files(src_dir, ".rs")
            if not path.name.endswith("_test.rs")
        }
        symbols = {path: top_level_pub_symbols(clean) for path, clean in sources.items()}
        symbol_counts = Counter(symbol for names in symbols.values() for symbol in names)
        stem_counts = Counter(path.stem for path in sources)
        for rs_path, clean in sources.items():
            rel = rs_path.relative_to(root).as_posix()
            primitives = set(STATEFUL_PRIMITIVE_RE.findall(clean))
            if implements_drop(clean):
                primitives.add("impl Drop")
            pub_symbols = symbols[rs_path]
            test_stem = rs_path.stem
            if require_unique_names:
                pub_symbols = {symbol for symbol in pub_symbols if symbol_counts[symbol] == 1}
                if stem_counts[test_stem] > 1:
                    test_stem = ""
            if primitives and not io_adaptor_file_covered(rel, test_stem, pub_symbols, entries, source_cache):
                found = ", ".join(sorted(primitives))
                fail(
                    violations,
                    "IO_ADAPTOR_UNCOVERED_STATEFUL_FILE",
                    rel,
                    f"stateful io-adaptor file ({found}) lacks MBT",
                )
