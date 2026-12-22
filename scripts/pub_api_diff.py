#!/usr/bin/env python3
# SPDX-License-Identifier: Apache-2.0
"""Lists newly added `pub` items between two git refs (or base ref vs worktree).

Uses `tools/syn-check`'s `pub_api_list` binary to extract canonical public API
items for each crate under `crates/*/src` without requiring nightly rustdoc.
Intended for PR `$GITHUB_STEP_SUMMARY` reports and local checks; never fails
the build because of API additions.

While the local Rust build is paused (scripts/local_rust_pause_guard.py), it stops
before extracting any API, because `pub_api_list` is built with `cargo run --release`
(#817). It then reports "not run" with the reason (stdout and --summary) and exits 1,
so the result cannot be read as a run that found no additions.
"""

from __future__ import annotations

import argparse
import json
import os
import re
import subprocess
import sys
import tarfile
import tempfile
import tomllib
from dataclasses import dataclass
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parent))

from local_rust_pause_guard import pause_reason  # noqa: E402
from workspace_crates import WorkspaceCrate, load_workspace_crates  # noqa: E402

WORKTREE_SENTINEL = "WORKTREE"
MAX_ITEMS_PER_CRATE = 200


# The item's path in a line of `pub_api_list`, e.g. `fraktor_actor::kernel::ActorSystem::new`
# in `pub fn fraktor_actor::kernel::ActorSystem::new() -> Self`.
ITEM_PATH_RE = re.compile(r"\b[a-z_][a-z0-9_]*(?:::[A-Za-z0-9_]+)+")


@dataclass(frozen=True)
class CrateDiff:
    crate: str
    added: tuple[str, ...]
    """Items whose path the base does not have: what may collide with another PR."""
    changed: tuple[str, ...]
    """Items the base has under the same path, with another signature."""
    removed_count: int
    """Paths the base has and the head does not."""


def item_path(line: str) -> str:
    match = ITEM_PATH_RE.search(line)
    return match.group(0) if match else line


def run_git(root: Path, args: list[str]) -> subprocess.CompletedProcess[bytes]:
    return subprocess.run(["git", "-C", str(root), *args], check=False, capture_output=True)


def detect_default_base(root: Path) -> str:
    for candidate in ("origin/main", "main", "HEAD~1"):
        res = run_git(root, ["rev-parse", "--verify", "--quiet", f"{candidate}^{{commit}}"])
        if res.returncode == 0:
            return candidate
    raise RuntimeError("could not determine a default base ref; pass --base explicitly")


def short_ref_label(root: Path, ref: str) -> str:
    if ref == WORKTREE_SENTINEL:
        return "worktree"
    res = run_git(root, ["rev-parse", "--short", ref])
    if res.returncode == 0:
        return res.stdout.decode("utf-8").strip()
    return ref


def _archive_paths_for_commit(root: Path, commit: str) -> list[str]:
    """Return paths to archive at `commit` so `cargo metadata --no-deps` can read `crates/`."""
    paths = ["crates"]
    manifest_res = run_git(root, ["show", f"{commit}:Cargo.toml"])
    if manifest_res.returncode != 0:
        return paths
    paths.append("Cargo.toml")
    try:
        parsed = tomllib.loads(manifest_res.stdout.decode("utf-8"))
    except (UnicodeDecodeError, tomllib.TOMLDecodeError):
        return paths
    workspace = parsed.get("workspace")
    members = workspace.get("members", ()) if isinstance(workspace, dict) else ()
    for member in members:
        if not isinstance(member, str) or not member or member == "crates" or member.startswith("crates/"):
            continue
        if any(ch in member for ch in "*?["):
            continue
        if run_git(root, ["rev-parse", "--verify", "--quiet", f"{commit}:{member}"]).returncode == 0:
            paths.append(member)
    return paths


def export_crates_at_ref(root: Path, ref: str, dest: Path) -> Path:
    """Exports `Cargo.toml`, `crates/`, and workspace member manifests at `ref` into `dest`, returning `dest/crates`."""
    dest.mkdir(parents=True, exist_ok=True)
    crates_dest = dest / "crates"
    # A ref that names no commit is an error: read as an empty tree, it would
    # report every item of the other side as added or removed.
    resolved = run_git(root, ["rev-parse", "--verify", "--quiet", "--end-of-options", f"{ref}^{{commit}}"])
    if resolved.returncode != 0:
        raise RuntimeError(f"not a commit: {ref}")
    commit = resolved.stdout.decode("utf-8").strip()
    check_tree = run_git(root, ["rev-parse", "--verify", "--quiet", f"{commit}:crates"])
    if check_tree.returncode != 0:
        crates_dest.mkdir(parents=True, exist_ok=True)
        return crates_dest

    archive_paths = _archive_paths_for_commit(root, commit)
    archive = run_git(root, ["archive", "--format=tar", commit, *archive_paths])
    if archive.returncode != 0:
        stderr = archive.stderr.decode("utf-8", errors="replace").strip()
        raise RuntimeError(f"git archive failed for {ref}: {stderr}")

    tar_path = dest / "crates.tar"
    tar_path.write_bytes(archive.stdout)
    with tarfile.open(tar_path, mode="r") as tf:
        if hasattr(tarfile, "data_filter"):
            tf.extractall(dest, filter="data")
        else:
            tf.extractall(dest)
    tar_path.unlink()
    crates_dest.mkdir(parents=True, exist_ok=True)
    return crates_dest


def list_lib_crates(crates_root: Path) -> list[WorkspaceCrate]:
    """Return library crates under `crates/` from `cargo metadata`, failing if zero exist."""
    workspace_root = crates_root.parent
    crates = load_workspace_crates(workspace_root)
    lib_crates = [c for c in crates if c.has_lib or (workspace_root / c.rel_dir / "src" / "lib.rs").is_file()]
    if not lib_crates:
        raise RuntimeError(f"no library crates found under {crates_root}")
    return lib_crates


def list_crate_dirs(crates_root: Path) -> list[Path]:
    workspace_root = crates_root.parent
    return [workspace_root / c.rel_dir for c in list_lib_crates(crates_root)]


def collect_pub_api(repo_root: Path, crates_root: Path) -> dict[str, list[str]]:
    lib_crates = list_lib_crates(crates_root)
    workspace_root = crates_root.parent
    crate_dirs = [workspace_root / c.rel_dir for c in lib_crates]
    manifest = repo_root / "tools" / "syn-check" / "Cargo.toml"
    cmd = [
        "cargo",
        "run",
        "--quiet",
        "--release",
        "--locked",
        "--manifest-path",
        str(manifest),
        "--bin",
        "pub_api_list",
        "--",
        *(str(d) for d in crate_dirs),
    ]
    res = subprocess.run(cmd, check=False, capture_output=True, text=True)
    if res.returncode != 0:
        raise RuntimeError(f"pub_api_list failed:\n{res.stderr.strip()}")
    parsed = json.loads(res.stdout)
    missing = sorted(c.name for c in lib_crates if c.name not in parsed)
    if missing:
        raise RuntimeError(f"pub_api_list output missing workspace crate(s): {', '.join(missing)}")
    return parsed


def compute_diffs(base_api: dict[str, list[str]], head_api: dict[str, list[str]]) -> list[CrateDiff]:
    diffs: list[CrateDiff] = []
    for crate in sorted(set(base_api) | set(head_api)):
        base_lines = set(base_api.get(crate, []))
        head_lines = set(head_api.get(crate, []))
        base_paths = {item_path(line) for line in base_lines}
        head_paths = {item_path(line) for line in head_lines}
        new_lines = sorted(head_lines - base_lines)
        diffs.append(
            CrateDiff(
                crate=crate,
                added=tuple(line for line in new_lines if item_path(line) not in base_paths),
                changed=tuple(line for line in new_lines if item_path(line) in base_paths),
                removed_count=len(base_paths - head_paths),
            )
        )
    return diffs


def _code_block(items: tuple[str, ...]) -> list[str]:
    lines = ["```rust", *(f"+ {item}" for item in items[:MAX_ITEMS_PER_CRATE])]
    if len(items) > MAX_ITEMS_PER_CRATE:
        lines.append(f"// ... {len(items) - MAX_ITEMS_PER_CRATE} more item(s) omitted")
    return [*lines, "```", ""]


def render_markdown(diffs: list[CrateDiff], base_label: str, head_label: str) -> str:
    total_added = sum(len(d.added) for d in diffs)
    total_changed = sum(len(d.changed) for d in diffs)
    total_removed = sum(d.removed_count for d in diffs)
    lines = [
        f"## Public API Additions (`{base_label}..{head_label}`)",
        "",
        f"- Newly added `pub` items: **{total_added}** (signature changed: {total_changed}, removed: {total_removed})",
        "- Informational only (does not fail CI). Check for overlapping `pub` items before parallel merges.",
        "",
    ]
    if total_added == 0:
        lines.extend(["No new `pub` items added.", ""])
    for diff in diffs:
        if diff.added:
            lines.extend([f"### `{diff.crate}` (+{len(diff.added)})", "", *_code_block(diff.added)])
    if total_changed:
        lines.extend(["<details><summary>Signature changes of existing items</summary>", ""])
        for diff in diffs:
            if diff.changed:
                lines.extend([f"#### `{diff.crate}` ({len(diff.changed)})", "", *_code_block(diff.changed)])
        lines.extend(["</details>", ""])
    return "\n".join(lines)


def render_not_run(reason: str) -> str:
    """The report for a run that extracted nothing: it must not read as zero additions."""
    return "\n".join(
        [
            "## Public API Additions (未実施)",
            "",
            f"- **未実施**：{reason}",
            "- pub_api_diff.py は tools/syn-check を cargo run --release でビルドするため、API を抽出せずに止めました。",
            "- 差分が 0 件だったのではなく、調べていません。公開 API の差分は、PR の CI の要約で確かめてください。",
            "",
        ]
    )


def write_report(report: str, summary: Path | None) -> None:
    print(report, end="")
    if summary is not None and str(summary):
        with summary.open("a", encoding="utf-8") as handle:
            handle.write(report)
            if not report.endswith("\n"):
                handle.write("\n")


def parse_args(argv: list[str] | None) -> argparse.Namespace:
    repo_default = Path(__file__).resolve().parents[1]
    parser = argparse.ArgumentParser(description="List newly added `pub` items between two git refs.")
    parser.add_argument("--root", type=Path, default=repo_default, help="Repository root directory")
    parser.add_argument("--base", default=None, help="Base git ref (default: origin/main, main, or HEAD~1)")
    parser.add_argument(
        "--head",
        default=WORKTREE_SENTINEL,
        help="Head git ref, or WORKTREE to inspect the current working tree (default: WORKTREE)",
    )
    parser.add_argument(
        "--summary", type=Path, default=None, help="Optional Markdown file to append (e.g. $GITHUB_STEP_SUMMARY)"
    )
    return parser.parse_args(argv)


def main(argv: list[str] | None = None) -> int:
    args = parse_args(argv)
    paused = pause_reason(os.environ)
    if paused is not None:
        print(f"error: {paused}", file=sys.stderr)
        write_report(render_not_run(paused), args.summary)
        return 1
    root = args.root.resolve()
    try:
        base_ref = args.base or detect_default_base(root)
        head_ref = args.head
        with tempfile.TemporaryDirectory(prefix="fraktor-pub-api-diff-") as tmp_str:
            tmp = Path(tmp_str)
            base_crates = export_crates_at_ref(root, base_ref, tmp / "base")
            if head_ref == WORKTREE_SENTINEL:
                head_crates = root / "crates"
            else:
                head_crates = export_crates_at_ref(root, head_ref, tmp / "head")

            base_api = collect_pub_api(root, base_crates)
            head_api = collect_pub_api(root, head_crates)
    except RuntimeError as err:
        print(f"error: {err}", file=sys.stderr)
        return 1

    diffs = compute_diffs(base_api, head_api)
    report = render_markdown(diffs, short_ref_label(root, base_ref), short_ref_label(root, head_ref))
    write_report(report, args.summary)
    return 0


if __name__ == "__main__":
    sys.exit(main())
