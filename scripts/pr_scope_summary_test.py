#!/usr/bin/env python3
# SPDX-License-Identifier: Apache-2.0
"""Fail-First unit tests for scripts/pr_scope_summary.py (#199)."""

from __future__ import annotations

import subprocess
import sys
import tempfile
import unittest
from pathlib import Path

SCRIPTS = Path(__file__).resolve().parent
sys.path.insert(0, str(SCRIPTS))

import pr_scope_summary  # noqa: E402


def _init_repo(
    root: Path, members: tuple[tuple[str, str], ...] = (("fraktor-actor-kernel", "crates/fraktor-actor-kernel"),)
) -> None:
    git = ["git", "-C", str(root), "-c", "user.name=Test", "-c", "user.email=test@example.invalid"]
    subprocess.run([*git, "init", "-q", "-b", "main"], check=True)
    (root / "README.md").write_text("base\n", encoding="utf-8")
    (root / "Cargo.toml").write_text(
        "[workspace]\nmembers = [\n" + "".join(f'  "{rel}",\n' for _, rel in members) + ']\nresolver = "2"\n',
        encoding="utf-8",
    )
    for name, rel in members:
        crate_dir = root / rel
        (crate_dir / "src").mkdir(parents=True, exist_ok=True)
        (crate_dir / "Cargo.toml").write_text(
            f'[package]\nname = "{name}"\nversion = "0.1.0"\nedition = "2021"\n', encoding="utf-8"
        )
        (crate_dir / "src" / "lib.rs").write_text("", encoding="utf-8")
    subprocess.run([*git, "add", "-A"], check=True)
    subprocess.run([*git, "commit", "-qm", "initial"], check=True)
    subprocess.run([*git, "update-ref", "refs/remotes/origin/main", "HEAD"], check=True)
    subprocess.run([*git, "switch", "-qc", "feature/topic"], check=True)


def _commit(root: Path, msg: str) -> None:
    git = ["git", "-C", str(root), "-c", "user.name=Test", "-c", "user.email=test@example.invalid"]
    subprocess.run([*git, "add", "-A"], check=True)
    subprocess.run([*git, "commit", "-qm", msg], check=True)


class PrScopeSummaryTest(unittest.TestCase):
    def test_pr_188_shape_fires_all_plan_review_triggers(self) -> None:
        # Fail-First proof against real past mistake: PR #188 (239 files,
        # +8,686/-2,794 = 11,480 lines, 5 stream crates, mixed domain/Lean + Quint/MBT + runtime).
        report = pr_scope_summary.ScopeReport(
            changed_files=239,
            added_lines=8686,
            deleted_lines=2794,
            touched_crates=(
                "fraktor-stream",
                "fraktor-stream-kernel",
                "fraktor-stream-kernel-domain",
                "fraktor-stream-port",
                "fraktor-stream-testkit",
            ),
            hot_files=(),
            layers=("domain-lean", "quint-mbt", "runtime"),
        )
        triggers = pr_scope_summary.plan_review_triggers(report)
        joined = "\n".join(triggers)
        self.assertIn("file-scale (239 changed files > 30)", joined)
        self.assertIn("line-scale (11480 changed lines +8686/-2794 > 1500)", joined)
        self.assertIn("cross-crate (5 crates:", joined)
        self.assertIn("mixed-layers (domain-lean, quint-mbt, runtime)", joined)

    def test_focused_sub_issue_pr_fires_zero_triggers_and_passes(self) -> None:
        with tempfile.TemporaryDirectory() as tmp:
            repo = Path(tmp)
            _init_repo(repo)
            target = repo / "crates/fraktor-actor-kernel/src/lib.rs"
            target.parent.mkdir(parents=True, exist_ok=True)
            target.write_text("pub fn focused() {}\n" * 15, encoding="utf-8")
            _commit(repo, "focused change")

            rc = pr_scope_summary.main(["--root", str(repo), "--base", "origin/main", "--require-review-ack"])
            self.assertEqual(rc, 0)

    def test_non_ascii_tracked_path_preserves_crate_and_layer_classification(self) -> None:
        with tempfile.TemporaryDirectory() as tmp:
            repo = Path(tmp)
            _init_repo(repo)
            p = repo / "crates/fraktor-actor-kernel/src/caf\u00e9.rs"
            p.parent.mkdir(parents=True, exist_ok=True)
            p.write_text("pub fn ok() {}\n", encoding="utf-8")
            _commit(repo, "non-ascii path")

            base = pr_scope_summary.detect_base_ref(repo, "origin/main")
            assert base is not None
            report = pr_scope_summary.collect_scope(repo, base, include_working_tree=False)
            self.assertEqual(report.touched_crates, ("fraktor-actor-kernel",))
            self.assertEqual(report.layers, ("runtime",))

    def test_missing_base_ref_skips_in_visibility_mode_and_fails_in_strict_mode(self) -> None:
        with tempfile.TemporaryDirectory() as tmp:
            repo = Path(tmp)
            git = ["git", "-C", str(repo), "-c", "user.name=Test", "-c", "user.email=test@example.invalid"]
            subprocess.run([*git, "init", "-q", "-b", "topic"], check=True)
            (repo / "README.md").write_text("hello\n", encoding="utf-8")
            _commit(repo, "only topic")

            self.assertEqual(pr_scope_summary.main(["--root", str(repo)]), 0)
            self.assertEqual(pr_scope_summary.main(["--root", str(repo), "--require-review-ack"]), 1)

    def test_scope_creep_backstop_fails_without_ack_and_passes_with_ack(self) -> None:
        with tempfile.TemporaryDirectory() as tmp:
            repo = Path(tmp)
            _init_repo(
                repo,
                (
                    ("fraktor-stream-kernel", "crates/fraktor-stream-kernel"),
                    ("fraktor-stream-port", "crates/fraktor-stream-port"),
                ),
            )
            for crate in ("fraktor-stream-kernel", "fraktor-stream-port"):
                p = repo / f"crates/{crate}/src/lib.rs"
                p.parent.mkdir(parents=True, exist_ok=True)
                p.write_text("pub fn ok() {}\n", encoding="utf-8")
            _commit(repo, "cross-crate expansion")

            # Default visibility mode is non-blocking.
            self.assertEqual(pr_scope_summary.main(["--root", str(repo), "--base", "origin/main"]), 0)
            # Backstop mode rejects unreviewed scope creep.
            self.assertEqual(
                pr_scope_summary.main(["--root", str(repo), "--base", "origin/main", "--require-review-ack"]), 1
            )
            # Backstop mode accepts an explicit reviewed plan/exception reference.
            self.assertEqual(
                pr_scope_summary.main(
                    [
                        "--root",
                        str(repo),
                        "--base",
                        "origin/main",
                        "--require-review-ack",
                        "--review-ref",
                        "split-plan-approved",
                    ]
                ),
                0,
            )

    def test_two_level_layout_resolves_package_names_and_domain_layer(self) -> None:
        with tempfile.TemporaryDirectory() as tmp:
            repo = Path(tmp)
            _init_repo(
                repo,
                (
                    ("fraktor-actor-kernel", "crates/actor/kernel"),
                    ("fraktor-actor-kernel-domain", "crates/actor/kernel-domain"),
                ),
            )
            (repo / "crates/actor/kernel/src/lib.rs").write_text("pub fn a() {}\n", encoding="utf-8")
            (repo / "crates/actor/kernel-domain/src/lib.rs").write_text("pub fn b() {}\n", encoding="utf-8")
            _commit(repo, "two-level cross-crate change")
            base = pr_scope_summary.detect_base_ref(repo, "origin/main")
            assert base is not None
            report = pr_scope_summary.collect_scope(repo, base, include_working_tree=False)
            self.assertEqual(report.touched_crates, ("fraktor-actor-kernel", "fraktor-actor-kernel-domain"))
            self.assertEqual(report.layers, ("domain-lean", "runtime"))

    def test_zero_crates_or_hidden_crate_fails(self) -> None:
        with tempfile.TemporaryDirectory() as tmp:
            repo = Path(tmp)
            _init_repo(repo, ())
            (repo / "README.md").write_text("changed\n", encoding="utf-8")
            _commit(repo, "zero crates")
            self.assertNotEqual(pr_scope_summary.main(["--root", str(repo), "--base", "origin/main"]), 0)

        with tempfile.TemporaryDirectory() as tmp:
            repo = Path(tmp)
            _init_repo(repo, (("fraktor-actor-kernel", "crates/actor/kernel"),))
            hidden = repo / "crates/stream/kernel"
            (hidden / "src").mkdir(parents=True)
            (hidden / "Cargo.toml").write_text(
                '[package]\nname = "fraktor-stream-kernel"\nversion = "0.1.0"\nedition = "2021"\n', encoding="utf-8"
            )
            (hidden / "src/lib.rs").write_text("pub fn h() {}\n", encoding="utf-8")
            _commit(repo, "hidden crate")
            self.assertNotEqual(pr_scope_summary.main(["--root", str(repo), "--base", "origin/main"]), 0)

    def test_unregistered_dotdir_and_symlinked_crates_fail_and_cycles_terminate(self) -> None:
        from workspace_crates import WorkspaceCratesError, load_workspace_crates

        with tempfile.TemporaryDirectory() as tmp:
            repo = Path(tmp) / "repo"
            repo.mkdir()
            _init_repo(repo, (("fraktor-actor-kernel", "crates/actor/kernel"),))

            # Dot-prefixed directory under crates/ is scanned and rejected when unregistered.
            dot_crate = repo / "crates/.hidden"
            (dot_crate / "src").mkdir(parents=True)
            (dot_crate / "Cargo.toml").write_text(
                '[package]\nname = "hidden-dot"\nversion = "0.1.0"\nedition = "2021"\n', encoding="utf-8"
            )
            (dot_crate / "src/lib.rs").write_text("", encoding="utf-8")
            with self.assertRaisesRegex(WorkspaceCratesError, r"crates/\.hidden/Cargo\.toml"):
                load_workspace_crates(repo)
            import shutil

            shutil.rmtree(dot_crate)

            # Symlinked directory pointing to an unregistered crate is followed and rejected.
            external = Path(tmp) / "external_crate"
            (external / "src").mkdir(parents=True)
            (external / "Cargo.toml").write_text(
                '[package]\nname = "ext-crate"\nversion = "0.1.0"\nedition = "2021"\n', encoding="utf-8"
            )
            (external / "src/lib.rs").write_text("", encoding="utf-8")
            link_dir = repo / "crates/linked"
            link_dir.symlink_to(external)
            with self.assertRaisesRegex(WorkspaceCratesError, r"crates/linked/Cargo\.toml"):
                load_workspace_crates(repo)
            link_dir.unlink()

            # Symlink cycle back to crates/ terminates cleanly when all crates are registered.
            cycle = repo / "crates/cycle"
            cycle.symlink_to(repo / "crates")
            crates = load_workspace_crates(repo)
            self.assertEqual([c.name for c in crates], ["fraktor-actor-kernel"])

    def test_deleted_moved_and_unowned_crate_paths(self) -> None:
        import shutil

        # 1. Deleting an entire crate still counts its package name from base.
        with tempfile.TemporaryDirectory() as tmp:
            repo = Path(tmp)
            _init_repo(
                repo,
                (
                    ("fraktor-actor-kernel", "crates/actor/kernel"),
                    ("fraktor-stream-kernel-domain", "crates/stream/kernel-domain"),
                ),
            )
            shutil.rmtree(repo / "crates/stream/kernel-domain")
            (repo / "Cargo.toml").write_text(
                '[workspace]\nmembers = ["crates/actor/kernel"]\nresolver = "2"\n', encoding="utf-8"
            )
            _commit(repo, "delete stream domain crate")
            base = pr_scope_summary.detect_base_ref(repo, "origin/main")
            assert base is not None
            report = pr_scope_summary.collect_scope(repo, base, include_working_tree=False)
            self.assertEqual(report.touched_crates, ("fraktor-stream-kernel-domain",))
            self.assertIn("domain-lean", report.layers)

        # 2. Moving a crate from flat to 2-level counts old and new paths as one crate.
        with tempfile.TemporaryDirectory() as tmp:
            repo = Path(tmp)
            _init_repo(repo, (("fraktor-actor-kernel", "crates/fraktor-actor-kernel"),))
            shutil.move(str(repo / "crates/fraktor-actor-kernel"), str(repo / "crates/actor/kernel"))
            (repo / "Cargo.toml").write_text(
                '[workspace]\nmembers = ["crates/actor/kernel"]\nresolver = "2"\n', encoding="utf-8"
            )
            _commit(repo, "move actor kernel to 2-level")
            base = pr_scope_summary.detect_base_ref(repo, "origin/main")
            assert base is not None
            report = pr_scope_summary.collect_scope(repo, base, include_working_tree=False)
            self.assertEqual(report.touched_crates, ("fraktor-actor-kernel",))

        # 3. A changed path under crates/ with no crate in head or base fails with an error.
        with tempfile.TemporaryDirectory() as tmp:
            repo = Path(tmp)
            _init_repo(repo, (("fraktor-actor-kernel", "crates/actor/kernel"),))
            orphan = repo / "crates/stray/notes.txt"
            orphan.parent.mkdir(parents=True)
            orphan.write_text("stray\n", encoding="utf-8")
            _commit(repo, "orphan under crates/")
            base = pr_scope_summary.detect_base_ref(repo, "origin/main")
            assert base is not None
            with self.assertRaisesRegex(ValueError, "crates/stray/notes.txt"):
                pr_scope_summary.collect_scope(repo, base, include_working_tree=False)
            self.assertEqual(pr_scope_summary.main(["--root", str(repo), "--base", "origin/main"]), 2)


if __name__ == "__main__":
    unittest.main()
