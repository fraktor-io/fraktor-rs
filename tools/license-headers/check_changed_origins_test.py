"""check_changed_origins.py の試験（#1220・#1416）。原典の git リポジトリは要らない。

uv run --with pyyaml python3 tools/license-headers/check_changed_origins_test.py
"""

import hashlib
import os
import subprocess
import sys
import tempfile
import unittest
from contextlib import nullcontext
from pathlib import Path
from unittest.mock import patch

sys.path.insert(0, str(Path(__file__).resolve().parent))

import check_changed_origins as o  # noqa: E402
from header_core import apply_header  # noqa: E402
from notice_render import PEKKO_COMMIT  # noqa: E402
from origin_decisions import DECISION_HEADER  # noqa: E402
from original_apache import FIELDS, PROJECT_HEADER  # noqa: E402

LIGHTBEND = "// Copyright (C) 2009-2022 Lightbend Inc. <https://www.lightbend.com>"


def git(repo, *args):
    return subprocess.run(
        ["git", "-c", "user.name=t", "-c", "user.email=t@e", "-C", str(repo), *args],
        check=True,
        capture_output=True,
        text=True,
    ).stdout.strip()


class LostNotice(unittest.TestCase):
    def setUp(self):
        self.tmp = tempfile.TemporaryDirectory()
        self.repo = Path(self.tmp.name)
        git(self.repo, "init", "-q")
        self.path = self.repo / "crates/a/src/x.rs"
        self.path.parent.mkdir(parents=True)
        self.headed = apply_header("pub fn x() {}\n", "pekko")
        self.assertIn(LIGHTBEND, self.headed)
        self.path.write_text(self.headed, encoding="utf-8")
        git(self.repo, "add", "-A")
        git(self.repo, "commit", "-qm", "base")
        self.base = git(self.repo, "rev-parse", "HEAD")

    def tearDown(self):
        self.tmp.cleanup()

    def errors(self):
        return o.lost_notice_errors(self.repo, self.base, o.changed_rust_files(self.repo, self.base))

    def test_an_unchanged_notice_passes(self):
        self.path.write_text(self.headed + "pub fn y() {}\n", encoding="utf-8")
        self.assertEqual(self.errors(), [])

    def test_a_removed_notice_fails(self):
        self.path.write_text(self.headed.replace(LIGHTBEND + "\n//\n", ""), encoding="utf-8")
        self.assertEqual(len(self.errors()), 1)
        self.assertIn("notice-lost crates/a/src/x.rs", self.errors()[0])

    def test_a_replaced_notice_fails(self):
        self.path.write_text(self.headed.replace("2009-2022", "2011-2022"), encoding="utf-8")
        self.assertIn("notice-lost", self.errors()[0])

    def test_an_added_notice_passes(self):
        self.path.write_text(
            self.headed.replace(LIGHTBEND, LIGHTBEND + "\n//\n// Copyright 2015 Example."), encoding="utf-8"
        )
        self.assertEqual(self.errors(), [])

    def test_a_moved_file_is_compared_with_its_old_path(self):
        git(self.repo, "mv", "crates/a/src/x.rs", "crates/a/src/moved.rs")
        moved = self.repo / "crates/a/src/moved.rs"
        self.assertEqual(self.errors(), [])
        moved.write_text(self.headed.replace(LIGHTBEND + "\n//\n", ""), encoding="utf-8")
        self.assertIn("notice-lost crates/a/src/moved.rs（base では crates/a/src/x.rs）", self.errors()[0])

    def test_a_new_file_is_listed_without_a_base_path(self):
        new = self.repo / "crates/a/src/new.rs"
        new.write_text("pub fn n() {}\n", encoding="utf-8")
        git(self.repo, "add", "-N", "crates/a/src/new.rs")
        self.assertIn(("A", None, "crates/a/src/new.rs"), o.changed_rust_files(self.repo, self.base))
        self.assertEqual(self.errors(), [])


class ReviewedOriginal(unittest.TestCase):
    """A file whose Pekko notice was wrong gets the project header only with matching evidence (#3532)."""

    REL = "crates/a/src/effector.rs"
    BODY = "//! Effector\npub fn x() {}\n"
    PROJECT = "\n".join(PROJECT_HEADER) + "\n\n" + BODY

    def setUp(self):
        self.tmp = tempfile.TemporaryDirectory()
        self.addCleanup(self.tmp.cleanup)
        self.repo = Path(self.tmp.name)
        git(self.repo, "init", "-q")
        self.path = self.repo / self.REL
        self.path.parent.mkdir(parents=True)
        design = self.repo / "docs/design"
        design.mkdir(parents=True)
        self.ledger = design / "original-apache.tsv"
        self.ledger.write_text("\t".join(FIELDS) + "\n", encoding="utf-8")
        (design / "issue-206-file-origin.tsv").write_text("path\n", encoding="utf-8")
        (design / "issue-206-origin-decisions.tsv").write_text("\t".join(DECISION_HEADER) + "\n", encoding="utf-8")

    def commit(self, text):
        self.path.write_text(text, encoding="utf-8")
        git(self.repo, "add", "-A")
        git(self.repo, "commit", "-qm", "base")
        self.base = git(self.repo, "rev-parse", "HEAD")

    def register(self, text, rel=REL):
        digest = hashlib.sha256(text.encode()).hexdigest()
        row = (rel, digest, "a" * 40, PEKKO_COMMIT, "Local effector.", "No upstream effector.", "none")
        self.ledger.write_text("\t".join(FIELDS) + "\n" + "\t".join(row) + "\n", encoding="utf-8")

    def errors(self):
        return o.lost_notice_errors(self.repo, self.base, o.changed_rust_files(self.repo, self.base))

    def test_the_default_notice_gives_way_to_reviewed_evidence(self):
        self.commit(apply_header(self.BODY, "pekko"))
        self.path.write_text(self.PROJECT, encoding="utf-8")
        self.assertIn(f"notice-lost {self.REL}", self.errors()[0])
        self.register(self.PROJECT)
        self.assertEqual(self.errors(), [])

    def test_evidence_of_other_bytes_or_another_path_does_not_help(self):
        self.commit(apply_header(self.BODY, "pekko"))
        self.path.write_text(self.PROJECT + "pub fn y() {}\n", encoding="utf-8")
        self.register(self.PROJECT)
        self.assertIn(f"notice-lost {self.REL}", self.errors()[0])
        self.path.write_text(self.PROJECT, encoding="utf-8")
        self.register(self.PROJECT, "crates/a/src/other.rs")
        self.assertIn(f"notice-lost {self.REL}", self.errors()[0])

    def test_a_notice_of_a_named_source_stays_in_spite_of_evidence(self):
        self.commit(apply_header(self.BODY, "pekko").replace("2009-2022", "2016-2022"))
        self.path.write_text(self.PROJECT, encoding="utf-8")
        self.register(self.PROJECT)
        self.assertIn(f"notice-lost {self.REL}", self.errors()[0])

    def test_a_pekko_header_never_replaces_the_project_header(self):
        self.commit(self.PROJECT)
        self.assertEqual(self.errors(), [])
        for text in [apply_header(self.BODY, "pekko"), self.BODY]:
            self.path.write_text(text, encoding="utf-8")
            self.assertIn(f"original-header-lost {self.REL}", self.errors()[0])


class OriginalApacheNotice(unittest.TestCase):
    def setUp(self):
        self.tmp = tempfile.TemporaryDirectory()
        self.addCleanup(self.tmp.cleanup)
        self.repo = Path(self.tmp.name)
        self.rel = "crates/a/src/helper/replay.rs"
        self.child = self.repo / self.rel
        self.child.parent.mkdir(parents=True)
        self.header = "// SPDX-License-Identifier: Apache-2.0\n\n"
        self.source = "actor/src/main/scala/org/apache/pekko/ExampleHelper.scala"
        self.notice = "Example Authors（ExampleHelper.scala）"
        self.declaration = "pub struct ExampleHelper;\n"

    def errors(self):
        from origin_pekko import PekkoIndex

        index = PekkoIndex(frozenset([self.source]), {}, {"ExampleHelper": [self.source]}, {},
                           {self.source: ["Example Authors"]})
        with patch("classify_file_origin.ledger_index", return_value={}), \
                patch("origin_pekko.open_pekko", return_value=nullcontext(index)):
            return o.third_party_errors(self.repo, [self.rel], self.repo)

    def test_direct_notice_conflicts_with_spdx_only(self):
        self.child.write_text(self.header + self.declaration)
        self.assertEqual(self.errors(), [f"origin-conflict {self.rel}: original-apache requires {self.notice}"])

    def test_inherited_notice_conflicts_with_spdx_only(self):
        self.child.write_text(self.header + "fn replay() {}\n")
        self.assertEqual(self.errors(), [])
        self.child.parent.with_suffix(".rs").write_text(apply_header(self.declaration, "pekko"))
        self.assertEqual(self.errors(), [f"origin-conflict {self.rel}: original-apache requires {self.notice}"])


class AddedManifestRow(unittest.TestCase):
    HEADER = "path\t判定\t付けるSPDX\n"

    def setUp(self):
        self.tmp = tempfile.TemporaryDirectory()
        self.repo = Path(self.tmp.name)
        git(self.repo, "init", "-q")
        self.manifest = self.repo / o.MANIFEST
        self.manifest.parent.mkdir(parents=True)
        self.manifest.write_text(self.HEADER + "crates/a/src/a.rs\tPekko 由来\tApache-2.0\n", encoding="utf-8")
        git(self.repo, "add", "-A")
        git(self.repo, "commit", "-qm", "base")
        self.base = git(self.repo, "rev-parse", "HEAD")

    def tearDown(self):
        self.tmp.cleanup()

    def branch(self, name, path, add_row):
        git(self.repo, "checkout", "-q", "-b", name, self.base)
        target = self.repo / path
        target.parent.mkdir(parents=True, exist_ok=True)
        target.write_text(apply_header("pub fn f() {}\n", "pekko"), encoding="utf-8")
        if add_row:
            with self.manifest.open("a", encoding="utf-8") as manifest:
                manifest.write(f"{path}\tPekko 由来\tApache-2.0\n")
        git(self.repo, "add", "-A")
        git(self.repo, "commit", "-qm", name)
        return git(self.repo, "rev-parse", "HEAD")

    def merge_tree(self, add_row):
        left = self.branch(f"left-{add_row}", "crates/a/src/left.rs", add_row)
        right = self.branch(f"right-{add_row}", "crates/a/src/right.rs", add_row)
        return subprocess.run(
            ["git", "-C", str(self.repo), "merge-tree", "--write-tree", left, right], capture_output=True, text=True
        )

    def test_an_unchanged_manifest_passes(self):
        self.assertEqual(o.added_row_errors(self.repo, self.base), [])

    def test_an_added_row_fails(self):
        with self.manifest.open("a", encoding="utf-8") as manifest:
            manifest.write("crates/a/src/b.rs\tfraktor 独自\tApache-2.0\n")
        errors = o.added_row_errors(self.repo, self.base)
        self.assertEqual(len(errors), 1)
        self.assertIn("manifest-row-added crates/a/src/b.rs", errors[0])

    def test_a_removed_row_passes(self):
        self.manifest.write_text(self.HEADER, encoding="utf-8")
        self.assertEqual(o.added_row_errors(self.repo, self.base), [])

    def test_a_pull_request_is_compared_with_the_first_parent_of_the_test_merge(self):
        feature = self.branch("feature", "crates/a/src/feature.rs", add_row=False)
        git(self.repo, "checkout", "-q", "-b", "trunk", self.base)
        with self.manifest.open("a", encoding="utf-8") as manifest:
            manifest.write("crates/a/src/main_only.rs\tPekko 由来\tApache-2.0\n")
        git(self.repo, "add", "-A")
        git(self.repo, "commit", "-qm", "main adds a row")
        trunk = git(self.repo, "rev-parse", "HEAD")
        git(self.repo, "merge", "-q", "--no-ff", "-m", "test merge", feature)
        self.assertEqual(o.first_parent(self.repo), trunk)
        old = os.environ.get("GITHUB_EVENT_NAME")
        os.environ["GITHUB_EVENT_NAME"] = "pull_request"
        try:
            base = o.resolve_base(self.repo, None)
        finally:
            if old is None:
                del os.environ["GITHUB_EVENT_NAME"]
            else:
                os.environ["GITHUB_EVENT_NAME"] = old
        self.assertEqual(base, trunk)
        self.assertEqual(o.added_row_errors(self.repo, base), [])
        self.assertEqual(len(o.added_row_errors(self.repo, self.base)), 1)

    def test_two_branches_adding_files_without_rows_merge_cleanly(self):
        merged = self.merge_tree(add_row=False)
        self.assertEqual(merged.returncode, 0, merged.stdout)

    def test_two_branches_adding_rows_conflict(self):
        merged = self.merge_tree(add_row=True)
        self.assertEqual(merged.returncode, 1, merged.stdout)
        self.assertIn(o.MANIFEST, merged.stdout)


class MovedManifestRow(unittest.TestCase):
    """#1077: a `git mv` that keeps the content renames the row; everything else is still an added row."""

    HEADER = "path\t判定\t付けるSPDX\n"
    OLD = "crates/a/src/a.rs"
    NEW = "crates/a/src/b/a.rs"

    def setUp(self):
        self.tmp = tempfile.TemporaryDirectory()
        self.repo = Path(self.tmp.name)
        git(self.repo, "init", "-q")
        (self.repo / self.OLD).parent.mkdir(parents=True)
        (self.repo / self.OLD).write_text(apply_header("pub fn a() {}\n", "pekko"), encoding="utf-8")
        self.manifest = self.repo / o.MANIFEST
        self.manifest.parent.mkdir(parents=True)
        self.write_rows((self.OLD, "Pekko 由来"))
        git(self.repo, "add", "-A")
        git(self.repo, "commit", "-qm", "base")
        self.base = git(self.repo, "rev-parse", "HEAD")
        (self.repo / self.NEW).parent.mkdir(parents=True)

    def tearDown(self):
        self.tmp.cleanup()

    def write_rows(self, *rows):
        self.manifest.write_text(
            self.HEADER + "".join(f"{path}\t{origin}\tApache-2.0\n" for path, origin in rows), encoding="utf-8"
        )

    def errors(self):
        return o.added_row_errors(self.repo, self.base)

    def test_a_pure_move_renames_its_row(self):
        git(self.repo, "mv", self.OLD, self.NEW)
        self.write_rows((self.NEW, "Pekko 由来"))
        self.assertEqual(self.errors(), [])

    def test_a_move_with_a_changed_content_fails(self):
        git(self.repo, "mv", self.OLD, self.NEW)
        with (self.repo / self.NEW).open("a", encoding="utf-8") as moved:
            moved.write("pub fn b() {}\n")
        self.write_rows((self.NEW, "Pekko 由来"))
        self.assertEqual(len(self.errors()), 1)
        self.assertIn(f"manifest-row-added {self.NEW}", self.errors()[0])

    def test_a_pure_move_that_changes_another_column_fails(self):
        git(self.repo, "mv", self.OLD, self.NEW)
        self.write_rows((self.NEW, "fraktor 独自"))
        self.assertEqual(len(self.errors()), 1)
        self.assertIn(f"manifest-row-added {self.NEW}", self.errors()[0])

    def test_a_copy_that_keeps_the_old_file_fails(self):
        (self.repo / self.NEW).write_bytes((self.repo / self.OLD).read_bytes())
        self.write_rows((self.NEW, "Pekko 由来"))
        self.assertEqual(len(self.errors()), 1)
        self.assertIn(f"manifest-row-added {self.NEW}", self.errors()[0])

    def test_one_moved_file_backs_only_one_row(self):
        twin = "crates/a/src/b/twin.rs"
        git(self.repo, "mv", self.OLD, self.NEW)
        (self.repo / twin).write_bytes((self.repo / self.NEW).read_bytes())
        self.write_rows((self.NEW, "Pekko 由来"), (twin, "Pekko 由来"))
        self.assertEqual(len(self.errors()), 1)
        self.assertIn(f"manifest-row-added {twin}", self.errors()[0])

    def test_a_new_row_beside_a_pure_move_fails(self):
        git(self.repo, "mv", self.OLD, self.NEW)
        self.write_rows((self.NEW, "Pekko 由来"), ("crates/a/src/c.rs", "Pekko 由来"))
        self.assertEqual(len(self.errors()), 1)
        self.assertIn("manifest-row-added crates/a/src/c.rs", self.errors()[0])


class CrateMoveOrigins(unittest.TestCase):
    """#2184: moving a crate directory preserves manifest row and notice checks even when content changes."""

    HEADER = "path\t判定\t付けるSPDX\n"

    def setUp(self):
        self.tmp = tempfile.TemporaryDirectory()
        self.addCleanup(self.tmp.cleanup)
        self.repo = Path(self.tmp.name)
        git(self.repo, "init", "-q")
        self.manifest = self.repo / o.MANIFEST
        self.manifest.parent.mkdir(parents=True)
        self.headed = apply_header("pub fn a() {}\n", "pekko")
        self.write_crate("crates/fraktor-actor", "fraktor-actor", "src/a.rs", self.headed)
        self.write_crate("crates/fraktor-actor-kernel", "fraktor-actor-kernel", "src/k.rs", self.headed)
        self.write_rows(
            ("crates/fraktor-actor/src/a.rs", "Pekko 由来"), ("crates/fraktor-actor-kernel/src/k.rs", "Pekko 由来")
        )
        git(self.repo, "add", "-A")
        git(self.repo, "commit", "-qm", "base")
        self.base = git(self.repo, "rev-parse", "HEAD")

    def write_crate(self, rel_dir, name, rel_file, content):
        cargo = self.repo / rel_dir / "Cargo.toml"
        cargo.parent.mkdir(parents=True, exist_ok=True)
        cargo.write_text(f'[package]\nname = "{name}"\nversion = "0.1.0"\n', encoding="utf-8")
        target = self.repo / rel_dir / rel_file
        target.parent.mkdir(parents=True, exist_ok=True)
        target.write_text(content, encoding="utf-8")

    def write_rows(self, *rows):
        self.manifest.write_text(
            self.HEADER + "".join(f"{path}\t{origin}\tApache-2.0\n" for path, origin in rows), encoding="utf-8"
        )

    def move_both_crates(self, actor_content=None, kernel_content=None):
        git(self.repo, "rm", "-rfq", "crates/fraktor-actor", "crates/fraktor-actor-kernel")
        self.write_crate(
            "crates/actor/bundle",
            "fraktor-actor",
            "src/a.rs",
            actor_content if actor_content is not None else self.headed + "// doc link updated\n",
        )
        self.write_crate(
            "crates/actor/kernel",
            "fraktor-actor-kernel",
            "src/k.rs",
            kernel_content if kernel_content is not None else self.headed + "// kernel doc link updated\n",
        )
        git(self.repo, "add", "-A")

    def test_crate_move_with_modified_content_and_prefix_sharing_crates_passes(self):
        self.move_both_crates()
        self.write_rows(("crates/actor/bundle/src/a.rs", "Pekko 由来"), ("crates/actor/kernel/src/k.rs", "Pekko 由来"))
        self.assertEqual(o.added_row_errors(self.repo, self.base), [])
        self.assertEqual(o.lost_notice_errors(self.repo, self.base, o.changed_rust_files(self.repo, self.base)), [])

    def test_crate_move_that_changes_another_manifest_column_fails(self):
        self.move_both_crates()
        self.write_rows(
            ("crates/actor/bundle/src/a.rs", "fraktor 独自"), ("crates/actor/kernel/src/k.rs", "Pekko 由来")
        )
        errors = o.added_row_errors(self.repo, self.base)
        self.assertEqual(len(errors), 1)
        self.assertIn("manifest-row-added crates/actor/bundle/src/a.rs", errors[0])

    def test_crate_move_that_drops_origin_notice_even_with_low_similarity_fails(self):
        # Rewrite the body heavily so `git diff -M` reports A/D instead of R; crate identity must still catch lost notice.
        rewritten = "// SPDX-License-Identifier: Apache-2.0\n\n" + "\n".join(f"pub fn f{i}() {{}}" for i in range(40))
        self.move_both_crates(actor_content=rewritten)
        errors = o.lost_notice_errors(self.repo, self.base, o.changed_rust_files(self.repo, self.base))
        self.assertEqual(len(errors), 1)
        self.assertIn("notice-lost crates/actor/bundle/src/a.rs（base では crates/fraktor-actor/src/a.rs）", errors[0])

    def test_moving_file_to_different_crate_with_changed_content_fails(self):
        self.move_both_crates()
        (self.repo / "crates/actor/bundle/src/a.rs").unlink()
        (self.repo / "crates/actor/kernel/src/a.rs").write_text(self.headed + "pub fn moved() {}\n", encoding="utf-8")
        git(self.repo, "add", "-A")
        self.write_rows(("crates/actor/kernel/src/a.rs", "Pekko 由来"), ("crates/actor/kernel/src/k.rs", "Pekko 由来"))
        errors = o.added_row_errors(self.repo, self.base)
        self.assertEqual(len(errors), 1)
        self.assertIn("manifest-row-added crates/actor/kernel/src/a.rs", errors[0])

    def test_adding_new_row_beside_crate_move_fails(self):
        self.move_both_crates()
        (self.repo / "crates/actor/bundle/src/new.rs").write_text(self.headed, encoding="utf-8")
        git(self.repo, "add", "-A")
        self.write_rows(
            ("crates/actor/bundle/src/a.rs", "Pekko 由来"),
            ("crates/actor/bundle/src/new.rs", "Pekko 由来"),
            ("crates/actor/kernel/src/k.rs", "Pekko 由来"),
        )
        errors = o.added_row_errors(self.repo, self.base)
        self.assertEqual(len(errors), 1)
        self.assertIn("manifest-row-added crates/actor/bundle/src/new.rs", errors[0])

    def test_crate_move_when_git_pairs_x_with_deleted_z_still_catches_lost_notice(self):
        # x.rs has a Pekko notice; z.rs has none.
        x_body = "".join(f"pub fn ax_{i}(v: u32) -> u32 {{ v.wrapping_add({i}) }}\n" for i in range(40))
        z_body = "".join(f"pub fn az_{i}(v: u32) -> u32 {{ v.wrapping_mul({i + 3}) }}\n" for i in range(60))
        x_headed = apply_header(x_body, "pekko")
        z_headed = apply_header(z_body, "original", year="2026")
        self.write_crate("crates/fraktor-actor", "fraktor-actor", "src/x.rs", x_headed)
        self.write_crate("crates/fraktor-actor", "fraktor-actor", "src/z.rs", z_headed)
        self.write_rows(
            ("crates/fraktor-actor/src/a.rs", "Pekko 由来"),
            ("crates/fraktor-actor/src/x.rs", "Pekko 由来"),
            ("crates/fraktor-actor/src/z.rs", "fraktor 独自"),
            ("crates/fraktor-actor-kernel/src/k.rs", "Pekko 由来"),
        )
        git(self.repo, "add", "-A")
        git(self.repo, "commit", "-qm", "base with x and z")
        base = git(self.repo, "rev-parse", "HEAD")

        # Move crates; overwrite x.rs with z.rs's body + x.rs's body without notice, and delete z.rs.
        self.move_both_crates()
        (self.repo / "crates/actor/bundle/src/x.rs").write_text(
            z_headed.replace(z_body, z_body + x_body), encoding="utf-8"
        )
        git(self.repo, "add", "-A")

        # Confirm git diff -M really pairs crates/fraktor-actor/src/z.rs -> crates/actor/bundle/src/x.rs.
        raw_diff = git(self.repo, "diff", "--name-status", "-M", base, "--", "crates")
        self.assertIn("crates/fraktor-actor/src/z.rs\tcrates/actor/bundle/src/x.rs", raw_diff)

        changes = o.changed_rust_files(self.repo, base)
        self.assertEqual(len([new for _, _, new in changes if new == "crates/actor/bundle/src/x.rs"]), 1)

        # Case 1: manifest row of x.rs dropped.
        self.write_rows(
            ("crates/actor/bundle/src/a.rs", "Pekko 由来"),
            ("crates/actor/kernel/src/k.rs", "Pekko 由来"),
        )
        errors_dropped = o.lost_notice_errors(self.repo, base, changes)
        self.assertEqual(len(errors_dropped), 1, errors_dropped)
        self.assertIn("notice-lost crates/actor/bundle/src/x.rs（base では crates/fraktor-actor/src/x.rs）", errors_dropped[0])

        # Case 2: manifest row of x.rs kept with path rewritten.
        self.write_rows(
            ("crates/actor/bundle/src/a.rs", "Pekko 由来"),
            ("crates/actor/bundle/src/x.rs", "Pekko 由来"),
            ("crates/actor/kernel/src/k.rs", "Pekko 由来"),
        )
        errors_kept = o.lost_notice_errors(self.repo, base, changes)
        self.assertEqual(len(errors_kept), 1, errors_kept)
        self.assertIn("notice-lost crates/actor/bundle/src/x.rs（base では crates/fraktor-actor/src/x.rs）", errors_kept[0])

    def test_crate_move_with_swapped_file_contents_fails_with_notice_lost(self):
        x_body = "".join(f"pub fn sx_{i}(v: u32) -> u32 {{ v.wrapping_add({i}) }}\n" for i in range(40))
        y_body = "".join(f"pub fn sy_{i}(v: u32) -> u32 {{ v.wrapping_mul({i + 5}) }}\n" for i in range(40))
        x_headed = apply_header(x_body, "pekko")
        y_headed = apply_header(y_body, "original", year="2026")
        self.write_crate("crates/fraktor-actor", "fraktor-actor", "src/x.rs", x_headed)
        self.write_crate("crates/fraktor-actor", "fraktor-actor", "src/y.rs", y_headed)
        git(self.repo, "add", "-A")
        git(self.repo, "commit", "-qm", "base with x and y")
        base = git(self.repo, "rev-parse", "HEAD")

        self.move_both_crates()
        (self.repo / "crates/actor/bundle/src/x.rs").write_text(y_headed, encoding="utf-8")
        (self.repo / "crates/actor/bundle/src/y.rs").write_text(x_headed, encoding="utf-8")
        git(self.repo, "add", "-A")

        changes = o.changed_rust_files(self.repo, base)
        errors = o.lost_notice_errors(self.repo, base, changes)
        self.assertEqual(len(errors), 1, errors)
        self.assertIn("notice-lost crates/actor/bundle/src/x.rs（base では crates/fraktor-actor/src/x.rs）", errors[0])


if __name__ == "__main__":
    unittest.main()
