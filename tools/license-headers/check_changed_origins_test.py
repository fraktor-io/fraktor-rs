"""check_changed_origins.py の試験（#1220・#1416）。原典の git リポジトリは要らない。

uv run --with pyyaml python3 tools/license-headers/check_changed_origins_test.py
"""

import hashlib
import io
import os
import subprocess
import sys
import tempfile
import unittest
from contextlib import nullcontext, redirect_stderr, redirect_stdout
from pathlib import Path
from unittest.mock import patch

sys.path.insert(0, str(Path(__file__).resolve().parent))

import check_changed_origins as o  # noqa: E402
import license_headers_cli_test as cli  # noqa: E402
from header_core import apply_header  # noqa: E402
from notice_render import PEKKO_COMMIT  # noqa: E402
from origin_decisions import DECISION_HEADER  # noqa: E402
from origin_pekko import PekkoIndex  # noqa: E402
from original_apache import FIELDS, PROJECT_HEADER  # noqa: E402
from provenance import Provenance  # noqa: E402

LIGHTBEND = "// Copyright (C) 2009-2022 Lightbend Inc. <https://www.lightbend.com>"


def git(repo, *args):
    return subprocess.run(
        ["git", "-c", "user.name=t", "-c", "user.email=t@e", "-C", str(repo), *args],
        check=True,
        capture_output=True,
        text=True,
    ).stdout.strip()


def empty_ledger(repo):
    (repo / "ledger").mkdir(exist_ok=True)
    (repo / "ledger/nodes.yaml").write_text("nodes: []\n", encoding="utf-8")


def lost_notice_errors(repo, base):
    """The errors against an upstream that holds no file at all."""
    empty_ledger(repo)
    empty = PekkoIndex(paths=frozenset(), stems={}, types={}, folded={}, notices={})
    with (
        patch("origin_pekko.open_pekko", return_value=nullcontext(empty)),
        Provenance(repo, repo) as provenance,
    ):
        return o.lost_notice_errors(repo, base, o.changed_rust_files(repo, base), provenance)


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
        return lost_notice_errors(self.repo, self.base)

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
        return lost_notice_errors(self.repo, self.base)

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

    def test_a_notice_of_another_year_stays_when_the_body_names_pekko(self):
        cited = self.PROJECT + "// As Pekko does.\n"
        self.commit(apply_header(self.BODY, "pekko").replace("2009-2022", "2016-2022"))
        self.path.write_text(cited, encoding="utf-8")
        self.register(cited)
        self.assertIn(f"notice-lost {self.REL}", self.errors()[0])
        self.path.write_text(self.PROJECT, encoding="utf-8")
        self.register(self.PROJECT)
        self.assertEqual(self.errors(), [])

    def test_a_pekko_header_never_replaces_the_project_header(self):
        self.commit(self.PROJECT)
        self.assertEqual(self.errors(), [])
        for text in [apply_header(self.BODY, "pekko"), self.BODY]:
            self.path.write_text(text, encoding="utf-8")
            self.assertIn(f"original-header-lost {self.REL}", self.errors()[0])


class ProvenanceGate(unittest.TestCase):
    """#4168: the whole gate against a small upstream with a Lightbend file, an ASF-only file and a Netty block."""

    REL = "crates/a/src/thing.rs"
    OWN = "pub fn own() {}\n"
    PROJECT = "\n".join(PROJECT_HEADER) + "\n\n"
    FROM_ASF = f"//! Ported from Pekko `{cli.ID_SCALA}`.\npub fn id() {{}}\n"
    FROM_LIGHTBEND = f"//! Ported from Pekko `{cli.CELL_SCALA}`.\npub fn cell() {{}}\n"
    GUESSED = cli.ProvenanceCliTest.GUESSED
    NETTY = ("Copyright 2017 The Netty Project（DnsSettings.scala）",)
    SPELLINGS = (
        "// Copyright 2009-2022 Lightbend, Inc.",
        "// Copyright (c) 2009-2022 LIGHTBEND INC",
        "// © 2009–2022 Lightbend",
        "// (C) 2011 Typesafe Inc. <http://www.typesafe.com>",
        "// Copyright (C) since 2016 Light bend Inc.",
        "// Copyright 2009-2022 Example Authors and Lightbend Inc.",
        "// Copyright (C) 2009-2022\n// Lightbend Inc.",
        "// Copyright (C) 2009-2022 Ｌightbend Inc.",
    )

    def setUp(self):
        self.tmp = tempfile.TemporaryDirectory()
        self.addCleanup(self.tmp.cleanup)
        root = Path(self.tmp.name)
        self.repo = root / "repo"
        self.repo.mkdir()
        git(self.repo, "init", "-q")
        self.pekko, self.commit = cli.make_fake_pekko(root)
        cli.pin_pekko(self, self.commit)
        self.write("ledger/nodes.yaml", "nodes: []\n")
        self.write("docs/design/issue-206-origin-decisions.tsv", "\t".join(DECISION_HEADER) + "\n")
        self.manifest()

    def write(self, rel, text):
        target = self.repo / rel
        target.parent.mkdir(parents=True, exist_ok=True)
        target.write_text(text, encoding="utf-8")

    def manifest(self, *rows):
        cli.write_tsv(self.repo / o.MANIFEST, cli.TSV_COLS, rows)

    def row(self, verdict, kind, sources="", rel=REL):
        return [rel, verdict, kind, "", "", "", "crates", "Apache-2.0", "判定", sources, "", ""]

    def map_to(self, source, rel=REL):
        """Record `rel` in the ledger as the port of `source`, or nothing at all without a source."""
        node = f"  - id: {source}\n    rust:\n      test_file: {rel}\n"
        self.write("ledger/nodes.yaml", f"nodes:\n{node}" if source else "nodes: []\n")

    def register(self, text, rel=REL):
        digest = hashlib.sha256(text.encode()).hexdigest()
        row = (rel, digest, "a" * 40, self.commit, "Local code.", "No upstream counterpart.", "none")
        cli.write_tsv(self.repo / "docs/design/original-apache.tsv", FIELDS, [row])

    def headed(self, body, *sources, third_party=()):
        notice = cli.notice_of(self.pekko, *sources, third_party=third_party)
        return apply_header(body, "pekko", notice_lines=notice)

    def cell_notice(self):
        return next(line for line in cli.notice_of(self.pekko, cli.CELL_SCALA) if "Lightbend" in line)

    def commit_base(self, **files):
        for rel, text in files.items():
            self.write(rel, text)
        git(self.repo, "add", "-A")
        git(self.repo, "commit", "-qm", "base", "--allow-empty")
        self.base = git(self.repo, "rev-parse", "HEAD")

    def gate(self):
        git(self.repo, "add", "-A")
        out, err = io.StringIO(), io.StringIO()
        with redirect_stdout(out), redirect_stderr(err):
            rc = o.main(["--repo", str(self.repo), "--base", self.base, "--pekko", str(self.pekko)])
        return rc, out.getvalue() + err.getvalue()

    def assert_passes(self):
        rc, out = self.gate()
        self.assertEqual(rc, 0, out)

    def assert_fails(self, code, rel=REL):
        rc, out = self.gate()
        self.assertEqual(rc, 1, out)
        self.assertIn(f"{code} {rel}", out)

    def test_a_new_file_without_evidence_may_not_carry_lightbend(self):
        self.commit_base()
        for text in (apply_header(self.OWN, "pekko"), self.headed(self.OWN, cli.CELL_SCALA)):
            self.write(self.REL, text)
            self.assert_fails("unproven-notice")
        self.write(self.REL, self.PROJECT + self.OWN)
        self.register(self.PROJECT + self.OWN)
        self.assert_passes()

    def test_words_that_do_not_name_pekko_are_no_evidence_for_lightbend(self):
        self.commit_base()
        for body in cli.ProvenanceCliTest.GENERIC:
            with self.subTest(body):
                self.write(self.REL, apply_header(body, "pekko"))
                self.assert_fails("unproven-notice")
                self.write(self.REL, apply_header(body + "// As Pekko does.\n", "pekko"))
                self.assert_passes()

    def test_an_equal_name_is_no_evidence_for_lightbend(self):
        rel = "crates/a/src/actor_cell.rs"
        self.commit_base()
        for body in (self.OWN, "pub struct ActorCell;\n"):
            self.write(rel, apply_header(body, "pekko"))
            self.assert_fails("unproven-notice", rel)
        self.map_to(cli.CELL_SCALA, rel)
        self.assert_passes()

    def test_each_spelling_of_a_lightbend_notice_needs_evidence(self):
        self.commit_base()
        for line in self.SPELLINGS:
            with self.subTest(line):
                self.write(self.REL, apply_header(self.OWN, "pekko").replace(LIGHTBEND, line))
                self.assert_fails("unproven-notice")
                self.write(self.REL, apply_header(self.FROM_LIGHTBEND, "pekko").replace(LIGHTBEND, line))
                self.assert_passes()

    def test_another_spelling_of_a_lightbend_notice_may_go_like_the_usual_one(self):
        for line, rc in (
            ("// Copyright 2016-2022 Lightbend, Inc.", 0),
            ("// Copyright (c) 2016 Typesafe Inc.", 0),
            ("// Copyright 2016-2022 Lightbend Inc. and Example Authors", 1),
            ("// Copyright EPFL and Lightbend, Inc.", 1),
        ):
            with self.subTest(line):
                wrong = self.headed(self.OWN, cli.CELL_SCALA).replace(self.cell_notice(), line)
                self.commit_base(**{self.REL: wrong})
                self.write(self.REL, self.PROJECT + self.OWN)
                self.register(self.PROJECT + self.OWN)
                self.assertEqual(self.gate()[0], rc)
                self.commit_base(**{self.REL: apply_header(self.FROM_ASF, "pekko").replace(LIGHTBEND, line)})
                self.write(self.REL, self.headed(self.FROM_ASF, cli.ID_SCALA))
                self.assertEqual(self.gate()[0], rc)

    def test_the_notice_of_the_scala_library_is_not_one_of_lightbend(self):
        self.commit_base()
        scala = "// Copyright EPFL and Lightbend, Inc."
        self.write(self.REL, apply_header(self.OWN, "pekko").replace(LIGHTBEND, scala))
        self.assert_passes()

    def test_a_new_port_carries_lightbend(self):
        self.commit_base()
        self.write(self.REL, self.headed(self.FROM_LIGHTBEND, cli.CELL_SCALA))
        self.assert_passes()

    def test_a_new_part_of_a_ported_module_carries_lightbend(self):
        part, unit = "crates/a/src/thing/part.rs", "crates/a/src/thing/part_test.rs"
        self.commit_base(**{self.REL: self.headed(self.FROM_LIGHTBEND, cli.CELL_SCALA)})
        self.write(part, apply_header(self.OWN, "pekko"))
        self.assert_passes()
        self.write(unit, apply_header(self.OWN, "pekko"))
        self.assert_fails("unproven-notice", unit)

    def test_a_new_part_of_a_module_that_only_mentions_pekko_does_not(self):
        part = "crates/a/src/thing/part.rs"
        self.commit_base(**{self.REL: apply_header("//! Unlike Pekko, this is local.\n", "pekko")})
        self.write(part, apply_header(self.OWN, "pekko"))
        self.assert_fails("unproven-notice", part)

    def test_a_file_that_already_had_the_notice_may_change(self):
        self.commit_base(**{self.REL: apply_header(self.OWN, "pekko")})
        self.write(self.REL, apply_header(self.OWN + "pub fn more() {}\n", "pekko"))
        self.assert_passes()
        git(self.repo, "mv", self.REL, "crates/a/src/moved.rs")
        self.assert_passes()

    def test_an_original_file_may_not_gain_the_notice(self):
        self.commit_base(**{self.REL: "// SPDX-License-Identifier: Apache-2.0\n\n" + self.OWN})
        self.write(self.REL, apply_header(self.OWN, "pekko"))
        self.assert_fails("unproven-notice")

    def test_an_asf_only_upstream_file_drops_lightbend(self):
        for before in (apply_header(self.FROM_ASF, "pekko"), self.headed(self.FROM_ASF, cli.CELL_SCALA)):
            self.commit_base(**{self.REL: before})
            self.write(self.REL, self.headed(self.FROM_ASF, cli.ID_SCALA))
            self.assert_passes()

    def test_an_upstream_file_with_lightbend_keeps_it(self):
        both = self.FROM_ASF + f"/// See `{cli.CELL_SCALA}`.\npub fn cell() {{}}\n"
        default, asf = (lambda body: apply_header(body, "pekko")), (lambda body: self.headed(body, cli.ID_SCALA))
        for name, before, after in (
            ("lightbend source", default(self.FROM_LIGHTBEND), asf(self.FROM_LIGHTBEND)),
            ("one of two sources", default(both), asf(both)),
            ("no source", default(self.OWN), asf(self.OWN)),
            ("equal type name", default(self.GUESSED), asf(self.GUESSED)),
            ("reworded source", default(self.FROM_LIGHTBEND), asf(self.FROM_ASF)),
            ("netty", self.headed(self.FROM_ASF, cli.CELL_SCALA, third_party=self.NETTY), asf(self.FROM_ASF)),
            ("other text", default(self.FROM_ASF), asf(self.FROM_ASF).replace("additional", "more")),
            ("no header", default(self.FROM_ASF), self.FROM_ASF),
        ):
            with self.subTest(name):
                self.commit_base(**{self.REL: before})
                self.write(self.REL, after)
                self.assert_fails("notice-lost")

    def test_an_equal_file_name_is_no_named_source(self):
        rel = "crates/a/src/id_generator.rs"
        self.commit_base(**{rel: apply_header(self.OWN, "pekko")})
        self.write(rel, self.headed(self.OWN, cli.ID_SCALA))
        self.assert_fails("notice-lost", rel)

    def test_a_rename_does_not_hide_the_upstream_file_that_the_old_name_led_to(self):
        old, new = "crates/a/src/actor_cell.rs", "crates/a/src/renamed.rs"
        body = "".join(f"pub fn cell_{i}(v: u32) -> u32 {{ v.wrapping_add({i}) }}\n" for i in range(40))
        cited = self.FROM_ASF + body
        self.commit_base(**{old: apply_header(body, "pekko")})
        self.write(old, self.headed(cited, cli.ID_SCALA))
        self.assert_fails("notice-lost", old)
        git(self.repo, "mv", old, new)
        self.assert_fails("notice-lost", f"{new}（base では {old}）")

    def test_no_other_words_hide_the_upstream_file_that_a_name_leads_to(self):
        generic, marker = cli.ProvenanceCliTest.GENERIC, "//! Ported from Pekko.\n"
        few = ("", generic[0], marker)
        for rel, body, words in (
            ("crates/a/src/actor_cell.rs", self.OWN, (*generic, marker, "//! As Pekko does.\n")),
            ("crates/a/src/actor_cell_test.rs", self.OWN, few),
            (self.REL, "pub struct ActorCell;\n", few),
            (self.REL, "pub struct ACTORCell;\n", few),
            (self.REL, "// Like `ActorCell.invoke`.\n" + self.OWN, (*few, self.GUESSED)),
            ("crates/a/src/id_generator.rs", "pub struct ActorCell;\n", few),
        ):
            for word in words:
                with self.subTest(rel=rel, body=body, word=word):
                    self.commit_base(**{rel: apply_header(word + body, "pekko")})
                    self.write(rel, self.headed(self.FROM_ASF + body, cli.ID_SCALA))
                    self.assert_lightbend_source_found(rel)

    def test_no_other_words_hide_the_name_of_the_module_root(self):
        part = "crates/a/src/actor_cell/part.rs"
        root = apply_header("//! Ported from Pekko.\n" + self.OWN, "pekko")
        self.commit_base(**{"crates/a/src/actor_cell.rs": root, part: apply_header(self.OWN, "pekko")})
        self.write(part, self.headed(self.FROM_ASF, cli.ID_SCALA))
        self.assert_lightbend_source_found(part)

    def test_a_base_that_names_its_asf_only_upstream_file_is_not_judged_by_an_equal_name(self):
        rel = "crates/a/src/actor_cell.rs"
        self.commit_base(**{rel: apply_header(self.FROM_ASF, "pekko")})
        self.write(rel, self.headed(self.FROM_ASF, cli.ID_SCALA))
        self.assert_passes()

    def test_no_other_words_hide_the_third_party_notice_that_a_name_leads_to(self):
        rel = "crates/a/src/dns_settings.rs"
        self.commit_base()
        for word in ("//! As Pekko does.\n", "//! Ported from Pekko.\n", "//! Keeps the upstream behavior of Pekko.\n"):
            with self.subTest(word):
                self.write(rel, apply_header(word + self.OWN, "pekko"))
                self.assert_fails("notice-missing", rel)

    def test_a_renamed_file_of_an_asf_only_upstream_file_drops_lightbend(self):
        old, new = "crates/a/src/id_generator.rs", "crates/a/src/renamed.rs"
        body = "".join(f"pub fn id_{i}(v: u32) -> u32 {{ v.wrapping_add({i}) }}\n" for i in range(40))
        self.commit_base(**{old: apply_header(body, "pekko")})
        self.write(old, self.headed(self.FROM_ASF + body, cli.ID_SCALA))
        git(self.repo, "mv", old, new)
        self.assert_passes()

    def test_a_new_citation_does_not_hide_the_upstream_file_of_the_module_root(self):
        part = "crates/a/src/thing/part.rs"
        root = apply_header(self.FROM_LIGHTBEND, "pekko")
        for body in (self.OWN, "//! As Pekko does.\n" + self.OWN):
            with self.subTest(body):
                self.commit_base(**{self.REL: root, part: apply_header(body, "pekko")})
                self.write(part, self.headed(self.FROM_ASF + body, cli.ID_SCALA))
                self.assert_fails("notice-lost", part)
                self.write(self.REL, apply_header("pub fn cell() {}\n", "pekko"))
                self.assert_fails("notice-lost", part)

    def test_a_part_that_already_named_its_own_asf_only_upstream_file_drops_lightbend(self):
        part, unit = "crates/a/src/thing/part.rs", "crates/a/src/thing/part_test.rs"
        root = apply_header(self.FROM_LIGHTBEND, "pekko")
        for rel, before in ((part, self.FROM_ASF), (unit, self.OWN)):
            self.commit_base(**{self.REL: root, rel: apply_header(before, "pekko")})
            self.write(rel, self.headed(self.FROM_ASF, cli.ID_SCALA))
            self.assert_passes()

    def test_a_reviewed_original_without_evidence_drops_the_notice_of_another_year(self):
        self.commit_base(**{self.REL: self.headed(self.OWN, cli.CELL_SCALA)})
        self.write(self.REL, self.PROJECT + self.OWN)
        self.assert_fails("notice-lost")
        self.register(self.PROJECT + self.OWN)
        self.assert_passes()

    def test_evidence_of_pekko_keeps_the_notice_of_another_year(self):
        cited = f"/// See `{cli.CELL_SCALA}`.\n" + self.OWN
        for name, before, after in (
            ("cited", self.headed(cited, cli.CELL_SCALA), cited),
            ("reworded", self.headed(cited, cli.CELL_SCALA), self.OWN),
            ("netty", self.headed(self.OWN, cli.CELL_SCALA, third_party=self.NETTY), self.OWN),
            ("asf only", self.headed(self.OWN, cli.ID_SCALA), self.OWN),
        ):
            with self.subTest(name):
                self.commit_base(**{self.REL: before})
                self.write(self.REL, self.PROJECT + after)
                self.register(self.PROJECT + after)
                self.assert_fails("notice-lost")
        self.commit_base(
            **{self.REL: self.headed(self.OWN, cli.CELL_SCALA), "crates/a/src.rs": apply_header(self.FROM_LIGHTBEND, "pekko")}
        )
        self.write(self.REL, self.PROJECT + self.OWN)
        self.register(self.PROJECT + self.OWN)
        self.assert_fails("notice-lost")

    def test_removing_the_evidence_of_the_module_root_does_not_free_its_parts(self):
        part, moved = "crates/a/src/thing/part.rs", "crates/a/src/other/part.rs"
        body = "".join(f"pub fn part_{i}(v: u32) -> u32 {{ v.wrapping_add({i}) }}\n" for i in range(40))
        root = self.headed(self.FROM_LIGHTBEND, cli.CELL_SCALA)
        silent = self.headed("pub fn cell() {}\n", cli.CELL_SCALA)
        self.commit_base(**{self.REL: root, part: self.headed(body, cli.CELL_SCALA)})
        self.write(part, self.PROJECT + body)
        self.register(self.PROJECT + body, part)
        self.assert_fails("notice-lost", part)
        self.write(self.REL, silent)
        self.assert_fails("notice-lost", part)
        git(self.repo, "rm", "-qf", self.REL)
        self.assert_fails("notice-lost", part)

        self.write("crates/a/src/other.rs", silent)
        (self.repo / "crates/a/src/other").mkdir()
        git(self.repo, "add", "-A")
        git(self.repo, "mv", part, moved)
        self.register(self.PROJECT + body, moved)
        self.assert_fails("notice-lost", f"{moved}（base では {part}）")

    def test_a_part_of_a_module_that_was_never_ported_is_free(self):
        part = "crates/a/src/thing/part.rs"
        local = apply_header("//! Unlike Pekko, this is local.\n", "pekko")
        self.commit_base(**{self.REL: local, part: self.headed(self.OWN, cli.CELL_SCALA)})
        self.write(part, self.PROJECT + self.OWN)
        self.register(self.PROJECT + self.OWN, part)
        self.assert_passes()

    def test_a_third_party_notice_of_the_module_root_is_no_evidence_by_itself(self):
        part, unit = "crates/a/src/thing/part.rs", "crates/a/src/thing/part_test.rs"
        mention = "//! Unlike `DnsSettings` of Pekko, this is local.\n"
        ported = f"//! Ported from Pekko `{cli.DNS_SCALA}`.\npub fn dns() {{}}\n"
        notice = {"third_party": self.NETTY}
        for root, rel in ((mention, part), (mention, unit), (ported, unit)):
            with self.subTest(root=root, rel=rel):
                self.commit_base(**{self.REL: self.headed(root, cli.DNS_SCALA)})
                self.write(rel, self.headed(self.OWN, cli.CELL_SCALA, **notice))
                self.assert_fails("unproven-notice", rel)
                self.write(rel, self.PROJECT + self.OWN)
                self.register(self.PROJECT + self.OWN, rel)
                self.assert_passes()
                git(self.repo, "rm", "-qf", rel)

    def test_a_new_part_of_a_ported_module_shows_its_third_party_notice(self):
        part = "crates/a/src/thing/part.rs"
        ported = f"//! Ported from Pekko `{cli.DNS_SCALA}`.\npub fn dns() {{}}\n"
        self.commit_base(**{self.REL: self.headed(ported, cli.DNS_SCALA)})
        self.write(part, self.headed(self.OWN, cli.CELL_SCALA, third_party=self.NETTY))
        self.assert_passes()
        self.write(part, self.headed(self.OWN, cli.CELL_SCALA))
        self.assert_fails("notice-missing", part)
        self.write(part, self.PROJECT + self.OWN)
        self.register(self.PROJECT + self.OWN, part)
        self.assert_fails("origin-conflict", part)

    def test_a_ported_part_shows_the_third_party_notice_of_any_module_root(self):
        part = "crates/a/src/thing/part.rs"
        self.commit_base(**{self.REL: self.headed("//! Like `DnsSettings` of Pekko.\n", cli.DNS_SCALA)})
        self.write(part, self.headed(self.FROM_LIGHTBEND, cli.CELL_SCALA))
        self.assert_fails("notice-missing", part)

    def test_a_self_authored_manifest_row_may_become_original(self):
        self.manifest(self.row("自分で書いた", "なし"))
        self.commit_base(**{self.REL: apply_header(self.OWN, "pekko")})
        self.write(self.REL, self.PROJECT + self.OWN)
        self.register(self.PROJECT + self.OWN)
        self.assert_passes()

    def test_evidence_keeps_the_default_notice_whatever_the_manifest_row_says(self):
        cited = "//! Retries like `RetrySpec` of Pekko.\n" + self.OWN
        for rows in ([self.row("自分で書いた", "なし")], []):
            self.manifest(*rows)
            for before, after in (
                (cited, cited),
                (cited, self.OWN),
                (self.OWN, cited),
                (cli.ProvenanceCliTest.GENERIC[0], self.OWN),
                (self.GUESSED, self.OWN),
            ):
                with self.subTest(rows=rows, before=before, after=after):
                    self.commit_base(**{self.REL: apply_header(before, "pekko")})
                    self.write(self.REL, self.PROJECT + after)
                    self.register(self.PROJECT + after)
                    self.assert_fails("notice-lost")

    def test_a_ported_module_root_keeps_the_default_notice_of_a_self_authored_part(self):
        part = "crates/a/src/thing/part.rs"
        self.manifest(self.row("自分で書いた", "なし", rel=part))
        for root in (self.FROM_LIGHTBEND, self.OWN):
            self.commit_base(**{self.REL: apply_header(root, "pekko"), part: apply_header(self.OWN, "pekko")})
            self.write(part, self.PROJECT + self.OWN)
            self.register(self.PROJECT + self.OWN, part)
            self.assert_passes() if root == self.OWN else self.assert_fails("notice-lost", part)

    def test_rewriting_or_deleting_a_pekko_manifest_row_does_not_help(self):
        for kind in ("Mirrors", "Pekko言及", "原典同名"):
            self.manifest(self.row("Pekko 由来", kind))
            self.commit_base(**{self.REL: apply_header(self.OWN, "pekko")})
            self.write(self.REL, self.PROJECT + self.OWN)
            self.register(self.PROJECT + self.OWN)
            for rows in ([self.row("自分で書いた", "なし")], []):
                with self.subTest(kind=kind, rows=rows):
                    self.manifest(*rows)
                    self.assert_fails("notice-lost")

    def test_moving_a_file_with_its_pekko_manifest_row_does_not_help(self):
        new = "crates/a/src/renamed.rs"
        body = "".join(f"pub fn own_{i}(v: u32) -> u32 {{ v.wrapping_add({i}) }}\n" for i in range(40))
        self.manifest(self.row("Pekko 由来", "Pekko言及"))
        self.commit_base(**{self.REL: apply_header(body, "pekko")})
        self.write(self.REL, self.PROJECT + body)
        git(self.repo, "mv", self.REL, new)
        self.manifest()
        self.register(self.PROJECT + body, new)
        self.assert_fails("notice-lost", f"{new}（base では {self.REL}）")

    def assert_lightbend_source_found(self, rel=REL):
        self.assert_fails("notice-lost", rel)
        self.assertIn(f"{cli.CELL_SCALA} is not under the ASF notice alone", self.gate()[1])

    def test_changing_the_ledger_does_not_hide_the_upstream_file_of_the_base(self):
        for before in (self.OWN, self.FROM_ASF):
            self.map_to(cli.CELL_SCALA)
            self.commit_base(**{self.REL: apply_header(before, "pekko")})
            self.write(self.REL, self.headed(self.FROM_ASF, cli.ID_SCALA))
            for source in (cli.CELL_SCALA, None, cli.ID_SCALA):
                with self.subTest(before=before, source=source):
                    self.map_to(source)
                    self.assert_lightbend_source_found()

    def test_changing_the_ledger_of_a_renamed_file_does_not_hide_its_upstream_file(self):
        new = "crates/a/src/renamed.rs"
        body = "".join(f"pub fn own_{i}(v: u32) -> u32 {{ v.wrapping_add({i}) }}\n" for i in range(40))
        self.map_to(cli.CELL_SCALA)
        self.commit_base(**{self.REL: apply_header(body, "pekko")})
        self.write(self.REL, self.headed(self.FROM_ASF + body, cli.ID_SCALA))
        git(self.repo, "mv", self.REL, new)
        self.map_to(cli.ID_SCALA, new)
        self.assert_lightbend_source_found(f"{new}（base では {self.REL}）")

    def test_removing_the_ledger_row_does_not_make_a_port_original(self):
        self.map_to(cli.CELL_SCALA)
        self.commit_base(**{self.REL: self.headed(self.OWN, cli.CELL_SCALA)})
        self.write(self.REL, self.PROJECT + self.OWN)
        self.register(self.PROJECT + self.OWN)
        for source in (cli.CELL_SCALA, None):
            with self.subTest(source=source):
                self.map_to(source)
                self.assert_fails("notice-lost")

    def test_changing_the_manifest_does_not_hide_the_upstream_file_of_the_base(self):
        recorded = [self.row("Pekko 由来", "移植マーカー", f"{source};{cli.ID_SCALA}") for source in (cli.CELL_SCALA, cli.ID_SCALA)]
        self.manifest(recorded[0])
        self.commit_base(**{self.REL: apply_header(self.FROM_ASF, "pekko")})
        self.write(self.REL, self.headed(self.FROM_ASF, cli.ID_SCALA))
        for rows in (recorded[:1], recorded[1:], []):
            with self.subTest(rows=rows):
                self.manifest(*rows)
                self.assert_lightbend_source_found()

    def test_records_of_an_asf_only_upstream_file_let_lightbend_go(self):
        for before in (self.OWN, self.FROM_ASF):
            self.map_to(cli.ID_SCALA)
            self.manifest(self.row("Pekko 由来", "移植マーカー", f"{cli.ID_SCALA};no/such/File.scala"))
            self.commit_base(**{self.REL: apply_header(before, "pekko")})
            self.write(self.REL, self.headed(self.FROM_ASF, cli.ID_SCALA))
            self.assert_passes()
            self.map_to(None)
            self.manifest()
            self.assert_passes()

    def test_a_base_commit_without_records_is_judged_by_its_text(self):
        records = ("ledger/nodes.yaml", o.MANIFEST)
        for rel in records:
            (self.repo / rel).unlink()
        self.commit_base(**{self.REL: apply_header(self.FROM_ASF, "pekko")})
        self.map_to(None)
        self.manifest()
        self.write(self.REL, self.headed(self.FROM_ASF, cli.ID_SCALA))
        self.assert_passes()

    def ported(self, body):
        return apply_header(body, "pekko")

    def test_a_change_may_not_strip_the_evidence_of_a_file_that_keeps_its_lightbend_notice(self):
        cell, generic = "crates/a/src/actor_cell.rs", cli.ProvenanceCliTest.GENERIC[0]
        mention, silent = "// As Pekko does.\n" + self.OWN, "pub fn cell() {}\n"
        for name, rel, before, after in (
            ("citation", self.REL, self.FROM_LIGHTBEND, silent),
            ("citation, equal name", cell, self.FROM_LIGHTBEND, silent),
            ("citation, generic words", self.REL, self.FROM_LIGHTBEND, generic),
            ("mention", self.REL, mention, self.OWN),
            ("generic words", self.REL, generic, self.OWN),
            ("equal type name", self.REL, "pub struct ActorCell;\n", "pub struct LocalCell;\n"),
            ("other upstream file", self.REL, self.FROM_LIGHTBEND, self.FROM_ASF),
            ("other upstream file, equal name", cell, self.OWN, self.FROM_ASF),
        ):
            with self.subTest(name):
                self.commit_base(**{rel: self.ported(before)})
                self.write(rel, self.ported(after))
                self.assert_fails("provenance-lost", rel)
                git(self.repo, "rm", "-qf", rel)

    def test_a_change_of_the_ledger_may_not_strip_the_evidence_of_an_untouched_file(self):
        for source in (None, cli.ID_SCALA):
            with self.subTest(source=source):
                self.map_to(cli.CELL_SCALA)
                self.commit_base(**{self.REL: self.ported(self.OWN)})
                self.map_to(source)
                self.assert_fails("provenance-lost")

    def test_a_change_of_the_manifest_may_not_strip_the_evidence_of_an_untouched_file(self):
        recorded = self.row("Pekko 由来", "移植マーカー", cli.CELL_SCALA)
        for body, rows in (
            (self.OWN, []),
            (self.OWN, [self.row("自分で書いた", "なし")]),
            (self.FROM_ASF, []),
            (self.FROM_ASF, [self.row("Pekko 由来", "移植マーカー", cli.ID_SCALA)]),
        ):
            with self.subTest(body=body, rows=rows):
                self.manifest(recorded)
                self.commit_base(**{self.REL: self.ported(body)})
                self.manifest(*rows)
                self.assert_fails("provenance-lost")

    def test_a_change_of_the_module_root_may_not_strip_the_evidence_of_its_untouched_parts(self):
        part, unit = "crates/a/src/thing/part.rs", "crates/a/src/thing/part_test.rs"
        for name, root in (("marker", "// As Pekko does.\n"), ("source", self.FROM_ASF), ("file", None)):
            with self.subTest(name):
                parts = {rel: self.ported(self.OWN) for rel in (part, unit)}
                self.commit_base(**{self.REL: self.ported(self.FROM_LIGHTBEND), **parts})
                if root is None:
                    git(self.repo, "rm", "-qf", self.REL)
                else:
                    self.write(self.REL, self.ported(root))
                self.assert_fails("provenance-lost", part)
                self.assertNotIn(unit, self.gate()[1])

    def test_a_change_of_the_ledger_row_of_the_module_root_may_not_strip_its_parts(self):
        part = "crates/a/src/thing/part.rs"
        self.map_to(cli.CELL_SCALA)
        root = self.ported("//! Ported from Pekko.\n" + self.OWN)
        self.commit_base(**{self.REL: root, part: self.ported(self.OWN)})
        self.map_to(None)
        self.assert_fails("provenance-lost", part)

    def test_a_move_may_not_strip_the_evidence_of_the_old_name(self):
        old, new = "crates/a/src/actor_cell.rs", "crates/a/src/renamed.rs"
        self.commit_base(**{old: self.ported(self.OWN)})
        git(self.repo, "mv", old, new)
        self.assert_fails("provenance-lost", f"{new}（base では {old}）")

    def test_provenance_that_only_changes_its_form_stays(self):
        reworded = f"//! Ported from Pekko `{cli.CELL_SCALA}`, without mailboxes.\npub fn cell2() {{}}\n"
        fqcn = "//! Mirrors `org.apache.pekko.actor.ActorCell`.\npub fn cell() {}\n"
        for after in (reworded, fqcn, self.FROM_LIGHTBEND + "pub fn more() {}\n"):
            with self.subTest(after):
                self.commit_base(**{self.REL: self.ported(self.FROM_LIGHTBEND)})
                self.write(self.REL, self.ported(after))
                self.assert_passes()
        self.write(self.REL, self.ported("pub fn cell() {}\n"))
        self.map_to(cli.CELL_SCALA)
        self.assert_passes()
        self.commit_base()
        self.write(self.REL, self.ported(self.FROM_LIGHTBEND))
        self.map_to(None)
        self.assert_passes()

    def test_a_file_without_a_lightbend_notice_may_lose_its_citation(self):
        for before in (self.headed(self.FROM_ASF, cli.ID_SCALA), self.PROJECT + self.FROM_LIGHTBEND):
            self.commit_base(**{self.REL: before})
            header = before[: before.index("//! ")]
            self.write(self.REL, header + self.OWN)
            self.assert_passes()

    def test_the_records_of_a_deleted_file_may_go(self):
        self.map_to(cli.CELL_SCALA)
        self.manifest(self.row("Pekko 由来", "移植マーカー", cli.CELL_SCALA))
        self.commit_base(**{self.REL: self.ported(self.FROM_LIGHTBEND)})
        git(self.repo, "rm", "-qf", self.REL)
        self.map_to(None)
        self.manifest()
        self.assert_passes()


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
        index = PekkoIndex(frozenset([self.source]), {}, {"ExampleHelper": [self.source]}, {},
                           {self.source: ["Example Authors"]})
        empty_ledger(self.repo)
        with patch("origin_pekko.open_pekko", return_value=nullcontext(index)):
            return o.third_party_errors(self.repo, [self.rel], Provenance(self.repo, self.repo))

    def test_direct_notice_conflicts_with_spdx_only(self):
        self.child.write_text(self.header + self.declaration)
        self.assertEqual(self.errors(), [f"origin-conflict {self.rel}: original-apache requires {self.notice}"])

    def test_inherited_notice_conflicts_with_spdx_only(self):
        self.child.write_text(self.header + "fn replay() {}\n")
        self.assertEqual(self.errors(), [])
        ported = f"//! Ported from Pekko `{self.source}`.\n" + self.declaration
        self.child.parent.with_suffix(".rs").write_text(apply_header(ported, "pekko"))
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
        self.assertEqual(lost_notice_errors(self.repo, self.base), [])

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
        errors = lost_notice_errors(self.repo, self.base)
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
        errors_dropped = lost_notice_errors(self.repo, base)
        self.assertEqual(len(errors_dropped), 1, errors_dropped)
        self.assertIn("notice-lost crates/actor/bundle/src/x.rs（base では crates/fraktor-actor/src/x.rs）", errors_dropped[0])

        # Case 2: manifest row of x.rs kept with path rewritten.
        self.write_rows(
            ("crates/actor/bundle/src/a.rs", "Pekko 由来"),
            ("crates/actor/bundle/src/x.rs", "Pekko 由来"),
            ("crates/actor/kernel/src/k.rs", "Pekko 由来"),
        )
        errors_kept = lost_notice_errors(self.repo, base)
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

        errors = lost_notice_errors(self.repo, base)
        self.assertEqual(len(errors), 1, errors)
        self.assertIn("notice-lost crates/actor/bundle/src/x.rs（base では crates/fraktor-actor/src/x.rs）", errors[0])


if __name__ == "__main__":
    unittest.main()
