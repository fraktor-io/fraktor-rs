"""#206 license_headers.py の CLI・Fail-first 原子性・外部ヘッダー・L3/L7 の結合テスト。"""

import hashlib
import io
import subprocess
import sys
import tempfile
import unittest
from contextlib import redirect_stderr, redirect_stdout
from pathlib import Path
from unittest.mock import patch

sys.path.insert(0, str(Path(__file__).resolve().parent))

import header_core as core  # noqa: E402
import license_headers as lh  # noqa: E402
import notice_render as nr  # noqa: E402
import origin_decisions as od  # noqa: E402
import origin_pekko as op  # noqa: E402
from original_apache import FIELDS, PROJECT_HEADER  # noqa: E402

ASF_AKKA = (
    "/*\n * Licensed to the Apache Software Foundation (ASF) under one or more\n"
    " * license agreements; and to You under the Apache License, version 2.0:\n *\n"
    " *   https://www.apache.org/licenses/LICENSE-2.0\n *\n"
    " * This file is part of the Apache Pekko project, which was derived from Akka.\n */\n\n"
    "/*\n * Copyright (C) 2018-2022 Lightbend Inc. <https://www.lightbend.com>\n */\n"
)
NETTY_BLOCK = (
    "\n/*\n * Copyright 2017 The Netty Project\n *\n"
    " * The Netty Project licenses this file to you under the Apache License,\n"
    ' * version 2.0 (the "License"); you may not use this file except in compliance\n'
    " * with the License.\n */\n"
)
ASF_STD = (
    "/*\n * Licensed to the Apache Software Foundation (ASF) under one or more\n"
    " * contributor license agreements. See the NOTICE file distributed with\n"
    " * this work for additional information regarding copyright ownership.\n */\n"
)
DNS_SCALA = "actor/src/main/scala/org/apache/pekko/io/dns/DnsSettings.scala"
ID_SCALA = "actor/src/main/scala/org/apache/pekko/io/dns/IdGenerator.scala"
CELL_SCALA = "actor/src/main/scala/org/apache/pekko/actor/ActorCell.scala"
TSV_COLS = [
    "path",
    "判定",
    "根拠の種類",
    "根拠の中身",
    "要確認",
    "要確認の理由",
    "走査範囲",
    "付けるSPDX",
    "決定の出典",
    "原典ファイル",
    "第三者の表示",
    "表示のハッシュ",
]


def git(cwd, *args):
    return subprocess.run(["git", "-C", str(cwd), *args], check=True, capture_output=True, text=True).stdout.strip()


def init_git(path):
    git(path, "init", "-q")
    git(path, "config", "user.email", "test@example.com")
    git(path, "config", "user.name", "Test")
    git(path, "config", "commit.gpgsign", "false")


def run_cli(*args):
    out, err = io.StringIO(), io.StringIO()
    with redirect_stdout(out), redirect_stderr(err):
        rc = lh.main(list(args))
    return rc, out.getvalue(), err.getvalue()


def make_fake_pekko(root):
    pekko = root / "fake-pekko"
    pekko.mkdir()
    init_git(pekko)
    files = {
        DNS_SCALA: ASF_AKKA + NETTY_BLOCK + "package org.apache.pekko.io.dns\n",
        ID_SCALA: ASF_STD + "package org.apache.pekko.io.dns\nclass IdGenerator\n",
        CELL_SCALA: ASF_AKKA + "package org.apache.pekko.actor\nclass ActorCell\n",
    }
    for rel, content in files.items():
        target = pekko / rel
        target.parent.mkdir(parents=True, exist_ok=True)
        target.write_text(content, encoding="utf-8")
    git(pekko, "add", ".")
    git(pekko, "commit", "-q", "-m", "init")
    return pekko, git(pekko, "rev-parse", "HEAD")


def write_tsv(path, header, rows):
    lines = ["\t".join(header)] + ["\t".join(row) for row in rows]
    path.parent.mkdir(parents=True, exist_ok=True)
    path.write_text("\n".join(lines) + "\n", encoding="utf-8")


def pin_pekko(test, commit):
    """Read `commit` of the fake upstream wherever the tools read the pinned one."""
    for module in (nr, op):
        patcher = patch.object(module, "PEKKO_COMMIT", commit)
        patcher.start()
        test.addCleanup(patcher.stop)


def notice_of(pekko, *sources, third_party=()):
    reader = nr.PekkoGitReader(pekko)
    return nr.render_pekko_notice_lines(sources, third_party, reader.read_source, reader.third_party_blocks)


class CliWorkflowTest(unittest.TestCase):
    def setUp(self):
        self.tmp = tempfile.TemporaryDirectory()
        self.base = Path(self.tmp.name)
        self.repo = self.base / "repo"
        self.repo.mkdir()
        init_git(self.repo)
        self.pekko, self.pekko_commit = make_fake_pekko(self.base)
        self._orig_commit = nr.PEKKO_COMMIT
        nr.PEKKO_COMMIT = self.pekko_commit

    def tearDown(self):
        nr.PEKKO_COMMIT = self._orig_commit
        self.tmp.cleanup()

    def add_file(self, rel, content):
        target = self.repo / rel
        target.parent.mkdir(parents=True, exist_ok=True)
        if isinstance(content, bytes):
            target.write_bytes(content)
        else:
            target.write_text(content, encoding="utf-8")
        git(self.repo, "add", rel)
        return target

    def test_original_apache_requires_matching_evidence(self):
        self.add_file("docs/design/issue-206-origin-decisions.tsv", "\t".join(od.DECISION_HEADER) + "\n")
        rel = "crates/demo/src/replay.rs"
        body = "fn replay() {}\n"
        headed = "// SPDX-License-Identifier: Apache-2.0\n\n" + body
        target = self.add_file(rel, headed)
        root = ("--root", str(self.repo))
        apply = (*root, "--apply", "--kind", "original-apache", rel)
        self.assertEqual(run_cli(*root, "--check")[0], 1)
        manifest = "docs/design/issue-206-file-origin.tsv"
        self.add_file(manifest, "\t".join(TSV_COLS) + "\n")
        verify = (*root, "--check", "--manifest", manifest)
        self.assertEqual(run_cli(*verify)[0], 1)
        digest = hashlib.sha256(headed.encode()).hexdigest()
        fields = [
            rel,
            digest,
            "a" * 40,
            nr.PEKKO_COMMIT,
            "Original replay of local traces.",
            "No matching upstream test.",
            "none",
        ]
        ledger = self.add_file(
            "docs/design/original-apache.tsv", "path\tsha256\tintroduced\tupstream\thistory\tcomparison\tthird_party\n"
        )
        header = ledger.read_text()
        row = "\t".join(fields) + "\n"
        for bad in [
            header,
            header + row * 2,
            row,
            *(header + row.replace(field, "") for field in fields),
            header + row.replace(digest, "c" * 64),
            header + row.replace("none", "ASF"),
            header + row.replace(nr.PEKKO_COMMIT, "f" * 40),
            header + row.replace(fields[4], "unknown"),
        ]:
            ledger.write_text(bad)
            with self.subTest(bad=bad):
                self.assertEqual(run_cli(*root, "--check")[0], 1)
                self.assertEqual(run_cli(*apply)[0], 1)
                self.assertEqual(target.read_text(), headed)
        ledger.write_text(header + row)
        for name in [manifest, "docs/design/issue-206-origin-decisions.tsv"]:
            path = self.repo / name
            saved = path.read_text()
            path.unlink()
            self.assertEqual(run_cli(*root, "--check")[0], 1)
            self.assertEqual(run_cli(*apply)[0], 1)
            path.write_text(saved)
        target.write_text(body)
        self.assertEqual(run_cli(*apply)[0], 0)
        self.assertEqual(run_cli(*apply)[0], 0)
        self.assertEqual(target.read_text(), headed)
        self.assertEqual(run_cli(*root, "--check")[0], 0)
        self.assertEqual(run_cli(*verify)[0], 0)
        target.write_text(headed + "fn more() {}\n")
        self.assertEqual(run_cli(*verify)[0], 1)
        target.write_text(headed)
        self.assertIn("original-apache " + rel, run_cli(*root, "--list")[1])
        for extra in [
            "// Copyright 2020 Someone\n",
            "// Licensed to the Apache Software Foundation\n",
            "// SPDX-License-Identifier: Apache-2.0\n",
            "/// Mirrors \x60org.apache.pekko.Foo\x60.\n",
        ]:
            modified = headed + extra
            target.write_text(modified)
            ledger.write_text(header + row.replace(digest, hashlib.sha256(modified.encode()).hexdigest()))
            self.assertEqual(run_cli(*root, "--check")[0], 1)
            self.assertEqual(run_cli(*apply)[0], 1)
            self.assertEqual(target.read_text(), modified)

    def register_original(self, rel, headed):
        self.add_file("docs/design/issue-206-origin-decisions.tsv", "\t".join(od.DECISION_HEADER) + "\n")
        self.add_file("docs/design/issue-206-file-origin.tsv", "\t".join(TSV_COLS) + "\n")
        digest = hashlib.sha256(headed.encode()).hexdigest()
        self.add_file(
            "docs/design/original-apache.tsv",
            "path\tsha256\tintroduced\tupstream\thistory\tcomparison\tthird_party\n"
            f"{rel}\t{digest}\t{'a' * 40}\t{nr.PEKKO_COMMIT}\tLocal effector.\tNo upstream effector.\tnone\n",
        )

    def test_project_header_names_the_holders_of_the_root_notice(self):
        notice = (Path(__file__).resolve().parents[2] / "NOTICE").read_text(encoding="utf-8").splitlines()
        holders = [line.removeprefix("// ") for line in PROJECT_HEADER if line.startswith("// Copyright")]
        self.assertEqual(holders, notice[1:3])

    def test_project_header_is_applied_checked_and_removed(self):
        rel = "crates/demo/src/effector.rs"
        body = "//! Effector\nfn effector() {}\n"
        headed = "\n".join(PROJECT_HEADER) + "\n\n" + body
        target = self.add_file(rel, body)
        self.register_original(rel, headed)
        root = ("--root", str(self.repo))
        verify = (*root, "--check", "--manifest", "docs/design/issue-206-file-origin.tsv")
        self.assertEqual(run_cli(*verify)[0], 1)
        for _ in range(2):
            self.assertEqual(run_cli(*root, "--apply", "--kind", "original-apache", rel)[0], 0)
            self.assertEqual(target.read_text(), headed)
        rc, out, _ = run_cli(*verify)
        self.assertEqual(rc, 0, out)
        self.assertIn("original-apache: 1", out)
        self.assertEqual(run_cli(*root, "--remove")[0], 0)
        self.assertEqual(target.read_text(), body)

    def test_project_header_without_evidence_fails(self):
        rel = "crates/demo/src/effector.rs"
        self.add_file(rel, "\n".join(PROJECT_HEADER) + "\n\nfn effector() {}\n")
        rc, out, _ = run_cli("--root", str(self.repo), "--check")
        self.assertEqual(rc, 1)
        self.assertIn("unrecognized-header " + rel, out)

    def test_a_changed_or_missing_project_header_fails(self):
        rel = "crates/demo/src/effector.rs"
        body = "fn effector() {}\n"
        headed = "\n".join(PROJECT_HEADER) + "\n\n" + body
        target = self.add_file(rel, headed)
        self.register_original(rel, headed)
        for bad, code in [
            (body, "missing-spdx"),
            ("// SPDX-License-Identifier: Apache-2.0\n\n" + body, "evidence-mismatch"),
            (headed.replace("IDEO PLUS LLC", "Someone Else"), "origin-conflict"),
            (headed.replace("// Copyright 2024-2026 IDEO PLUS LLC\n", ""), "origin-conflict"),
        ]:
            with self.subTest(bad=bad):
                target.write_text(bad)
                rc, out, _ = run_cli("--root", str(self.repo), "--check")
                self.assertEqual(rc, 1)
                self.assertIn(f"{code} {rel}", out)

    def test_a_pekko_header_on_an_original_file_fails(self):
        rel = "crates/demo/src/effector.rs"
        body = "fn effector() {}\n"
        root = ("--root", str(self.repo))
        for header in [PROJECT_HEADER, PROJECT_HEADER[:1]]:
            headed = "\n".join(header) + "\n\n" + body
            target = self.add_file(rel, headed)
            self.register_original(rel, headed)
            restamped = core.apply_header(body, "pekko")
            stacked = "\n".join(core.build_pekko_header_lines()) + "\n\n" + headed
            appended = headed + "// Copyright (C) 2009-2022 Lightbend Inc. <https://www.lightbend.com>\n"
            for bad in [restamped, stacked, appended]:
                with self.subTest(header=len(header), bad=bad):
                    target.write_text(bad)
                    rc, out, _ = run_cli(*root, "--check")
                    self.assertEqual(rc, 1)
                    self.assertIn("origin-conflict " + rel, out)
                    # Even a digest of the bad bytes does not make them original.
                    self.register_original(rel, bad)
                    self.assertIn("origin-conflict " + rel, run_cli(*root, "--check")[1])
                    self.register_original(rel, headed)

    def test_the_tool_never_stamps_pekko_on_an_original_file(self):
        rel = "crates/demo/src/effector.rs"
        body = "fn effector() {}\n"
        headed = "\n".join(PROJECT_HEADER) + "\n\n" + body
        target = self.add_file(rel, headed)
        self.register_original(rel, headed)
        for text in [headed, body]:
            target.write_text(text)
            rc, _, err = run_cli("--root", str(self.repo), "--apply", "--kind", "pekko", rel)
            self.assertEqual(rc, 1)
            self.assertIn("origin-conflict", err)
            self.assertEqual(target.read_text(), text)

    def test_a_bulk_apply_never_stamps_pekko_on_an_original_file(self):
        rel = "crates/demo/src/effector.rs"
        body = "fn effector() {}\n"
        headed = "\n".join(PROJECT_HEADER) + "\n\n" + body
        target = self.add_file(rel, headed)
        self.register_original(rel, headed)
        for text in [headed, body]:
            target.write_text(text)
            run_cli("--root", str(self.repo), "--apply", "--manifest", "docs/design/issue-206-file-origin.tsv")
            self.assertIn(target.read_text(), (text, headed))

    def test_original_apache_preserves_existing_attribution(self):
        self.setup_standard_repo()
        rel = "crates/demo/src/dns.rs"
        target = self.repo / rel
        text = core.apply_header(target.read_text(), "pekko")
        target.write_text(text)
        rc, _, _ = run_cli("--root", str(self.repo), "--apply", "--kind", "original-apache", rel)
        self.assertEqual(rc, 1)
        self.assertEqual(target.read_text(), text)

    def test_remove_reviewed_original_apache_atomically(self):
        self.add_file("docs/design/issue-206-origin-decisions.tsv", "\t".join(od.DECISION_HEADER) + "\n")
        self.add_file("docs/design/issue-206-file-origin.tsv", "\t".join(TSV_COLS) + "\n")
        rel = "crates/demo/src/replay.rs"
        prefix = "\ufeff#!/bin/example\r\n"
        body = "//! Replay\r\nfn replay() {}\r\n"
        headed = prefix + "// SPDX-License-Identifier: Apache-2.0\r\n\r\n" + body
        target = self.add_file(rel, headed.encode())
        other = self.add_file("crates/demo/src/a.rs", core.apply_header("fn a() {}\n", "pekko"))
        before = other.read_bytes()
        args = ("--root", str(self.repo), "--remove", "--list")
        self.assertEqual(run_cli(*args)[0], 1)
        digest = hashlib.sha256(headed.encode()).hexdigest()
        ledger = self.add_file(
            "docs/design/original-apache.tsv",
            "path\tsha256\tintroduced\tupstream\thistory\tcomparison\tthird_party\n"
            f"{rel}\t{digest}\t{'a' * 40}\t{nr.PEKKO_COMMIT}\tLocal replay.\tNo upstream test.\tnone\n",
        )
        for bad in [headed + "fn changed() {}\n", headed + "// Copyright Someone\n"]:
            target.write_bytes(bad.encode())
            self.assertEqual(run_cli(*args)[0], 1)
            self.assertEqual(target.read_bytes(), bad.encode())
            self.assertEqual(other.read_bytes(), before)
        target.write_bytes(headed.encode())
        proof = ledger.read_bytes()
        rc, out, err = run_cli(*args)
        self.assertEqual(rc, 0, out + err)
        self.assertIn("removed: 2", out)
        self.assertIn("missing " + rel, out)
        self.assertEqual(target.read_bytes(), (prefix + body).encode())
        self.assertEqual(other.read_text(), "fn a() {}\n")
        self.assertEqual(ledger.read_bytes(), proof)
        self.assertEqual(run_cli(*args)[0], 0)
        self.assertEqual(run_cli("--root", str(self.repo), "--apply", "--kind", "original-apache", rel)[0], 0)
        self.assertEqual(target.read_bytes(), headed.encode())
        target.write_bytes(before)
        self.assertEqual(run_cli(*args)[0], 1)
        self.assertEqual(target.read_bytes(), before)

    def setup_standard_repo(self):
        self.add_file("crates/demo/src/dns.rs", "/// Mirrors `org.apache.pekko.io.dns.DnsSettings`.\nfn d() {}\n")
        self.add_file("crates/demo/src/id.rs", "//! Id generator\nfn id() {}\n")
        self.add_file("crates/demo/src/own.rs", "pub fn own() {}\n")
        self.add_file("crates/demo/src/pekko/sub.rs", "// inside crates/**/pekko/\nfn p() {}\n")
        self.add_file(
            "docs/design/issue-206-origin-decisions.tsv",
            "\t".join(od.DECISION_HEADER) + "\n@要確認\tApache-2.0\tオーナー\t2026-11-26\t決定 2\n",
        )
        reader = nr.PekkoGitReader(self.pekko)
        h_dns = core.notice_hash(
            nr.render_pekko_notice_lines(
                [DNS_SCALA],
                ["Copyright 2017 The Netty Project（DnsSettings.scala）"],
                reader.read_source,
                reader.third_party_blocks,
            )
        )
        h_id = core.notice_hash(
            nr.render_pekko_notice_lines([ID_SCALA], (), reader.read_source, reader.third_party_blocks)
        )
        h_def = core.notice_hash(core.DEFAULT_PEKKO_NOTICE_LINES)
        src_batch = "issue-206-origin-decisions.tsv:2（オーナー 2026-11-26）"
        write_tsv(
            self.repo / "docs/design/issue-206-file-origin.tsv",
            TSV_COLS,
            [
                [
                    "crates/demo/src/dns.rs",
                    "Pekko 由来",
                    "Mirrors",
                    "m",
                    "",
                    "",
                    "crates",
                    "Apache-2.0",
                    "判定",
                    DNS_SCALA,
                    "Copyright 2017 The Netty Project（DnsSettings.scala）",
                    h_dns,
                ],
                [
                    "crates/demo/src/id.rs",
                    "Pekko 由来",
                    "原典同名",
                    "id",
                    "要確認",
                    "r",
                    "crates",
                    "Apache-2.0",
                    src_batch,
                    ID_SCALA,
                    "",
                    h_id,
                ],
                ["crates/demo/src/own.rs", "自分で書いた", "なし", "", "", "", "crates", "保留", "", "", "", ""],
                [
                    "crates/demo/src/pekko/sub.rs",
                    "Pekko 由来",
                    "Pekko言及",
                    "p",
                    "要確認",
                    "r",
                    "crates",
                    "Apache-2.0",
                    src_batch,
                    "",
                    "",
                    h_def,
                ],
            ],
        )
        git(self.repo, "add", "docs/design/issue-206-file-origin.tsv")

    def test_apply_manifest_list_post_write_idempotent_remove_and_l7(self):
        self.setup_standard_repo()
        # L7: 未追跡ファイルは走査されない。
        untracked = self.repo / "crates/demo/src/untracked.rs"
        untracked.write_text("fn u() {}\n", encoding="utf-8")

        rc, out, err = run_cli(
            "--root",
            str(self.repo),
            "--pekko",
            str(self.pekko),
            "--apply",
            "--manifest",
            "docs/design/issue-206-file-origin.tsv",
            "--list",
        )
        self.assertEqual(rc, 0, err)
        self.assertIn("added: 3  already headed: 0  held: 1", out)
        # --list は書き込んだ後の状態を出す（CodeRabbit 指摘の修正）。
        self.assertIn("apache crates/demo/src/dns.rs", out)
        self.assertIn("apache crates/demo/src/pekko/sub.rs", out)
        self.assertIn("held crates/demo/src/own.rs", out)
        # 保留と未追跡は 1 バイトも変わらない（I7, L7）。
        self.assertEqual((self.repo / "crates/demo/src/own.rs").read_text(encoding="utf-8"), "pub fn own() {}\n")
        self.assertEqual(untracked.read_text(encoding="utf-8"), "fn u() {}\n")
        # 原典の表示（Netty と ASF 標準形）が写っている。
        self.assertIn(
            "Copyright 2017 The Netty Project", (self.repo / "crates/demo/src/dns.rs").read_text(encoding="utf-8")
        )
        id_text = (self.repo / "crates/demo/src/id.rs").read_text(encoding="utf-8")
        self.assertIn("contributor license agreements", id_text)
        self.assertNotIn("Lightbend", id_text)

        # 2 回目の --apply は冪等（added: 0）。
        rc2, out2, _ = run_cli(
            "--root",
            str(self.repo),
            "--pekko",
            str(self.pekko),
            "--apply",
            "--manifest",
            "docs/design/issue-206-file-origin.tsv",
        )
        self.assertEqual(rc2, 0)
        self.assertIn("added: 0  already headed: 3  held: 1", out2)

        # --check --manifest は合格（held: 1, errors: 0）。
        rc3, out3, _ = run_cli(
            "--root", str(self.repo), "--check", "--manifest", "docs/design/issue-206-file-origin.tsv"
        )
        self.assertEqual(rc3, 0, out3)
        self.assertIn("apache: 3", out3)
        self.assertIn("held: 1", out3)
        self.assertIn("errors: 0", out3)

        # F4: マーカーを書き換えても --remove で全件除去され、--list は除去後の missing を出す。
        dns_path = self.repo / "crates/demo/src/dns.rs"
        dns_path.write_text(dns_path.read_text(encoding="utf-8").replace("Mirrors", "Notes"), encoding="utf-8")
        rc4, out4, _ = run_cli("--root", str(self.repo), "--remove", "--list")
        self.assertEqual(rc4, 0)
        self.assertIn("removed: 3  without header: 1", out4)
        self.assertIn("missing crates/demo/src/dns.rs", out4)

    def test_apply_manifest_keeps_a_header_the_manifest_inherited(self):
        """原典ファイルが空でハッシュだけある行（今のヘッダーを引き継いだ行、#1220）は、描き直さずに残す。"""
        self.setup_standard_repo()
        manifest = "docs/design/issue-206-file-origin.tsv"
        rc, _, err = run_cli("--root", str(self.repo), "--pekko", str(self.pekko), "--apply", "--manifest", manifest)
        self.assertEqual(rc, 0, err)
        dns = self.repo / "crates/demo/src/dns.rs"
        headed = dns.read_text(encoding="utf-8")
        tsv = self.repo / manifest
        original = tsv.read_text(encoding="utf-8")
        inherited = original.replace(
            f"\t{DNS_SCALA}\tCopyright 2017 The Netty Project（DnsSettings.scala）\t", "\t\t\t"
        )
        self.assertNotEqual(inherited, original)
        tsv.write_text(inherited, encoding="utf-8")
        rc, out, err = run_cli("--root", str(self.repo), "--pekko", str(self.pekko), "--apply", "--manifest", manifest)
        self.assertEqual(rc, 0, err)
        self.assertIn("added: 0", out)
        self.assertEqual(dns.read_text(encoding="utf-8"), headed)

        h_dns = core.header_notice_hash(headed)
        tsv.write_text(inherited.replace(h_dns, "0" * 64), encoding="utf-8")
        rc, out, err = run_cli("--root", str(self.repo), "--pekko", str(self.pekko), "--apply", "--manifest", manifest)
        self.assertEqual(rc, 1)
        self.assertIn("notice-hash-mismatch crates/demo/src/dns.rs", out + err)
        self.assertEqual(dns.read_text(encoding="utf-8"), headed)

        tsv.write_text(inherited, encoding="utf-8")
        dns.write_text(headed + "// SPDX-License-Identifier: MIT\n", encoding="utf-8")
        rc, out, err = run_cli("--root", str(self.repo), "--pekko", str(self.pekko), "--apply", "--manifest", manifest)
        self.assertEqual(rc, 1)
        self.assertIn("duplicate-spdx crates/demo/src/dns.rs", out + err)

    def test_apply_kind_l3_rejections_and_external_header_m3(self):
        self.setup_standard_repo()
        # L3: 決定行なしで --kind original は拒否。
        rc, _, err = run_cli("--root", str(self.repo), "--apply", "--kind", "original", "crates/demo/src/own.rs")
        self.assertEqual(rc, 1)
        self.assertIn("mit-without-decision", err)
        self.assertEqual((self.repo / "crates/demo/src/own.rs").read_text(encoding="utf-8"), "pub fn own() {}\n")

        # 決定行があれば --kind original が通る（ただし C3 マーカーがあるファイルは拒否）。
        dec = self.repo / "docs/design/issue-206-origin-decisions.tsv"
        dec.write_text(
            dec.read_text(encoding="utf-8")
            + "crates/demo/src/own.rs\tMIT OR Apache-2.0\tオーナー\t2026-12-01\t照合済み\n"
            + "crates/demo/src/id.rs\tApache-2.0 AND Unlicense\tオーナー\t2026-12-01\tM3\n",
            encoding="utf-8",
        )
        rc2, out2, err2 = run_cli(
            "--root", str(self.repo), "--apply", "--kind", "original", "--year", "2026", "crates/demo/src/own.rs"
        )
        self.assertEqual(rc2, 0, err2)
        self.assertIn("added: 1", out2)
        self.assertIn(
            "SPDX-License-Identifier: MIT OR Apache-2.0",
            (self.repo / "crates/demo/src/own.rs").read_text(encoding="utf-8"),
        )

        # M3: 外部ヘッダーは --remove で消さずに SKIP external を出す。
        id_path = self.repo / "crates/demo/src/id.rs"
        id_path.write_text(
            core.apply_header("fn id() {}\n", "external", spdx="Apache-2.0 AND Unlicense"), encoding="utf-8"
        )
        rc3, out3, _ = run_cli("--root", str(self.repo), "--remove")
        self.assertEqual(rc3, 0, out3)
        self.assertIn("SKIP external crates/demo/src/id.rs", out3)
        self.assertIn("SPDX-License-Identifier: Apache-2.0 AND Unlicense", id_path.read_text(encoding="utf-8"))

    def test_i6_fail_first_atomicity_on_non_utf8_and_unrecognized(self):
        self.setup_standard_repo()
        # 非 UTF-8 ファイルがあると --apply --manifest は 1 件も書き込まず終了コード 1。
        bad = self.repo / "crates/demo/src/id.rs"
        bad.write_bytes(b"\xff\xfeinvalid")
        rc, _, err = run_cli(
            "--root",
            str(self.repo),
            "--pekko",
            str(self.pekko),
            "--apply",
            "--manifest",
            "docs/design/issue-206-file-origin.tsv",
        )
        self.assertEqual(rc, 1)
        self.assertIn("invalid-utf8", err)
        self.assertNotIn("SPDX-License-Identifier", (self.repo / "crates/demo/src/dns.rs").read_text(encoding="utf-8"))

        # --check もトレースバックなしで invalid-utf8 を返す（C4）。
        rc_chk, out_chk, _ = run_cli("--root", str(self.repo), "--check")
        self.assertEqual(rc_chk, 1)
        self.assertIn("invalid-utf8", out_chk)

        # --remove も未知 SPDX ブロックがあれば 1 件も消さずに終了コード 1（I6）。
        bad.write_text("// SPDX-License-Identifier: Apache-2.0\n// broken\n\nfn id() {}\n", encoding="utf-8")
        dns_path = self.repo / "crates/demo/src/dns.rs"
        headed_dns = core.apply_header("fn d() {}\n", "pekko")
        dns_path.write_text(headed_dns, encoding="utf-8")
        rc_rm, out_rm, _ = run_cli("--root", str(self.repo), "--remove")
        self.assertEqual(rc_rm, 1)
        self.assertIn("unrecognized-header", out_rm)
        self.assertEqual(dns_path.read_text(encoding="utf-8"), headed_dns)


class ProvenanceCliTest(unittest.TestCase):
    """#4168: no Lightbend line without evidence, and the two ways to lose a wrong one."""

    REL = "crates/demo/src/thing.rs"
    OWN = "pub fn own() {}\n"
    PROJECT = "\n".join(PROJECT_HEADER) + "\n\n"
    FROM_ASF = f"//! Ported from Pekko `{ID_SCALA}`.\npub fn id() {{}}\n"
    FROM_LIGHTBEND = f"//! Ported from Pekko `{CELL_SCALA}`.\npub fn cell() {{}}\n"
    # Only the equal type name leads to the ASF-only upstream file.
    GUESSED = "/// Unlike `IdGenerator.nextId`, this is local.\npub fn own() {}\n"
    # Words of a port that do not say what was ported.
    GENERIC = (
        "//! Keeps the upstream behavior.\npub fn own() {}\n",
        "//! Follows the original implementation.\npub fn own() {}\n",
        "//! Mirrors `Registry`.\npub fn own() {}\n",
        "//! Ported from the old tool.\npub fn own() {}\n",
        "//! The method corresponding to `next`.\npub fn own() {}\n",
        GUESSED,
    )

    def setUp(self):
        self.tmp = tempfile.TemporaryDirectory()
        self.addCleanup(self.tmp.cleanup)
        base = Path(self.tmp.name)
        self.repo = base / "repo"
        self.repo.mkdir()
        init_git(self.repo)
        self.pekko, commit = make_fake_pekko(base)
        pin_pekko(self, commit)
        self.write("ledger/nodes.yaml", "nodes: []\n")
        self.write("docs/design/issue-206-origin-decisions.tsv", "\t".join(od.DECISION_HEADER) + "\n")
        self.manifest()

    def write(self, rel, text):
        target = self.repo / rel
        target.parent.mkdir(parents=True, exist_ok=True)
        target.write_text(text, encoding="utf-8")
        git(self.repo, "add", rel)
        return target

    def manifest(self, *rows):
        write_tsv(self.repo / "docs/design/issue-206-file-origin.tsv", TSV_COLS, rows)

    def register(self, text, rel=REL):
        digest = hashlib.sha256(text.encode()).hexdigest()
        row = (rel, digest, "a" * 40, nr.PEKKO_COMMIT, "Local code.", "No upstream counterpart.", "none")
        write_tsv(self.repo / "docs/design/original-apache.tsv", FIELDS, [row])

    def apply(self, *args):
        return run_cli("--root", str(self.repo), "--pekko", str(self.pekko), "--apply", *args)

    def check(self):
        return run_cli("--root", str(self.repo), "--check", "--manifest", "docs/design/issue-206-file-origin.tsv")

    def headed(self, body, *sources, third_party=()):
        return core.apply_header(body, "pekko", notice_lines=notice_of(self.pekko, *sources, third_party=third_party))

    def assert_refused(self, result, code, target, text):
        self.assertEqual(result[0], 1, result)
        self.assertIn(f"{code} {self.REL}", result[2])
        self.assertEqual(target.read_text(encoding="utf-8"), text)

    def test_a_file_without_evidence_gets_no_default_notice(self):
        target = self.write(self.REL, self.OWN)
        result = self.apply("--kind", "pekko", self.REL)
        self.assert_refused(result, "origin-unproven", target, self.OWN)
        self.assertIn("original-apache", result[2])
        self.assertNotIn("Lightbend", target.read_text(encoding="utf-8"))

    def test_words_that_do_not_name_pekko_get_no_default_notice(self):
        for body in self.GENERIC:
            with self.subTest(body):
                target = self.write(self.REL, body)
                self.assert_refused(self.apply("--kind", "pekko", self.REL), "origin-unproven", target, body)

    def test_evidence_in_the_file_or_its_ported_module_still_gets_the_notice(self):
        self.write("crates/demo/src/thing.rs", self.FROM_LIGHTBEND)
        self.write("crates/demo/src/thing/part.rs", self.OWN)
        rc, _, err = self.apply("--kind", "pekko", self.REL, "crates/demo/src/thing/part.rs")
        self.assertEqual(rc, 0, err)
        for rel in (self.REL, "crates/demo/src/thing/part.rs"):
            self.assertIn("Lightbend", (self.repo / rel).read_text(encoding="utf-8"))

    def test_a_weak_module_and_a_unit_test_pass_nothing_on(self):
        self.write("crates/demo/src/weak.rs", "//! Unlike Pekko, this is local.\n")
        self.write(self.REL, self.FROM_LIGHTBEND)
        for rel in ("crates/demo/src/weak/part.rs", "crates/demo/src/thing/part_test.rs"):
            self.write(rel, self.OWN)
            rc, _, err = self.apply("--kind", "pekko", rel)
            self.assertEqual(rc, 1)
            self.assertIn(f"origin-unproven {rel}", err)

    def test_a_named_source_gives_its_own_notice(self):
        for source, lightbend in ((CELL_SCALA, True), (ID_SCALA, False)):
            target = self.write(self.REL, self.FROM_LIGHTBEND if lightbend else self.FROM_ASF)
            self.assertEqual(self.apply("--kind", "pekko", "--source", source, self.REL)[0], 0)
            self.assertEqual("Lightbend" in target.read_text(encoding="utf-8"), lightbend)

    def test_a_bulk_apply_gives_a_self_authored_row_no_default_notice(self):
        target = self.write(self.REL, self.OWN)
        decisions = "docs/design/issue-206-origin-decisions.tsv"
        self.write(decisions, "\t".join(od.DECISION_HEADER) + "\n@要確認\tApache-2.0\tオーナー\t2026-11-26\t決定 2\n")
        self.manifest(self.self_authored_row())
        result = self.apply("--manifest", "docs/design/issue-206-file-origin.tsv")
        self.assert_refused(result, "origin-unproven", target, self.OWN)
        self.register(self.PROJECT + self.OWN)
        rc, _, err = self.apply("--manifest", "docs/design/issue-206-file-origin.tsv")
        self.assertEqual(rc, 0, err)
        self.assertEqual(target.read_text(encoding="utf-8"), self.PROJECT + self.OWN)

    def bulk_apply(self, before, body):
        decisions = "docs/design/issue-206-origin-decisions.tsv"
        self.write(decisions, "\t".join(od.DECISION_HEADER) + "\n@要確認\tApache-2.0\tオーナー\t2026-11-26\t決定 2\n")
        self.manifest(self.self_authored_row())
        self.register(self.PROJECT + body)
        target = self.write(self.REL, before)
        return target, self.apply("--manifest", "docs/design/issue-206-file-origin.tsv")

    def test_a_bulk_apply_replaces_a_wrong_pekko_notice_of_a_reviewed_original(self):
        for before in (core.apply_header(self.OWN, "pekko"), self.headed(self.OWN, CELL_SCALA)):
            target, (rc, out, err) = self.bulk_apply(before, self.OWN)
            self.assertEqual(rc, 0, err)
            self.assertIn("added: 1", out)
            self.assertEqual(target.read_text(encoding="utf-8"), self.PROJECT + self.OWN)
            self.assertEqual(self.check()[0], 0)
            self.assertIn("added: 0", self.apply("--manifest", "docs/design/issue-206-file-origin.tsv")[1])

    def test_a_bulk_apply_keeps_a_pekko_notice_that_has_evidence(self):
        netty = ("Copyright 2017 The Netty Project（DnsSettings.scala）",)
        cited = f"/// See `{CELL_SCALA}`.\n" + self.OWN
        ported = f"/// Mirrors `org.apache.pekko.actor.ActorCell`.\n{self.OWN}"
        for body, before in (
            (cited, self.headed(cited, CELL_SCALA)),
            (ported, core.apply_header(ported, "pekko")),
            (self.OWN, self.headed(self.OWN, CELL_SCALA, third_party=netty)),
        ):
            with self.subTest(before=before):
                target, result = self.bulk_apply(before, body)
                self.assert_refused(result, "origin-conflict", target, before)
        before = self.headed(self.OWN, CELL_SCALA)
        target, _ = self.bulk_apply(self.PROJECT + self.OWN, self.OWN)
        target.write_text(before + "pub fn more() {}\n", encoding="utf-8")
        result = self.apply("--manifest", "docs/design/issue-206-file-origin.tsv")
        self.assert_refused(result, "evidence-mismatch", target, before + "pub fn more() {}\n")

    def test_an_asf_only_source_replaces_the_lightbend_notice(self):
        expected = self.headed(self.FROM_ASF, ID_SCALA)
        self.assertNotIn("Lightbend", expected)
        for before in (core.apply_header(self.FROM_ASF, "pekko"), self.headed(self.FROM_ASF, CELL_SCALA)):
            target = self.write(self.REL, before)
            for changed in ("added: 1", "added: 0"):
                rc, out, err = self.apply("--kind", "pekko", "--source", ID_SCALA, self.REL)
                self.assertEqual(rc, 0, err)
                self.assertIn(changed, out)
                self.assertEqual(target.read_text(encoding="utf-8"), expected)

    def test_a_lightbend_source_never_drops_the_lightbend_notice(self):
        headed = core.apply_header(self.FROM_LIGHTBEND, "pekko")
        target = self.write(self.REL, headed)
        for sources in ((CELL_SCALA,), (ID_SCALA, CELL_SCALA)):
            args = [arg for source in sources for arg in ("--source", source)]
            self.assert_refused(self.apply("--kind", "pekko", *args, self.REL), "notice-conflict", target, headed)

    def test_an_asf_only_source_does_not_hide_the_real_one(self):
        both = self.FROM_ASF + f"/// See `{CELL_SCALA}`.\npub fn cell() {{}}\n"
        netty = ("Copyright 2017 The Netty Project（DnsSettings.scala）",)
        for text, reason in (
            (core.apply_header(self.FROM_LIGHTBEND, "pekko"), CELL_SCALA),
            (core.apply_header(both, "pekko"), CELL_SCALA),
            (core.apply_header(self.OWN, "pekko"), "names no upstream file"),
            (core.apply_header(self.GUESSED, "pekko"), "names no upstream file"),
            (self.headed(self.FROM_ASF, CELL_SCALA, third_party=netty), "drops a notice"),
        ):
            with self.subTest(reason=reason):
                target = self.write(self.REL, text)
                result = self.apply("--kind", "pekko", "--source", ID_SCALA, self.REL)
                self.assert_refused(result, "notice-conflict", target, text)
                self.assertIn(reason, result[2])

    def test_an_equal_file_name_is_no_named_source(self):
        rel = "crates/demo/src/id_generator.rs"
        text = core.apply_header(self.OWN, "pekko")
        target = self.write(rel, text)
        rc, _, err = self.apply("--kind", "pekko", "--source", ID_SCALA, rel)
        self.assertEqual(rc, 1)
        self.assertIn(f"notice-conflict {rel} the file names no upstream file", err)
        self.assertEqual(target.read_text(encoding="utf-8"), text)

    def test_a_refused_file_stops_the_whole_run(self):
        good = self.write("crates/demo/src/good.rs", core.apply_header(self.FROM_ASF, "pekko"))
        before = good.read_text(encoding="utf-8")
        text = core.apply_header(self.FROM_LIGHTBEND, "pekko")
        target = self.write(self.REL, text)
        result = self.apply("--kind", "pekko", "--source", ID_SCALA, "crates/demo/src/good.rs", self.REL)
        self.assert_refused(result, "notice-conflict", target, text)
        self.assertEqual(good.read_text(encoding="utf-8"), before)

    def test_a_reviewed_original_loses_a_wrong_pekko_notice(self):
        self.register(self.PROJECT + self.OWN)
        for before in (core.apply_header(self.OWN, "pekko"), self.headed(self.OWN, CELL_SCALA)):
            target = self.write(self.REL, before)
            rc, _, err = self.apply("--kind", "original-apache", self.REL)
            self.assertEqual(rc, 0, err)
            self.assertEqual(target.read_text(encoding="utf-8"), self.PROJECT + self.OWN)
            self.assertEqual(self.check()[0], 0)

    def test_evidence_of_pekko_keeps_a_notice_from_the_original_kind(self):
        netty = ("Copyright 2017 The Netty Project（DnsSettings.scala）",)
        cited = f"/// See `{CELL_SCALA}`.\n" + self.OWN
        for body, before in (
            (cited, self.headed(cited, CELL_SCALA)),
            (cited, core.apply_header(cited, "pekko")),
            (self.OWN, self.headed(self.OWN, CELL_SCALA, third_party=netty)),
            (self.OWN, self.headed(self.OWN, ID_SCALA)),
        ):
            self.register(self.PROJECT + body)
            target = self.write(self.REL, before)
            self.assert_refused(self.apply("--kind", "original-apache", self.REL), "origin-conflict", target, before)
        self.write("crates/demo/src.rs", self.FROM_LIGHTBEND)
        before = self.headed(self.OWN, CELL_SCALA)
        self.register(self.PROJECT + self.OWN)
        target = self.write(self.REL, before)
        self.assert_refused(self.apply("--kind", "original-apache", self.REL), "origin-conflict", target, before)

    def self_authored_row(self):
        source = "issue-206-origin-decisions.tsv:2（オーナー 2026-11-26）"
        digest = core.notice_hash(core.DEFAULT_PEKKO_NOTICE_LINES)
        return [self.REL, "自分で書いた", "なし", "", "要確認", "r", "crates", "Apache-2.0", source, "", "", digest]

    def test_a_self_authored_manifest_row_gives_way_to_reviewed_evidence(self):
        decisions = "docs/design/issue-206-origin-decisions.tsv"
        self.write(decisions, "\t".join(od.DECISION_HEADER) + "\n@要確認\tApache-2.0\tオーナー\t2026-11-26\t決定 2\n")
        row = self.self_authored_row()
        self.manifest(row)
        target = self.write(self.REL, core.apply_header(self.OWN, "pekko"))
        self.assertEqual(self.check()[0], 0)
        self.register(self.PROJECT + self.OWN)
        self.assertEqual(self.check()[0], 1)
        self.assertEqual(self.apply("--kind", "original-apache", self.REL)[0], 0)
        self.assertEqual(target.read_text(encoding="utf-8"), self.PROJECT + self.OWN)
        rc, out, _ = self.check()
        self.assertEqual(rc, 0, out)
        self.assertIn("original-apache: 1", out)

        derived = [row[0], "Pekko 由来", "Pekko言及", "p", *row[4:]]
        held = [*row[:4], "", "", "crates", "保留", "", "", "", ""]
        for bad in (derived, held):
            self.manifest(bad)
            rc, out, _ = self.check()
            self.assertEqual(rc, 1)
            self.assertIn(f"conflicting or invalid evidence for {self.REL}", out)


if __name__ == "__main__":
    unittest.main()
