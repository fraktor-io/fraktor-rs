#!/usr/bin/env python3
# SPDX-License-Identifier: Apache-2.0
"""Fail-First unit tests for scripts/check_public_hygiene.py (#199)."""

from __future__ import annotations

import json
import sys
import tempfile
import unittest
from pathlib import Path

SCRIPTS = Path(__file__).resolve().parent
sys.path.insert(0, str(SCRIPTS))

import check_public_hygiene  # noqa: E402


class CheckPublicHygieneTest(unittest.TestCase):
    def test_leaked_local_home_and_scratch_report_paths_fail(self) -> None:
        # Fail-First proof against real past mistake: test comments and YAML
        # referencing a workstation home directory and local scratch reports.
        mac_home = "/" + "Users" + "/alice/project/file.rs"
        bot_dir = "." + "orca" + "/bots/demo/"
        scratch = "work" + "/reports/audit.md"
        sample = f"// See {mac_home}\n// Report: {bot_dir}{scratch}\n"

        violations = check_public_hygiene.check_text("crates/demo/src/lib_test.rs", sample)
        rules = {v.rule for v in violations}
        self.assertEqual(rules, {"local-user-home-path", "internal-bot-path", "local-scratch-report-path"})
        formatted = "\n".join(check_public_hygiene.format_violation(v) for v in violations)
        self.assertIn("fix:", formatted)

    def test_windows_home_path_fails(self) -> None:
        win_home = "C:\\" + "Users" + "\\bob\\repo\\main.rs"
        violations = check_public_hygiene.check_text("docs/guide.md", f"Path: {win_home}\n")
        self.assertEqual([v.rule for v in violations], ["local-user-home-path"])

    def test_internal_dev_roles_and_orchestration_ids_fail(self) -> None:
        jp_roles = ("\u5143\u5e25", "\u526f\u5143\u5e25", "\u4e2d\u5c06")
        en_roles = ("sub-" + "marshal", "Vice-" + "Marshal", "LIEUT" + "ENANT")
        for token in (*jp_roles, *en_roles):
            with self.subTest(role=token):
                violations = check_public_hygiene.check_text("docs/note.md", f"Approved by {token}\n")
                self.assertEqual([v.rule for v in violations], ["internal-dev-role"])
                self.assertIn("internal development role titles", check_public_hygiene.format_violation(violations[0]))

        orca_ids = ("dispatch:" + "ctx_1234abcd", "item:" + "3651", "msg_" + "1234567890ab")
        for token in orca_ids:
            with self.subTest(tracking_id=token):
                violations = check_public_hygiene.check_text("docs/note.md", f"Ref {token}\n")
                self.assertEqual([v.rule for v in violations], ["internal-orca-id"])
                self.assertIn(
                    "internal orchestration tracking IDs", check_public_hygiene.format_violation(violations[0])
                )

    def test_the_file_filter_drops_no_match_of_a_line_scan(self) -> None:
        # The case-insensitive role rule also matches the long s; every other split of a line is a line break.
        tokens = (
            "/" + "Users" + "/alice",
            "/" + "home" + "/alice",
            "C:\\" + "Users" + "\\bob",
            "." + "orca" + "/bots",
            "work" + "/reports/",
            "\u526f\u5143\u5e25",
            "\u4e2d\u5c06",
            "SUB-" + "MARSHAL",
            "vice-" + "mar\u017fhal",
            "L\u0130EUT" + "ENANT",
            "dispatch:" + "ctx_1",
            "item:" + "123",
            "msg_" + "0123456789",
        )
        for token in tokens:
            matching = {name for name, pattern, _ in check_public_hygiene.RULES if pattern.search(token)}
            self.assertTrue(matching, token)
            for separator in ("", " ", "\n", "\r\n", "\x0b", "\x85", "\u2028"):
                with self.subTest(token=token, separator=separator):
                    text = f"a{separator or ' '}{token}{separator}"
                    self.assertEqual({name for name, _ in check_public_hygiene.rules_to_scan(text)}, matching)
        self.assertEqual(check_public_hygiene.rules_to_scan("crates/demo/src/lib.rs\n"), [])

    def test_legitimate_serialization_marshal_terms_pass(self) -> None:
        sample = "// Custom Marshaller supports marshal() and unmarshal() roundtrips.\n"
        violations = check_public_hygiene.check_text("crates/demo/src/codec.rs", sample)
        self.assertEqual(violations, [])

    def test_bare_linux_and_escaped_windows_home_paths_fail(self) -> None:
        samples = (
            "/" + "Users" + "/alice",
            "/" + "home" + "/alice/project/file.rs",
            "/" + "home" + "/alice",
            "C:\\" + "Users" + "\\bob",
            "C:\\\\" + "Users" + "\\\\bob\\\\repo",
        )
        for path in samples:
            with self.subTest(path=path):
                violations = check_public_hygiene.check_text("docs/guide.md", f"Path: {path}\n")
                self.assertEqual([v.rule for v in violations], ["local-user-home-path"])

    def test_clean_repo_relative_and_placeholder_paths_pass(self) -> None:
        sample = '// See docs/guides/coding-rules.md\nlet q = "/home/<username>/data";\n'
        violations = check_public_hygiene.check_text("crates/demo/src/lib_test.rs", sample)
        self.assertEqual(violations, [])

    def test_baseline_caps_legacy_bot_path_and_rejects_growth(self) -> None:
        bot_ref = "." + "orca" + "/bots/legacy"
        with tempfile.TemporaryDirectory() as tmp:
            root = Path(tmp)
            target = root / "docs/legacy.md"
            target.parent.mkdir(parents=True)
            baseline = root / "baseline.json"
            baseline.write_text(json.dumps({"files": {"docs/legacy.md": {"internal-bot-path": 1}}}), encoding="utf-8")

            target.write_text(f"legacy ref: {bot_ref}\n", encoding="utf-8")
            self.assertEqual(
                check_public_hygiene.main(["--root", str(root), "--baseline", str(baseline), "docs/legacy.md"]), 0
            )

            target.write_text(f"legacy ref: {bot_ref}\nsecond ref: {bot_ref}\n", encoding="utf-8")
            self.assertEqual(
                check_public_hygiene.main(["--root", str(root), "--baseline", str(baseline), "docs/legacy.md"]), 1
            )

            target.write_text(f"same-line refs: {bot_ref} and {bot_ref}\n", encoding="utf-8")
            self.assertEqual(
                check_public_hygiene.main(["--root", str(root), "--baseline", str(baseline), "docs/legacy.md"]), 1
            )


if __name__ == "__main__":
    unittest.main()
