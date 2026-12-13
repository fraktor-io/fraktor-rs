#!/usr/bin/env python3
# SPDX-License-Identifier: Apache-2.0
"""Tests for scripts/check_src_hygiene.py.

Usage:
    python3 scripts/check_src_hygiene_test.py
"""

from __future__ import annotations

import contextlib
import io
import json
import sys
import tempfile
import unittest
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parent))

from check_src_hygiene import CFG_ATTR_ALLOW_RULE, check_source, discover_targets, format_violation, is_test_file, main  # noqa: E402


def rules_by_line(text: str, baseline: dict[str, int] | None = None) -> list[tuple[int, str]]:
    return [(violation.line, violation.rule) for violation in check_source("demo.rs", text, baseline)]


def run_captured(argv: list[str]) -> tuple[int, str, str]:
    out = io.StringIO()
    err = io.StringIO()
    with contextlib.redirect_stdout(out), contextlib.redirect_stderr(err):
        code = main(argv)
    return code, out.getvalue(), err.getvalue()


class ReviewCommentTest(unittest.TestCase):
    def test_flags_english_and_japanese_review_words(self) -> None:
        text = "\n".join(
            [
                "// Clean technical comment.",
                "/// Added after the design re-review.",
                "// Mirrors the spec (design of #234, section 3.2).",
                "// Matches item 441 of the audit.",
                "//! Re-Review in mixed case.",
                "// subitem 12 and items 3 are other words.",
                "// 再レビューで追加した注記",
                "// syn-check: allow(ambiguous-suffix) -- 項目919",
                "// 項目 472 の確認メモ",
            ]
        )
        self.assertEqual(
            rules_by_line(text),
            [
                (2, "review-comment"),
                (3, "review-comment"),
                (4, "review-comment"),
                (5, "review-comment"),
                (7, "review-comment"),
                (8, "review-comment"),
                (9, "review-comment"),
            ],
        )


class LetUnderscoreTest(unittest.TestCase):
    def test_flags_anonymous_bindings_and_allows_the_named_forms(self) -> None:
        text = "\n".join(
            [
                "fn f(_unused: &str) {",
                "  let _guard = lock.lock();",
                "  let _ignored = compute();",
                "  fallible().ok();",
                "  drop(value);",
                "  let _ = discard();",
                "  let _: usize = typed_discard();",
                "  let _=tight();",
                "}",
            ]
        )
        self.assertEqual(rules_by_line(text), [(6, "let-underscore"), (7, "let-underscore"), (8, "let-underscore")])

    def test_flags_a_doc_example_too(self) -> None:
        self.assertEqual(rules_by_line("/// let _ = x;"), [(1, "let-underscore")])


class AllowDeadOrUnusedTest(unittest.TestCase):
    def test_flags_plain_allow_and_permits_expect(self) -> None:
        text = "\n".join(
            [
                '#[expect(dead_code, reason = "kept for diagnostics")]',
                '#[expect(unused_imports, reason = "wired later")]',
                "#[allow(clippy::too_many_arguments)]",
                "#[allow(dead_code)]",
                "#[allow(unused_imports)]",
                "#[allow(clippy::foo, dead_code)]",
            ]
        )
        self.assertEqual(
            rules_by_line(text), [(4, "allow-dead-or-unused"), (5, "allow-dead-or-unused"), (6, "allow-dead-or-unused")]
        )

    def test_cfg_attr_allow_enforces_zero_growth_baseline(self) -> None:
        text = "\n".join(
            [
                "#[cfg_attr(not(test), allow(dead_code))]",
                "fn a() {}",
                '#[cfg_attr(not(any(test, feature = "std")), allow(dead_code))]',
                "fn b() {}",
            ]
        )
        self.assertEqual(rules_by_line(text, {"demo.rs": 2}), [])
        self.assertEqual(rules_by_line(text, {"demo.rs": 1}), [(3, CFG_ATTR_ALLOW_RULE)])
        self.assertEqual(rules_by_line(text, {}), [(1, CFG_ATTR_ALLOW_RULE), (3, CFG_ATTR_ALLOW_RULE)])

    def test_flags_multiline_and_same_line_attributes(self) -> None:
        multiline_allow = "\n".join(
            ["#[allow(", "  dead_code,", ")]", "fn a() {}", "#[allow(dead_code)] #[allow(unused_imports)]", "fn b() {}"]
        )
        self.assertEqual(
            rules_by_line(multiline_allow),
            [(1, "allow-dead-or-unused"), (5, "allow-dead-or-unused"), (5, "allow-dead-or-unused")],
        )

        multiline_cfg_attr = "\n".join(
            [
                "#[cfg_attr(",
                "  not(test),",
                "  allow(",
                "    dead_code",
                "  )",
                ")]",
                "fn c() {}",
                "#[cfg_attr(not(test), allow(dead_code))] #[cfg_attr(not(test), allow(dead_code))]",
                "fn d() {}",
            ]
        )
        self.assertEqual(rules_by_line(multiline_cfg_attr, {"demo.rs": 3}), [])
        self.assertEqual(rules_by_line(multiline_cfg_attr, {"demo.rs": 2}), [(8, CFG_ATTR_ALLOW_RULE)])
        self.assertEqual(
            rules_by_line(multiline_cfg_attr, {"demo.rs": 1}), [(8, CFG_ATTR_ALLOW_RULE), (8, CFG_ATTR_ALLOW_RULE)]
        )

    def test_flags_attributes_with_parentheses_or_brackets_in_reason_strings(self) -> None:
        text = "\n".join(
            [
                '#[allow(dead_code, reason = "called by Foo::bar() later")]',
                "fn a() {}",
                '#[allow(dead_code, reason = r#"calls Foo::bar() and [idx]"#)]',
                "fn b() {}",
                '#[cfg_attr(not(test), allow(dead_code, reason = "foo()"))]',
                "fn c() {}",
                '#[allow(clippy::too_many_arguments, reason = "mentions dead_code in string")]',
                "fn d() {}",
            ]
        )
        self.assertEqual(
            rules_by_line(text, {}),
            [(1, "allow-dead-or-unused"), (3, "allow-dead-or-unused"), (5, CFG_ATTR_ALLOW_RULE)],
        )

    def test_comments_inside_attributes_do_not_end_or_match_the_attribute(self) -> None:
        text = "\n".join(
            [
                "#[allow(",
                "    dead_code, // closes foo] and bar)",
                ")]",
                "fn a() {}",
                "#[allow(unused_imports /* ) ] */)]",
                "fn b() {}",
                "#[allow(clippy::foo /* dead_code */)]",
                "fn c() {}",
                "#[cfg_attr(not(test), allow(dead_code /* ] */))]",
                "fn d() {}",
            ]
        )
        self.assertEqual(
            rules_by_line(text, {}),
            [(1, "allow-dead-or-unused"), (5, "allow-dead-or-unused"), (9, CFG_ATTR_ALLOW_RULE)],
        )

    def test_attribute_text_in_strings_outside_attributes_is_not_an_attribute(self) -> None:
        text = "\n".join(
            [
                'const PLAIN: &str = "#[allow(dead_code)]";',
                'const RAW: &str = r#"#[allow(unused_imports)]"#;',
                'const CFG: &str = "#[cfg_attr(not(test), allow(dead_code))]";',
                "const QUOTE: char = '\"';",
                "const BRACKET: char = '[';",
                "fn f<'a>(x: &'a str) -> &'a str { x }",
                "#[allow(dead_code)]",
                "fn real() {}",
                '// mentions #[allow(dead_code)] and an unbalanced " quote',
                "/* it's #[allow(unused_imports)] */",
                "#[allow(unused_imports)]",
                "use real::Import;",
            ]
        )
        self.assertEqual(rules_by_line(text, {}), [(7, "allow-dead-or-unused"), (11, "allow-dead-or-unused")])

    def test_violation_output_includes_actionable_hint(self) -> None:
        violations = check_source("demo.rs", "#[allow(dead_code)]\n")
        formatted = format_violation(violations[0])
        self.assertIn("hint:", formatted)
        self.assertIn("#[expect(dead_code", formatted)


class TargetsTest(unittest.TestCase):
    def test_flags_the_kernel_naming_the_adaptor_and_nothing_else(self) -> None:
        text = "use crate::adaptor::UnwindCatcher;\n/// [`x`](crate::adaptor::Y)\nlet a = fraktor_actor::adaptor::Z;\nuse crate::adaptors;\n"
        kernel = [(v.line, v.rule) for v in check_source("crates/a/src/kernel/executor/x.rs", text)]
        self.assertEqual(
            kernel, [(1, "kernel-names-adaptor"), (2, "kernel-names-adaptor"), (3, "kernel-names-adaptor")]
        )
        root = [(v.line, v.rule) for v in check_source("crates/a/src/kernel.rs", text)]
        self.assertEqual(len(root), 3)
        self.assertEqual(check_source("crates/a/src/adaptor/x.rs", text), [])
        self.assertEqual(check_source("crates/a/src/lib.rs", text), [])

    def test_kernel_test_files_are_checked_for_the_adaptor_alone(self) -> None:
        text = "use crate::adaptor::ChannelBoundary;\nuse crate::{\n  adaptor::UnwindCatcher,\n};\nlet _ = 1;\n#[allow(dead_code)]\n"
        for path in ["crates/a/src/kernel/x_test.rs", "crates/a/src/kernel/tests.rs", "crates/a/src/kernel/tests/y.rs"]:
            found = [(v.line, v.rule) for v in check_source(path, text)]
            self.assertEqual(found, [(1, "kernel-names-adaptor"), (3, "kernel-names-adaptor")], path)
        self.assertEqual(check_source("crates/a/src/adaptor/x_test.rs", text), [])
        one_line = "use crate::{adaptor::ChannelBoundary};\nuse fraktor_actor::{kernel::X, adaptor::Y};\nuse crate::adaptors;\n"
        found = [(v.line, v.rule) for v in check_source("crates/a/src/kernel/x_test.rs", one_line)]
        self.assertEqual(found, [(1, "kernel-names-adaptor"), (2, "kernel-names-adaptor")])

    def test_test_files_are_not_checked(self) -> None:
        for path in [
            "crates/a/src/tests.rs",
            "crates/a/src/foo_test.rs",
            "crates/a/src/foo_tests.rs",
            "crates/a/tests/spec.rs",
            "crates/a/src/x/tests/y.rs",
        ]:
            self.assertTrue(is_test_file(Path(path)), path)
        for path in ["crates/a/src/test_kit.rs", "crates/a/src/tests_support.rs", "crates/a/src/lib.rs"]:
            self.assertFalse(is_test_file(Path(path)), path)

    def test_cli_passes_clean_code_and_fails_on_injected_violations(self) -> None:
        with tempfile.TemporaryDirectory() as tmp:
            root = Path(tmp) / "tests" / "repo"  # a `tests` above the root must not exclude anything
            src = root / "crates" / "demo" / "src"
            src.mkdir(parents=True)
            baseline = root / "scripts" / "src-hygiene-allow-baseline.json"
            baseline.parent.mkdir(parents=True)
            baseline.write_text(json.dumps({"files": {"crates/demo/src/lib.rs": {"max_count": 1}}}), encoding="utf-8")

            (src / "lib.rs").write_text(
                "#[cfg_attr(not(test), allow(dead_code))]\npub fn ok(_x: i32) {}\n", encoding="utf-8"
            )
            (src / "lib_test.rs").write_text("// design of #999\nfn t() { let _ = 1; }\n", encoding="utf-8")
            (src / "kernel").mkdir()
            (src / "kernel" / "x_test.rs").write_text("fn t() { let _ = 1; }\n", encoding="utf-8")
            self.assertEqual(discover_targets(root, []), [src / "kernel" / "x_test.rs", src / "lib.rs"])
            code, _, _ = run_captured(["--root", str(root)])
            self.assertEqual(code, 0)
            (src / "kernel" / "x_test.rs").write_text("use crate::adaptor::ChannelBoundary;\n", encoding="utf-8")
            code, _, err = run_captured(["--root", str(root)])
            self.assertEqual(code, 1)
            self.assertIn("kernel-names-adaptor", err)
            (src / "kernel" / "x_test.rs").unlink()

            (src / "bad.rs").write_text(
                "// 項目919\n#[allow(dead_code)]\npub fn f() { let _ = 1; }\n", encoding="utf-8"
            )
            code, _, err = run_captured(["--root", str(root)])
            self.assertEqual(code, 1)
            self.assertIn("hint:", err)
            code, _, _ = run_captured(["--root", str(root), "crates/demo/src/lib.rs"])
            self.assertEqual(code, 0)
            code, _, _ = run_captured(["--root", str(root), "crates/nowhere"])
            self.assertEqual(code, 2)


if __name__ == "__main__":
    unittest.main()
