#!/usr/bin/env python3
# SPDX-License-Identifier: Apache-2.0
"""Unit tests for website/scripts/build_site.py."""

from __future__ import annotations

import os
import shutil
import sys
import tempfile
import tomllib
import unittest
from pathlib import Path
from unittest import mock

sys.path.insert(0, str(Path(__file__).resolve().parent))

import build_site
import verify_site

EXPECTED_COPYRIGHT = "Copyright 2024-2026 IDEO PLUS LLC · Copyright 2026 The Fraktor Project Authors"

BASE_CONFIG = f"""\
[project]
site_name = "fraktor-rs"
site_url = "https://docs.fraktor.io/"
docs_dir = "docs"
site_dir = "site"
exclude_docs = "wip/**"
copyright = "{EXPECTED_COPYRIGHT}"
extra_javascript = ["assets/lang-switch.js"]

nav = [
  {{ "Home" = "index.md" }},
  {{ "Common" = [
    {{ "Overview" = "common/overview.md" }},
    {{ "Architecture" = "common/architecture.md" }},
    {{ "Pekko Differences" = "common/pekko-differences.md" }},
    {{ "Glossary" = "common/glossary.md" }},
  ] }},
]

[project.theme]
language = "en"
"""


class RewriteMarkdownLinksTests(unittest.TestCase):
    def test_en_rewrites_ja_nested_index_and_readme_links_preserving_traversal(self) -> None:
        text = (
            "[日本語](index.ja.md)\n"
            "[日本語ガイド](guide.ja.md#overview)\n"
            "[Root](../README.md#top)\n"
            "[Sibling](next.md#step-1)\n"
            "[External](https://example.com/page.md#frag)\n"
            "[Asset](assets/diagram.png)"
        )
        rewritten = build_site.rewrite_markdown_links(text, Path("user"), "en")
        self.assertEqual(
            rewritten.splitlines(),
            [
                "[日本語](/ja/user/)",
                "[日本語ガイド](/ja/user/guide/#overview)",
                "[Root](../index.md#top)",
                "[Sibling](next.md#step-1)",
                "[External](https://example.com/page.md#frag)",
                "[Asset](assets/diagram.png)",
            ],
        )

    def test_en_root_index_link_to_ja_index(self) -> None:
        self.assertEqual(
            build_site.rewrite_markdown_links("[日本語](index.ja.md#top)", Path("."), "en"), "[日本語](/ja/#top)"
        )

    def test_ja_rewrites_same_locale_and_cross_locale_links_preserving_traversal(self) -> None:
        text = (
            "[English](../index.md#top)\n"
            "[English Section](index.md#sec)\n"
            "[English Guide](guide.md#details)\n"
            "[ホーム](../index.ja.md#start)\n"
            "[ルート](../README.ja.md#root)\n"
            "[次へ](next.ja.md#section)"
        )
        rewritten = build_site.rewrite_markdown_links(text, Path("user"), "ja")
        self.assertEqual(
            rewritten.splitlines(),
            [
                "[English](/#top)",
                "[English Section](/user/#sec)",
                "[English Guide](/user/guide/#details)",
                "[ホーム](../index.md#start)",
                "[ルート](../index.md#root)",
                "[次へ](next.md#section)",
            ],
        )

    def test_rewrites_titled_inline_and_reference_links(self) -> None:
        en_text = (
            '[日本語](guide.ja.md#overview "Japanese Guide")\n'
            "[Ref][ja-ref]\n\n"
            '[ja-ref]: index.ja.md#top "Section Home"\n'
        )
        self.assertEqual(
            build_site.rewrite_markdown_links(en_text, Path("user"), "en"),
            '[日本語](/ja/user/guide/#overview "Japanese Guide")\n'
            "[Ref][ja-ref]\n\n"
            '[ja-ref]: /ja/user/#top "Section Home"\n',
        )

        ja_text = (
            "[次へ](next.ja.md#sec 'Next Page')\n"
            "[ホーム][home]\n\n"
            '[home]: ../index.ja.md#top "Home"\n'
            "[en-guide]: guide.md\n"
        )
        self.assertEqual(
            build_site.rewrite_markdown_links(ja_text, Path("user"), "ja"),
            "[次へ](next.md#sec 'Next Page')\n"
            "[ホーム][home]\n\n"
            '[home]: ../index.md#top "Home"\n'
            "[en-guide]: /user/guide/\n",
        )

    def test_does_not_rewrite_fenced_code_blocks_or_inline_code(self) -> None:
        text = (
            "Inline sample `[日本語](index.ja.md)` and real [日本語](index.ja.md).\n"
            "```markdown\n"
            "[日本語](guide.ja.md)\n"
            "[ref]: ../README.md\n"
            "```\n"
            "~~~md\n"
            "[English](index.md)\n"
            "~~~\n"
            "After fence [次へ](next.ja.md).\n"
        )
        self.assertEqual(
            build_site.rewrite_markdown_links(text, Path("user"), "ja"),
            "Inline sample `[日本語](index.ja.md)` and real [日本語](index.md).\n"
            "```markdown\n"
            "[日本語](guide.ja.md)\n"
            "[ref]: ../README.md\n"
            "```\n"
            "~~~md\n"
            "[English](index.md)\n"
            "~~~\n"
            "After fence [次へ](next.md).\n",
        )

    def test_rewrites_angle_wrapped_destinations_and_code_in_link_labels(self) -> None:
        en_text = (
            "[Home](<index.ja.md>)\n"
            '[Use `ActorRef`](<guide.ja.md#api> "API Guide")\n'
            "Keep ``[Use `ActorRef`](guide.ja.md)`` literal.\n"
        )
        self.assertEqual(
            build_site.rewrite_markdown_links(en_text, Path("user"), "en"),
            "[Home](</ja/user/>)\n"
            '[Use `ActorRef`](</ja/user/guide/#api> "API Guide")\n'
            "Keep ``[Use `ActorRef`](guide.ja.md)`` literal.\n",
        )

        ja_text = "[`ActorRef` ガイド](guide.ja.md#intro) and [Home](<../index.ja.md>)\n"
        self.assertEqual(
            build_site.rewrite_markdown_links(ja_text, Path("user"), "ja"),
            "[`ActorRef` ガイド](guide.md#intro) and [Home](<../index.md>)\n",
        )

    def test_rewrites_nested_brackets_in_link_labels_and_preserves_multiline_inline_code(self) -> None:
        text = (
            '[Use [ActorRef]](guide.ja.md#api "API")\n'
            "`example\n"
            "[Home](index.ja.md)\n"
            "`\n"
            "After [Next [Step]](next.ja.md)\n"
        )
        self.assertEqual(
            build_site.rewrite_markdown_links(text, Path("user"), "ja"),
            '[Use [ActorRef]](guide.md#api "API")\n`example\n[Home](index.ja.md)\n`\nAfter [Next [Step]](next.md)\n',
        )

    def test_rewrites_balanced_parentheses_and_spaced_angle_destinations(self) -> None:
        text = (
            "[API](api(v2).ja.md)\n"
            '[API](api(v2).ja.md#sec "Title")\n'
            "[Guide](<my guide.ja.md>)\n"
            '[Guide](<my guide.ja.md#intro> "Spaced Guide")\n'
        )
        self.assertEqual(
            build_site.rewrite_markdown_links(text, Path("user"), "ja"),
            "[API](api(v2).md)\n"
            '[API](api(v2).md#sec "Title")\n'
            "[Guide](<my guide.md>)\n"
            '[Guide](<my guide.md#intro> "Spaced Guide")\n',
        )

    def test_requires_exact_length_closing_backtick_run(self) -> None:
        unmatched = "`unmatched\n[Home](index.ja.md)\n``literal``\n"
        self.assertEqual(
            build_site.rewrite_markdown_links(unmatched, Path("."), "ja"), "`unmatched\n[Home](index.md)\n``literal``\n"
        )

        matched = "``a\n[Home](index.ja.md)\nb``\n"
        self.assertEqual(build_site.rewrite_markdown_links(matched, Path("."), "ja"), matched)

    def test_protects_indented_code_blocks_while_rewriting_prose_links(self) -> None:
        text = "    [Home](index.ja.md)\n\n[Home](index.ja.md)\n"
        self.assertEqual(
            build_site.rewrite_markdown_links(text, Path("."), "ja"), "    [Home](index.ja.md)\n\n[Home](index.md)\n"
        )

    def test_stops_inline_code_masking_at_paragraph_boundaries(self) -> None:
        cross_paragraph = "`unmatched\n\n[Home](index.ja.md)\n\n`other`\n"
        self.assertEqual(
            build_site.rewrite_markdown_links(cross_paragraph, Path("."), "ja"),
            "`unmatched\n\n[Home](index.md)\n\n`other`\n",
        )

        same_paragraph = "`start\n[Home](index.ja.md)\nend`\n"
        self.assertEqual(build_site.rewrite_markdown_links(same_paragraph, Path("."), "ja"), same_paragraph)

    def test_accepts_line_breaks_before_link_titles(self) -> None:
        space_only = '[Home](index.ja.md "Home")\n'
        self.assertEqual(build_site.rewrite_markdown_links(space_only, Path("."), "ja"), '[Home](index.md "Home")\n')

        line_break = '[Home](index.ja.md\n "Home")\n'
        self.assertEqual(build_site.rewrite_markdown_links(line_break, Path("."), "ja"), '[Home](index.md\n "Home")\n')

        crlf_break = '[Home](<index.ja.md>\r\n"Home"\r\n)\r\n'
        self.assertEqual(
            build_site.rewrite_markdown_links(crlf_break, Path("."), "ja"), '[Home](<index.md>\r\n"Home"\r\n)\r\n'
        )

    def test_does_not_open_code_spans_at_escaped_backticks(self) -> None:
        escaped = "\\` [Home](index.ja.md) `literal`\n"
        self.assertEqual(
            build_site.rewrite_markdown_links(escaped, Path("."), "ja"), "\\` [Home](index.md) `literal`\n"
        )

        escaped_backslash = "\\\\`[Home](index.ja.md)`\n"
        self.assertEqual(build_site.rewrite_markdown_links(escaped_backslash, Path("."), "ja"), escaped_backslash)

        backslash_inside_span = "`a\\` [Home](index.ja.md)\n"
        self.assertEqual(
            build_site.rewrite_markdown_links(backslash_inside_span, Path("."), "ja"), "`a\\` [Home](index.md)\n"
        )

    def test_rewrites_list_continuation_paragraphs_but_protects_indented_code(self) -> None:
        bullet = "- Item\n\n    [Home](index.ja.md)\n"
        self.assertEqual(build_site.rewrite_markdown_links(bullet, Path("."), "ja"), "- Item\n\n    [Home](index.md)\n")

        ordered = "1. Item\n\n    [Home](index.ja.md)\n"
        self.assertEqual(
            build_site.rewrite_markdown_links(ordered, Path("."), "ja"), "1. Item\n\n    [Home](index.md)\n"
        )

        top_level = "    [Home](index.ja.md)\n"
        self.assertEqual(build_site.rewrite_markdown_links(top_level, Path("."), "ja"), top_level)

        code_in_item = "- Item\n\n        [Home](index.ja.md)\n"
        self.assertEqual(build_site.rewrite_markdown_links(code_in_item, Path("."), "ja"), code_in_item)

        after_list = "- Item\n\nParagraph\n\n    [Home](index.ja.md)\n"
        self.assertEqual(build_site.rewrite_markdown_links(after_list, Path("."), "ja"), after_list)


class LocaleConfigTests(unittest.TestCase):
    def test_render_locale_config_sets_ja_url_language_and_nav(self) -> None:
        rendered = build_site.render_locale_config(BASE_CONFIG, "ja")
        parsed = tomllib.loads(rendered)
        self.assertEqual(parsed["project"]["site_url"], "https://docs.fraktor.io/ja/")
        self.assertEqual(parsed["project"]["theme"]["language"], "ja")
        self.assertEqual(
            parsed["project"]["nav"],
            [
                {"ホーム": "index.md"},
                {
                    "共通": [
                        {"概要": "common/overview.md"},
                        {"アーキテクチャ": "common/architecture.md"},
                        {"Pekko との違い": "common/pekko-differences.md"},
                        {"用語集": "common/glossary.md"},
                    ]
                },
            ],
        )
        self.assertEqual(parsed["project"]["copyright"], EXPECTED_COPYRIGHT)

    def test_render_locale_config_translates_every_label_of_the_site_nav(self) -> None:
        site_config = (Path(__file__).resolve().parent.parent / "zensical.toml").read_text(encoding="utf-8")
        en_nav = tomllib.loads(site_config)["project"]["nav"]
        ja_nav = tomllib.loads(build_site.render_locale_config(site_config, "ja"))["project"]["nav"]

        def labels(nav: list[dict[str, object]]) -> list[str]:
            found: list[str] = []
            for entry in nav:
                for label, target in entry.items():
                    found.append(label)
                    if isinstance(target, list):
                        found.extend(labels(target))
            return found

        untranslated = set(labels(en_nav)) & set(labels(ja_nav))
        self.assertEqual(untranslated, set())

    def test_render_locale_config_localizes_user_nav_section(self) -> None:
        rendered = build_site.render_locale_config(build_site.DEFAULT_CONFIG.read_text(encoding="utf-8"), "ja")
        parsed = tomllib.loads(rendered)
        nav = parsed["project"]["nav"]
        self.assertIn({"ホーム": "index.md"}, nav)
        self.assertIn(
            {
                "ユーザー": [
                    {"はじめに": "user/getting-started.md"},
                    {"ガイド": "user/guides.md"},
                    {"セキュリティ": "user/security.md"},
                    {"コンセプト": "user/concepts.md"},
                    {"サンプル": "user/examples.md"},
                    {"API リファレンス": "user/api-reference.md"},
                ]
            },
            nav,
        )

    def test_render_locale_config_localizes_development_nav_section(self) -> None:
        rendered = build_site.render_locale_config(build_site.DEFAULT_CONFIG.read_text(encoding="utf-8"), "ja")
        self.assertIn(
            {
                "開発": [
                    {"コントリビューション": "dev/contributing.md"},
                    {"開発環境セットアップ": "dev/development-setup.md"},
                    {"テストと検証": "dev/testing-and-verification.md"},
                    {"ドキュメント方針": "dev/documentation-policy.md"},
                ]
            },
            tomllib.loads(rendered)["project"]["nav"],
        )

    def test_render_locale_config_rejects_missing_wip_exclusion(self) -> None:
        bad_config = BASE_CONFIG.replace('exclude_docs = "wip/**"', 'exclude_docs = ""')
        with self.assertRaises(ValueError):
            build_site.render_locale_config(bad_config, "en")


class WhitelistStagingTests(unittest.TestCase):
    def test_stage_locale_docs_preserves_layer_assets_and_excludes_wip_canary(self) -> None:
        canary = "WIP_CANARY_DO_NOT_PUBLISH_7391"
        with tempfile.TemporaryDirectory() as tmp:
            root = Path(tmp)
            docs_src = root / "docs"
            (docs_src / "wip").mkdir(parents=True)
            (docs_src / "design").mkdir(parents=True)
            (docs_src / "user" / "images").mkdir(parents=True)
            (docs_src / "assets").mkdir(parents=True)

            (docs_src / "index.md").write_text("# Home\n[日本語](index.ja.md)\n", encoding="utf-8")
            (docs_src / "index.ja.md").write_text("# ホーム\n[English](index.md)\n", encoding="utf-8")
            (docs_src / "user" / "guide.md").write_text("# Guide\n", encoding="utf-8")
            (docs_src / "user" / "guide.ja.md").write_text("# ガイド\n", encoding="utf-8")
            (docs_src / "user" / "images" / "diagram.svg").write_text("<svg/>", encoding="utf-8")
            (docs_src / "assets" / "lang-switch.js").write_text("// ok\n", encoding="utf-8")
            (docs_src / "wip" / "secret.md").write_text(f"# WIP\n{canary}\n", encoding="utf-8")
            (docs_src / "wip" / "secret.ja.md").write_text(f"# WIP JA\n{canary}\n", encoding="utf-8")
            (docs_src / "design" / "internal.md").write_text(f"# Internal\n{canary}\n", encoding="utf-8")

            for lang in ("en", "ja"):
                dst = root / "staged" / lang
                staged = build_site.stage_locale_docs(docs_src, dst, lang)
                rel_paths = [p.as_posix() for p in staged]
                self.assertEqual(
                    rel_paths, ["assets/lang-switch.js", "index.md", "user/guide.md", "user/images/diagram.svg"]
                )
                for rel in staged:
                    content = (dst / rel).read_text(encoding="utf-8")
                    self.assertNotIn(canary, content)

    def test_run_zensical_build_resolves_relative_config_path(self) -> None:
        with tempfile.TemporaryDirectory() as tmp:
            root = Path(tmp)
            rel_dir = root / "work" / "en"
            rel_dir.mkdir(parents=True)
            cfg = rel_dir / "zensical.toml"
            cfg.write_text(BASE_CONFIG, encoding="utf-8")

            previous_cwd = Path.cwd()
            try:
                os.chdir(root)
                with mock.patch.object(build_site.subprocess, "run") as run_mock:
                    build_site.run_zensical_build("zensical", Path("work/en/zensical.toml"))
                    expected_cfg = cfg.resolve()
                    run_mock.assert_called_once_with(
                        ["zensical", "build", "--clean", "-f", str(expected_cfg)], cwd=expected_cfg.parent, check=True
                    )
            finally:
                os.chdir(previous_cwd)

    def test_run_zensical_build_resolves_relative_executable_path_only(self) -> None:
        with tempfile.TemporaryDirectory() as tmp:
            root = Path(tmp)
            rel_dir = root / "work" / "en"
            rel_dir.mkdir(parents=True)
            cfg = rel_dir / "zensical.toml"
            cfg.write_text(BASE_CONFIG, encoding="utf-8")
            venv_bin = root / ".venv" / "bin"
            venv_bin.mkdir(parents=True)
            fake_bin = venv_bin / "zensical"
            fake_bin.write_text("#!/bin/sh\n", encoding="utf-8")

            previous_cwd = Path.cwd()
            try:
                os.chdir(root)
                with mock.patch.object(build_site.subprocess, "run") as run_mock:
                    build_site.run_zensical_build(".venv/bin/zensical", Path("work/en/zensical.toml"))
                    expected_cfg = cfg.resolve()
                    run_mock.assert_called_once_with(
                        [str(fake_bin.resolve()), "build", "--clean", "-f", str(expected_cfg)],
                        cwd=expected_cfg.parent,
                        check=True,
                    )
            finally:
                os.chdir(previous_cwd)

    def test_stage_locale_docs_rejects_source_symlinks(self) -> None:
        with tempfile.TemporaryDirectory() as tmp:
            root = Path(tmp)
            outside = root / "repo-docs"
            outside.mkdir()
            secret = outside / "internal.md"
            secret.write_text("SECRET_INTERNAL_DOC\n", encoding="utf-8")

            docs_src = root / "docs"
            (docs_src / "assets").mkdir(parents=True)
            (docs_src / "index.md").write_text("# Home\n", encoding="utf-8")
            (docs_src / "assets" / "leak.txt").symlink_to(secret)

            with self.assertRaises(ValueError):
                build_site.stage_locale_docs(docs_src, root / "staged", "en")

    def test_build_site_rejects_overlapping_out_and_work_dirs_before_touching_files(self) -> None:
        with tempfile.TemporaryDirectory() as tmp:
            root = Path(tmp)
            docs_src = root / "docs"
            docs_src.mkdir()
            (docs_src / "index.md").write_text("# Home\n", encoding="utf-8")
            (docs_src / "index.ja.md").write_text("# ホーム\n", encoding="utf-8")
            cfg = root / "zensical.toml"
            cfg.write_text(BASE_CONFIG, encoding="utf-8")
            out_dir = root / "website" / ".build"
            sentinel = out_dir / "keep.txt"
            sentinel.parent.mkdir(parents=True)
            sentinel.write_text("keep\n", encoding="utf-8")

            cases = [
                (out_dir, out_dir / "work"),
                (out_dir / "work" / "site", out_dir / "work"),
                (out_dir, out_dir),
                (out_dir, root / "website" / "." / ".build" / "work"),
            ]
            for case_out, case_work in cases:
                with self.subTest(out_dir=case_out, work_dir=case_work):
                    with mock.patch.object(build_site, "run_zensical_build") as run_mock:
                        with self.assertRaises(ValueError):
                            build_site.build_site(
                                docs_src=docs_src, config_path=cfg, out_dir=case_out, work_dir=case_work
                            )
                        run_mock.assert_not_called()
                    self.assertTrue(sentinel.is_file())
                    self.assertFalse((out_dir / "work").exists())

    def test_build_site_allows_sibling_out_and_work_dirs(self) -> None:
        def fake_build(_zensical_bin: str, config_file: Path) -> None:
            site = config_file.parent / "site"
            site.mkdir()
            (site / "index.html").write_text("<h1>ok</h1>", encoding="utf-8")

        with tempfile.TemporaryDirectory() as tmp:
            root = Path(tmp)
            docs_src = root / "docs"
            docs_src.mkdir()
            (docs_src / "index.md").write_text("# Home\n", encoding="utf-8")
            (docs_src / "index.ja.md").write_text("# ホーム\n", encoding="utf-8")
            cfg = root / "zensical.toml"
            cfg.write_text(BASE_CONFIG, encoding="utf-8")
            out_dir = root / ".build" / "site"
            work_dir = root / ".build" / "work"

            with mock.patch.object(build_site, "run_zensical_build", side_effect=fake_build):
                build_site.build_site(docs_src=docs_src, config_path=cfg, out_dir=out_dir, work_dir=work_dir)
            self.assertTrue((out_dir / "index.html").is_file())
            self.assertTrue((out_dir / "ja" / "index.html").is_file())

    def test_mount_api_docs_copies_into_api_subdir(self) -> None:
        with tempfile.TemporaryDirectory() as tmp:
            root = Path(tmp)
            api_src = root / "rustdoc"
            site_out = root / "site"
            api_src.mkdir()
            site_out.mkdir()
            (api_src / "index.html").write_text("<h1>API</h1>", encoding="utf-8")

            build_site.mount_api_docs(api_src, site_out)
            self.assertTrue((site_out / "api" / "index.html").is_file())

    @unittest.skipUnless(shutil.which("zensical"), "zensical CLI not installed in current PATH")
    def test_end_to_end_zensical_build_excludes_wip_canary_and_renders_copyright(self) -> None:
        canary = "WIP_CANARY_DO_NOT_PUBLISH_7391"
        with tempfile.TemporaryDirectory() as tmp:
            root = Path(tmp)
            docs_src = root / "docs"
            shutil.copytree(build_site.DEFAULT_DOCS_SRC, docs_src)
            (docs_src / "wip").mkdir(parents=True, exist_ok=True)
            (docs_src / "wip" / "draft.md").write_text(f"# Draft\n\n{canary}\n", encoding="utf-8")
            (docs_src / "wip" / "draft.ja.md").write_text(f"# 下書き\n\n{canary}\n", encoding="utf-8")
            cfg = root / "zensical.toml"
            cfg.write_text(build_site.DEFAULT_CONFIG.read_text(encoding="utf-8"), encoding="utf-8")
            out_dir = root / "site"
            work_dir = root / "work"

            build_site.build_site(docs_src=docs_src, config_path=cfg, out_dir=out_dir, work_dir=work_dir)
            report = verify_site.verify_site(out_dir, canaries=[canary])
            self.assertTrue(report.passed, msg=report.to_dict())
            self.assertEqual(report.isolation.leaked_html, [])
            self.assertEqual(report.isolation.leaked_search, [])
            self.assertEqual(report.broken_links, [])
            self.assertIn(EXPECTED_COPYRIGHT, (out_dir / "index.html").read_text(encoding="utf-8"))
            self.assertIn(EXPECTED_COPYRIGHT, (out_dir / "ja" / "index.html").read_text(encoding="utf-8"))
            en_notice = f"{EXPECTED_COPYRIGHT}<br>Hosting supported by IDEO PLUS LLC"
            ja_notice = f"{EXPECTED_COPYRIGHT}<br>ホスティング支援: IDEO PLUS LLC"
            for page in sorted(out_dir.rglob("*.html")):
                rel = page.relative_to(out_dir)
                expected, other = (ja_notice, en_notice) if rel.parts[0] == "ja" else (en_notice, ja_notice)
                body = page.read_text(encoding="utf-8")
                self.assertIn(expected, body, msg=str(rel))
                self.assertNotIn(other, body, msg=str(rel))


if __name__ == "__main__":
    unittest.main()
