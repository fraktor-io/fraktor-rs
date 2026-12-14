#!/usr/bin/env python3
# SPDX-License-Identifier: Apache-2.0
"""Unit tests for website/scripts/build_site.py."""

from __future__ import annotations

import shutil
import sys
import tempfile
import tomllib
import unittest
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parent))

import build_site
import verify_site

BASE_CONFIG = """\
[project]
site_name = "fraktor-rs"
site_url = "https://docs.fraktor.io/"
docs_dir = "docs"
site_dir = "site"
exclude_docs = "wip/**"
extra_javascript = ["assets/lang-switch.js"]

nav = [
  { "Home" = "index.md" },
]

[project.theme]
language = "en"
"""


class RewriteMarkdownLinksTests(unittest.TestCase):
    def test_en_rewrites_ja_and_readme_links_and_preserves_anchors(self) -> None:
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
                "[日本語](/ja/user/index/)",
                "[日本語ガイド](/ja/user/guide/#overview)",
                "[Root](index.md#top)",
                "[Sibling](next.md#step-1)",
                "[External](https://example.com/page.md#frag)",
                "[Asset](assets/diagram.png)",
            ],
        )

    def test_en_root_index_link_to_ja_index(self) -> None:
        self.assertEqual(
            build_site.rewrite_markdown_links("[日本語](index.ja.md#top)", Path("."), "en"), "[日本語](/ja/#top)"
        )

    def test_ja_rewrites_same_locale_and_cross_locale_links(self) -> None:
        text = (
            "[English](../index.md#top)\n"
            "[English Guide](guide.md#details)\n"
            "[ホーム](../index.ja.md#start)\n"
            "[次へ](next.ja.md#section)"
        )
        rewritten = build_site.rewrite_markdown_links(text, Path("user"), "ja")
        self.assertEqual(
            rewritten.splitlines(),
            [
                "[English](/#top)",
                "[English Guide](/user/guide/#details)",
                "[ホーム](index.md#start)",
                "[次へ](next.md#section)",
            ],
        )


class LocaleConfigTests(unittest.TestCase):
    def test_render_locale_config_sets_ja_url_language_and_nav(self) -> None:
        rendered = build_site.render_locale_config(BASE_CONFIG, "ja")
        parsed = tomllib.loads(rendered)
        self.assertEqual(parsed["project"]["site_url"], "https://docs.fraktor.io/ja/")
        self.assertEqual(parsed["project"]["theme"]["language"], "ja")
        self.assertEqual(parsed["project"]["nav"], [{"ホーム": "index.md"}])

    def test_render_locale_config_rejects_missing_wip_exclusion(self) -> None:
        bad_config = BASE_CONFIG.replace('exclude_docs = "wip/**"', 'exclude_docs = ""')
        with self.assertRaises(ValueError):
            build_site.render_locale_config(bad_config, "en")


class WhitelistStagingTests(unittest.TestCase):
    def test_stage_locale_docs_excludes_wip_canary_and_unknown_dirs(self) -> None:
        canary = "WIP_CANARY_DO_NOT_PUBLISH_7391"
        with tempfile.TemporaryDirectory() as tmp:
            root = Path(tmp)
            docs_src = root / "docs"
            (docs_src / "wip").mkdir(parents=True)
            (docs_src / "design").mkdir(parents=True)
            (docs_src / "user").mkdir(parents=True)
            (docs_src / "assets").mkdir(parents=True)

            (docs_src / "index.md").write_text("# Home\n[日本語](index.ja.md)\n", encoding="utf-8")
            (docs_src / "index.ja.md").write_text("# ホーム\n[English](index.md)\n", encoding="utf-8")
            (docs_src / "user" / "guide.md").write_text("# Guide\n", encoding="utf-8")
            (docs_src / "user" / "guide.ja.md").write_text("# ガイド\n", encoding="utf-8")
            (docs_src / "assets" / "lang-switch.js").write_text("// ok\n", encoding="utf-8")
            (docs_src / "wip" / "secret.md").write_text(f"# WIP\n{canary}\n", encoding="utf-8")
            (docs_src / "wip" / "secret.ja.md").write_text(f"# WIP JA\n{canary}\n", encoding="utf-8")
            (docs_src / "design" / "internal.md").write_text(f"# Internal\n{canary}\n", encoding="utf-8")

            for lang in ("en", "ja"):
                dst = root / "staged" / lang
                staged = build_site.stage_locale_docs(docs_src, dst, lang)
                rel_paths = [p.as_posix() for p in staged]
                self.assertEqual(rel_paths, ["assets/lang-switch.js", "index.md", "user/guide.md"])
                for rel in staged:
                    content = (dst / rel).read_text(encoding="utf-8")
                    self.assertNotIn(canary, content)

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
    def test_end_to_end_zensical_build_excludes_wip_canary_from_html_and_search(self) -> None:
        canary = "WIP_CANARY_DO_NOT_PUBLISH_7391"
        with tempfile.TemporaryDirectory() as tmp:
            root = Path(tmp)
            docs_src = root / "docs"
            (docs_src / "wip").mkdir(parents=True)
            (docs_src / "assets").mkdir(parents=True)
            (docs_src / "index.md").write_text("# Home\n\nEnglish | [日本語](index.ja.md)\n", encoding="utf-8")
            (docs_src / "index.ja.md").write_text("# ホーム\n\n[English](index.md) | 日本語\n", encoding="utf-8")
            (docs_src / "assets" / "lang-switch.js").write_text("// ok\n", encoding="utf-8")
            (docs_src / "wip" / "draft.md").write_text(f"# Draft\n\n{canary}\n", encoding="utf-8")
            (docs_src / "wip" / "draft.ja.md").write_text(f"# 下書き\n\n{canary}\n", encoding="utf-8")
            cfg = root / "zensical.toml"
            cfg.write_text(BASE_CONFIG, encoding="utf-8")
            out_dir = root / "site"
            work_dir = root / "work"

            build_site.build_site(docs_src=docs_src, config_path=cfg, out_dir=out_dir, work_dir=work_dir)
            report = verify_site.verify_site(out_dir, canaries=[canary])
            self.assertTrue(report.passed, msg=report.to_dict())
            self.assertEqual(report.isolation.leaked_html, [])
            self.assertEqual(report.isolation.leaked_search, [])
            self.assertEqual(report.broken_links, [])


if __name__ == "__main__":
    unittest.main()
