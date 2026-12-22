#!/usr/bin/env python3
# SPDX-License-Identifier: Apache-2.0
"""Unit tests for website/scripts/verify_site.py."""

from __future__ import annotations

import json
import sys
import tempfile
import unittest
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parent))

import verify_site


def write_minimal_clean_site(site_dir: Path) -> None:
    """Create a minimal valid bilingual static site for testing."""
    (site_dir / "ja").mkdir(parents=True, exist_ok=True)
    (site_dir / "search").mkdir(parents=True, exist_ok=True)
    (site_dir / "ja" / "search").mkdir(parents=True, exist_ok=True)

    (site_dir / "index.html").write_text(
        '<html><body><a href="/ja/">日本語</a><a href="https://example.com">Ext</a></body></html>', encoding="utf-8"
    )
    (site_dir / "ja" / "index.html").write_text('<html><body><a href="/">English</a></body></html>', encoding="utf-8")
    (site_dir / "search" / "search.json").write_text(
        json.dumps({"items": [{"location": "", "title": "Home"}]}), encoding="utf-8"
    )
    (site_dir / "ja" / "search" / "search.json").write_text(
        json.dumps({"items": [{"location": "", "title": "ホーム"}]}), encoding="utf-8"
    )


class VerifySiteTests(unittest.TestCase):
    def test_clean_site_passes(self) -> None:
        with tempfile.TemporaryDirectory() as tmp:
            site = Path(tmp) / "site"
            write_minimal_clean_site(site)
            report = verify_site.verify_site(site, canaries=["WIP_CANARY_7391"])
            self.assertTrue(report.passed)
            self.assertEqual(report.isolation.html_files_checked, 2)
            self.assertEqual(report.isolation.search_entries_checked, 2)
            self.assertEqual(report.broken_links, [])
            self.assertEqual(report.cloudflare.errors, [])
            self.assertEqual(report.cloudflare.warnings, [])

    def test_detects_wip_and_repo_docs_html_leaks(self) -> None:
        with tempfile.TemporaryDirectory() as tmp:
            site = Path(tmp) / "site"
            write_minimal_clean_site(site)
            (site / "wip" / "draft").mkdir(parents=True)
            (site / "wip" / "draft" / "index.html").write_text("<html>draft</html>", encoding="utf-8")
            (site / "design" / "internal").mkdir(parents=True)
            (site / "design" / "internal" / "index.html").write_text("<html>internal</html>", encoding="utf-8")

            report = verify_site.verify_site(site)
            self.assertFalse(report.passed)
            self.assertEqual(report.isolation.leaked_html, ["design/internal/index.html", "wip/draft/index.html"])

    def test_detects_canary_in_html_and_search_index(self) -> None:
        canary = "WIP_CANARY_DO_NOT_PUBLISH_7391"
        with tempfile.TemporaryDirectory() as tmp:
            site = Path(tmp) / "site"
            write_minimal_clean_site(site)
            (site / "index.html").write_text(f"<html><body>{canary}</body></html>", encoding="utf-8")
            (site / "search" / "search.json").write_text(
                json.dumps({"items": [{"location": "wip/secret/", "title": canary}]}), encoding="utf-8"
            )

            report = verify_site.verify_site(site, canaries=[canary])
            self.assertFalse(report.passed)
            self.assertEqual(report.isolation.leaked_html, [f"index.html (canary:{canary})"])
            self.assertEqual(
                report.isolation.leaked_search,
                [("search/search.json", f"canary:{canary}"), ("search/search.json", "wip/secret/")],
            )

    def test_detects_broken_internal_link_fail_closed(self) -> None:
        with tempfile.TemporaryDirectory() as tmp:
            site = Path(tmp) / "site"
            write_minimal_clean_site(site)
            (site / "index.html").write_text(
                '<html><body><a href="/missing/page/">Broken</a></body></html>', encoding="utf-8"
            )

            report = verify_site.verify_site(site)
            self.assertFalse(report.passed)
            self.assertEqual(report.broken_links, [("/index.html", "/missing/page/")])

    def test_skips_protocol_relative_external_urls(self) -> None:
        with tempfile.TemporaryDirectory() as tmp:
            site = Path(tmp) / "site"
            write_minimal_clean_site(site)
            (site / "index.html").write_text(
                '<html><body><a href="//github.com/fraktor-io/fraktor-rs">GitHub</a></body></html>', encoding="utf-8"
            )

            report = verify_site.verify_site(site)
            self.assertTrue(report.passed)
            self.assertEqual(report.broken_links, [])

    def test_cloudflare_limits_fail_on_file_count_exceeded(self) -> None:
        with tempfile.TemporaryDirectory() as tmp:
            site = Path(tmp) / "site"
            write_minimal_clean_site(site)
            report = verify_site.verify_site(site, max_files=3, warn_files=2)
            self.assertFalse(report.passed)
            self.assertEqual(len(report.cloudflare.errors), 1)
            self.assertIn("Total file count 4 exceeds Cloudflare Pages limit of 3", report.cloudflare.errors[0])

    def test_cloudflare_limits_warn_above_warning_threshold(self) -> None:
        with tempfile.TemporaryDirectory() as tmp:
            site = Path(tmp) / "site"
            write_minimal_clean_site(site)
            report = verify_site.verify_site(site, max_files=10, warn_files=3)
            self.assertTrue(report.passed)
            self.assertEqual(len(report.cloudflare.warnings), 1)
            self.assertIn("exceeds warning threshold of 3", report.cloudflare.warnings[0])

    def test_cloudflare_limits_fail_on_oversized_single_file(self) -> None:
        with tempfile.TemporaryDirectory() as tmp:
            site = Path(tmp) / "site"
            write_minimal_clean_site(site)
            (site / "big.bin").write_bytes(b"x" * 512)
            report = verify_site.verify_site(site, max_file_bytes=256)
            self.assertFalse(report.passed)
            self.assertEqual(len(report.cloudflare.oversized_files), 1)
            self.assertEqual(report.cloudflare.oversized_files[0].path, "big.bin")
            self.assertEqual(report.cloudflare.oversized_files[0].size_bytes, 512)

    def test_fails_when_a_public_page_is_missing_from_the_navigation(self) -> None:
        with tempfile.TemporaryDirectory() as tmp:
            site = Path(tmp) / "site"
            write_minimal_clean_site(site)
            docs = Path(tmp) / "docs"
            for page in ("index", "user/listed", "user/unlisted", "extra/outside-layers"):
                for suffix in (".md", ".ja.md"):
                    path = docs / f"{page}{suffix}"
                    path.parent.mkdir(parents=True, exist_ok=True)
                    path.write_text("# Page\n", encoding="utf-8")
            (docs / "user" / "ja-only.ja.md").write_text("# Page\n", encoding="utf-8")
            (docs / "wip").mkdir()
            (docs / "wip" / "memo.md").write_text("# Memo\n", encoding="utf-8")
            config = Path(tmp) / "zensical.toml"
            config.write_text(
                '[project]\nnav = ["index.md", { "User" = [{ "Listed" = "user/listed.md" }] }]\n', encoding="utf-8"
            )

            report = verify_site.verify_site(site, docs_src=docs, config_path=config)
            self.assertFalse(report.passed)
            self.assertEqual(
                report.pages_missing_from_nav,
                [
                    "extra/outside-layers.ja.md",
                    "extra/outside-layers.md",
                    "user/ja-only.ja.md",
                    "user/unlisted.ja.md",
                    "user/unlisted.md",
                ],
            )


if __name__ == "__main__":
    unittest.main()
