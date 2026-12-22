#!/usr/bin/env python3
# SPDX-License-Identifier: Apache-2.0
"""Machine verification for built documentation output: isolation, navigation, links, and Cloudflare Pages limits."""

from __future__ import annotations

import argparse
import json
import re
import sys
import tomllib
from collections.abc import Iterator, Sequence
from dataclasses import asdict, dataclass
from html.parser import HTMLParser
from pathlib import Path
from urllib.parse import unquote, urljoin, urlparse

SCRIPT_DIR = Path(__file__).resolve().parent
if str(SCRIPT_DIR) not in sys.path:
    sys.path.insert(0, str(SCRIPT_DIR))

from build_site import DEFAULT_CONFIG, DEFAULT_DOCS_SRC

CLOUDFLARE_MAX_FILES = 20_000
CLOUDFLARE_WARN_FILES = 16_000
CLOUDFLARE_MAX_FILE_BYTES = 25 * 1024 * 1024  # 26,214,400 bytes

FORBIDDEN_PATTERNS: tuple[str, ...] = (
    r"(^|/)design/",
    r"(^|/)goals/",
    r"(^|/)baseline/",
    r"(^|/)verification/",
    r"(^|/)decisions/",
    r"^(ja/)?pekko-differences/",
    r"(^|/)ledger/",
    r"(^|/)dev/wip/",
    r"(^|/)wip/",
    r"issue-\d+",
)
FORBIDDEN_RE = re.compile("|".join(FORBIDDEN_PATTERNS), re.IGNORECASE)
SEARCH_INDEX_FILENAMES: frozenset[str] = frozenset({"search.json", "search_index.json"})
IGNORED_HREF_PREFIXES: tuple[str, ...] = ("http://", "https://", "mailto:", "javascript:", "tel:", "#")


class LinkExtractor(HTMLParser):
    """Extract `href` attributes from anchor tags."""

    def __init__(self) -> None:
        super().__init__()
        self.hrefs: list[str] = []

    def handle_starttag(self, tag: str, attrs: list[tuple[str, str | None]]) -> None:
        if tag != "a":
            return
        for key, value in attrs:
            if key == "href" and value:
                self.hrefs.append(value)


@dataclass(frozen=True)
class IsolationReport:
    """Result of HTML and search-index isolation verification."""

    html_files_checked: int
    search_files_checked: list[str]
    search_entries_checked: int
    leaked_html: list[str]
    leaked_search: list[tuple[str, str]]


@dataclass(frozen=True)
class OversizedFile:
    """A single file exceeding the Cloudflare Pages per-file size limit."""

    path: str
    size_bytes: int


@dataclass(frozen=True)
class CloudflareLimitsReport:
    """Result of Cloudflare Pages file-count and file-size checks."""

    total_files: int
    max_files: int
    warn_files: int
    max_file_bytes: int
    oversized_files: list[OversizedFile]
    warnings: list[str]
    errors: list[str]


@dataclass(frozen=True)
class SiteVerificationReport:
    """Combined verification result for a built static documentation site."""

    site_dir: str
    isolation: IsolationReport
    pages_missing_from_nav: list[str]
    broken_links: list[tuple[str, str]]
    cloudflare: CloudflareLimitsReport

    @property
    def passed(self) -> bool:
        return (
            not self.isolation.leaked_html
            and not self.isolation.leaked_search
            and not self.pages_missing_from_nav
            and not self.broken_links
            and not self.cloudflare.errors
        )

    def to_dict(self) -> dict[str, object]:
        payload = asdict(self)
        payload["passed"] = self.passed
        return payload


def _extract_search_items(data: object) -> list[dict[str, object]]:
    if isinstance(data, dict):
        items = data.get("items", data.get("docs", []))
        return [item for item in items if isinstance(item, dict)] if isinstance(items, list) else []
    if isinstance(data, list):
        return [item for item in data if isinstance(item, dict)]
    return []


def check_isolation(site_dir: Path, canaries: Sequence[str] = ()) -> IsolationReport:
    """Check non-`/api/` HTML files and search indexes for forbidden paths or canary tokens."""
    leaked_html: list[str] = []
    html_count = 0
    for html_file in sorted(site_dir.rglob("*.html")):
        rel = html_file.relative_to(site_dir).as_posix()
        if rel.startswith("api/"):
            continue
        html_count += 1
        if FORBIDDEN_RE.search(rel):
            leaked_html.append(rel)
        body = html_file.read_text(encoding="utf-8", errors="ignore")
        for token in canaries:
            if token and token in body:
                leaked_html.append(f"{rel} (canary:{token})")

    leaked_search: list[tuple[str, str]] = []
    search_files_checked: list[str] = []
    search_entries_checked = 0

    for json_file in sorted(site_dir.rglob("*.json")):
        if json_file.name not in SEARCH_INDEX_FILENAMES:
            continue
        rel_json = json_file.relative_to(site_dir).as_posix()
        if rel_json.startswith("api/"):
            continue
        search_files_checked.append(rel_json)
        raw_text = json_file.read_text(encoding="utf-8")
        for token in canaries:
            if token and token in raw_text:
                leaked_search.append((rel_json, f"canary:{token}"))

        parsed = json.loads(raw_text)
        for item in _extract_search_items(parsed):
            location = str(item.get("location", ""))
            title = str(item.get("title", ""))
            search_entries_checked += 1
            if FORBIDDEN_RE.search(location) or FORBIDDEN_RE.search(title):
                leaked_search.append((rel_json, location or title))

    return IsolationReport(
        html_files_checked=html_count,
        search_files_checked=search_files_checked,
        search_entries_checked=search_entries_checked,
        leaked_html=leaked_html,
        leaked_search=leaked_search,
    )


def _nav_pages(entry: object) -> Iterator[str]:
    if isinstance(entry, str):
        yield entry
    elif isinstance(entry, dict):
        for value in entry.values():
            yield from _nav_pages(value)
    elif isinstance(entry, list):
        for item in entry:
            yield from _nav_pages(item)


def check_navigation(docs_src: Path, config_path: Path) -> list[str]:
    """Return source pages outside `wip/` that the configured navigation does not list.

    The navigation lists English paths, and the build applies it to both languages, so a
    `*.ja.md` page is covered by the entry of its English counterpart.
    """
    config = tomllib.loads(config_path.read_text(encoding="utf-8"))
    listed = set(_nav_pages(config["project"]["nav"]))
    pages = sorted(path.relative_to(docs_src) for path in docs_src.rglob("*.md"))
    return [
        page.as_posix()
        for page in pages
        if page.parts[0] != "wip" and page.as_posix().removesuffix(".md").removesuffix(".ja") + ".md" not in listed
    ]


def check_internal_links(site_dir: Path, check_api: bool = False) -> list[tuple[str, str]]:
    """Verify all internal HTML links outside `/api/` resolve to existing files."""
    broken: list[tuple[str, str]] = []
    for html_file in sorted(site_dir.rglob("*.html")):
        rel_html = html_file.relative_to(site_dir)
        if rel_html.parts[0] == "api":
            continue
        parser = LinkExtractor()
        parser.feed(html_file.read_text(encoding="utf-8", errors="ignore"))
        page_url = "/" + rel_html.as_posix()
        for href in parser.hrefs:
            if href.startswith(IGNORED_HREF_PREFIXES):
                continue
            parsed_href = urlparse(href)
            if parsed_href.scheme or parsed_href.netloc:
                continue
            target_url = urljoin(page_url, href)
            parsed = urlparse(target_url)
            if parsed.scheme or parsed.netloc:
                continue
            decoded_path = unquote(parsed.path)
            if decoded_path.startswith("/api/") and not check_api:
                continue
            fs_path = site_dir / decoded_path.lstrip("/")
            if fs_path.is_dir():
                fs_path = fs_path / "index.html"
            if not fs_path.is_file():
                broken.append((page_url, href))
    return broken


def check_cloudflare_limits(
    site_dir: Path,
    max_files: int = CLOUDFLARE_MAX_FILES,
    warn_files: int = CLOUDFLARE_WARN_FILES,
    max_file_bytes: int = CLOUDFLARE_MAX_FILE_BYTES,
) -> CloudflareLimitsReport:
    """Verify Cloudflare Pages file-count and single-file size limits."""
    total_files = 0
    oversized: list[OversizedFile] = []

    for path in sorted(site_dir.rglob("*")):
        if not path.is_file():
            continue
        total_files += 1
        size_bytes = path.stat().st_size
        if size_bytes > max_file_bytes:
            oversized.append(OversizedFile(path=path.relative_to(site_dir).as_posix(), size_bytes=size_bytes))

    warnings: list[str] = []
    errors: list[str] = []
    if total_files > max_files:
        errors.append(f"Total file count {total_files} exceeds Cloudflare Pages limit of {max_files}")
    elif total_files > warn_files:
        warnings.append(
            f"Total file count {total_files} exceeds warning threshold of {warn_files} (hard limit: {max_files})"
        )

    for entry in oversized:
        errors.append(
            f"File '{entry.path}' is {entry.size_bytes} bytes, exceeding Cloudflare Pages limit of {max_file_bytes} bytes"
        )

    return CloudflareLimitsReport(
        total_files=total_files,
        max_files=max_files,
        warn_files=warn_files,
        max_file_bytes=max_file_bytes,
        oversized_files=oversized,
        warnings=warnings,
        errors=errors,
    )


def verify_site(
    site_dir: Path,
    canaries: Sequence[str] = (),
    check_api: bool = False,
    docs_src: Path = DEFAULT_DOCS_SRC,
    config_path: Path = DEFAULT_CONFIG,
    max_files: int = CLOUDFLARE_MAX_FILES,
    warn_files: int = CLOUDFLARE_WARN_FILES,
    max_file_bytes: int = CLOUDFLARE_MAX_FILE_BYTES,
) -> SiteVerificationReport:
    """Run all static site verification checks and return a structured report."""
    if not site_dir.is_dir():
        raise FileNotFoundError(f"Built site directory does not exist: {site_dir}")

    isolation = check_isolation(site_dir, canaries=canaries)
    pages_missing_from_nav = check_navigation(docs_src, config_path)
    broken_links = check_internal_links(site_dir, check_api=check_api)
    cloudflare = check_cloudflare_limits(
        site_dir, max_files=max_files, warn_files=warn_files, max_file_bytes=max_file_bytes
    )
    return SiteVerificationReport(
        site_dir=str(site_dir),
        isolation=isolation,
        pages_missing_from_nav=pages_missing_from_nav,
        broken_links=broken_links,
        cloudflare=cloudflare,
    )


def parse_args(argv: list[str] | None = None) -> argparse.Namespace:
    """Parse CLI arguments for site verification."""
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("site_dir", type=Path, help="Built static site directory to verify")
    parser.add_argument("--canary", action="append", default=[], help="Canary token that must not appear in output")
    parser.add_argument("--check-api", action="store_true", help="Also verify links targeting /api/")
    parser.add_argument("--max-files", type=int, default=CLOUDFLARE_MAX_FILES, help="Hard file-count limit")
    parser.add_argument("--warn-files", type=int, default=CLOUDFLARE_WARN_FILES, help="File-count warning threshold")
    parser.add_argument(
        "--max-file-bytes", type=int, default=CLOUDFLARE_MAX_FILE_BYTES, help="Hard per-file byte limit"
    )
    parser.add_argument("--json", action="store_true", help="Emit full verification report as JSON")
    return parser.parse_args(argv)


def main(argv: list[str] | None = None) -> int:
    """CLI entrypoint."""
    args = parse_args(argv)
    report = verify_site(
        site_dir=args.site_dir,
        canaries=args.canary,
        check_api=args.check_api,
        max_files=args.max_files,
        warn_files=args.warn_files,
        max_file_bytes=args.max_file_bytes,
    )

    if args.json:
        print(json.dumps(report.to_dict(), ensure_ascii=False, indent=2))
    else:
        for warning in report.cloudflare.warnings:
            print(f"WARNING: {warning}", file=sys.stderr)
        status = "PASS" if report.passed else "FAIL"
        print(
            f"verify_site: {status} "
            f"(html={report.isolation.html_files_checked}, "
            f"search_entries={report.isolation.search_entries_checked}, "
            f"leaked_html={len(report.isolation.leaked_html)}, "
            f"leaked_search={len(report.isolation.leaked_search)}, "
            f"missing_from_nav={len(report.pages_missing_from_nav)}, "
            f"broken_links={len(report.broken_links)}, "
            f"total_files={report.cloudflare.total_files})"
        )
        for leak in report.isolation.leaked_html:
            print(f"ERROR: leaked HTML: {leak}", file=sys.stderr)
        for search_file, detail in report.isolation.leaked_search:
            print(f"ERROR: leaked search entry in {search_file}: {detail}", file=sys.stderr)
        for page in report.pages_missing_from_nav:
            print(f"ERROR: page missing from nav in website/zensical.toml: {page}", file=sys.stderr)
        for page_url, href in report.broken_links:
            print(f"ERROR: broken internal link on {page_url}: {href}", file=sys.stderr)
        for error in report.cloudflare.errors:
            print(f"ERROR: {error}", file=sys.stderr)

    return 0 if report.passed else 1


if __name__ == "__main__":
    sys.exit(main())
