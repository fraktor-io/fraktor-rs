#!/usr/bin/env python3
# SPDX-License-Identifier: Apache-2.0
"""Whitelist staging and dual-locale Zensical build script (EN at /, JA at /ja/)."""

from __future__ import annotations

import argparse
import re
import shutil
import subprocess
import sys
import time
import tomllib
from pathlib import Path

WEBSITE_DIR = Path(__file__).resolve().parent.parent
DEFAULT_DOCS_SRC = WEBSITE_DIR / "docs"
DEFAULT_CONFIG = WEBSITE_DIR / "zensical.toml"
DEFAULT_WORK_DIR = WEBSITE_DIR / ".build" / "work"
DEFAULT_OUT_DIR = WEBSITE_DIR / ".build" / "site"

WHITELIST_DOC_LAYERS: tuple[str, ...] = ("common", "user", "dev")
WHITELIST_STATIC_DIRS: tuple[str, ...] = ("assets",)
JA_NAV_LABELS: dict[str, str] = {"Home": "ホーム"}

INLINE_LINK_RE = re.compile(r'(\[[^\]]+\]\()([^)\s#]+?)(#[^)\s]+)?(\s+(?:"[^"]*"|\'[^\']*\'|\([^)]*\)))?(\))')
REF_LINK_DEF_RE = re.compile(
    r'^([ \t]{0,3}\[[^\]]+\]:[ \t]*<?)([^\s>#]+?)(#[^\s>]+)?(>?(?:[ \t]+(?:"[^"]*"|\'[^\']*\'|\([^)]*\)))?[ \t]*)$',
    re.MULTILINE,
)
FENCE_RE = re.compile(r"^[ \t]{0,3}(`{3,}|~{3,})")
INLINE_CODE_RE = re.compile(r"(`+)(?!`)(.+?)(?<!`)\1")
SITE_URL_RE = re.compile(r'^(site_url\s*=\s*")([^"]+)(")$', re.MULTILINE)
THEME_LANG_RE = re.compile(r'^(language\s*=\s*")en(")$', re.MULTILINE)


def normalize_rel_path(rel_dir: Path, target: str) -> str:
    """Resolve relative Markdown link segments against `rel_dir`."""
    resolved = (rel_dir / target).as_posix()
    parts: list[str] = []
    for part in resolved.split("/"):
        if part in ("", "."):
            continue
        if part == "..":
            if parts:
                parts.pop()
        else:
            parts.append(part)
    return "/".join(parts)


def _cross_locale_url(stem: str, locale_prefix: str) -> str:
    parts = [part for part in stem.split("/") if part]
    if parts and parts[-1] in ("index", "README"):
        parts.pop()
    if not parts:
        return f"{locale_prefix}/"
    return f"{locale_prefix}/{'/'.join(parts)}/"


def _replace_filename(target: str, new_name: str) -> str:
    slash = target.rfind("/")
    return f"{target[: slash + 1]}{new_name}" if slash >= 0 else new_name


def _rewrite_link_target(target: str, rel_dir: Path, lang: str) -> str | None:
    """Return the rewritten link target for `lang`, or `None` if unchanged."""
    if target.startswith(("http://", "https://", "//", "/", "mailto:")):
        return None
    if not target.endswith(".md"):
        return None

    norm = normalize_rel_path(rel_dir, target)
    if lang == "en":
        if norm.endswith(".ja.md"):
            return _cross_locale_url(norm[:-6], "/ja")
        if norm == "README.md" or norm.endswith("/README.md"):
            return _replace_filename(target, "index.md")
        return None

    if norm.endswith(".ja.md"):
        if norm == "README.ja.md" or norm.endswith("/README.ja.md"):
            return _replace_filename(target, "index.md")
        return f"{target[:-6]}.md"

    return _cross_locale_url(norm[:-3], "")


def _rewrite_prose_segment(segment: str, rel_dir: Path, lang: str) -> str:
    def replace_inline(match: re.Match[str]) -> str:
        prefix, target, anchor, title, suffix = match.groups()
        rewritten = _rewrite_link_target(target, rel_dir, lang)
        if rewritten is None:
            return match.group(0)
        return f"{prefix}{rewritten}{anchor or ''}{title or ''}{suffix}"

    def replace_ref(match: re.Match[str]) -> str:
        prefix, target, anchor, suffix = match.groups()
        rewritten = _rewrite_link_target(target, rel_dir, lang)
        if rewritten is None:
            return match.group(0)
        return f"{prefix}{rewritten}{anchor or ''}{suffix}"

    updated = INLINE_LINK_RE.sub(replace_inline, segment)
    return REF_LINK_DEF_RE.sub(replace_ref, updated)


def _rewrite_line_outside_inline_code(line: str, rel_dir: Path, lang: str) -> str:
    out: list[str] = []
    pos = 0
    for match in INLINE_CODE_RE.finditer(line):
        if match.start() > pos:
            out.append(_rewrite_prose_segment(line[pos : match.start()], rel_dir, lang))
        out.append(match.group(0))
        pos = match.end()
    if pos < len(line):
        out.append(_rewrite_prose_segment(line[pos:], rel_dir, lang))
    return "".join(out)


def rewrite_markdown_links(text: str, rel_dir: Path, lang: str) -> str:
    """Rewrite GitHub-native relative `.md` and `.ja.md` links outside code blocks and inline code."""
    if lang not in ("en", "ja"):
        raise ValueError(f"Unsupported locale: {lang}")

    out_lines: list[str] = []
    fence_char: str | None = None
    fence_len = 0

    for line in text.splitlines(keepends=True):
        fence_match = FENCE_RE.match(line)
        if fence_char is None:
            if fence_match is not None:
                marker = fence_match.group(1)
                fence_char = marker[0]
                fence_len = len(marker)
                out_lines.append(line)
            else:
                out_lines.append(_rewrite_line_outside_inline_code(line, rel_dir, lang))
        else:
            out_lines.append(line)
            if (
                fence_match is not None
                and fence_match.group(1)[0] == fence_char
                and len(fence_match.group(1)) >= fence_len
                and line[fence_match.end() :].strip() == ""
            ):
                fence_char = None
                fence_len = 0

    return "".join(out_lines)


def render_locale_config(base_config_text: str, lang: str) -> str:
    """Derive the staged `zensical.toml` for `lang` from the canonical base config."""
    if lang not in ("en", "ja"):
        raise ValueError(f"Unsupported locale: {lang}")

    parsed = tomllib.loads(base_config_text)
    project = parsed.get("project")
    if not isinstance(project, dict):
        raise TypeError("Base zensical.toml must define a [project] table")
    exclude_docs = project.get("exclude_docs", "")
    if "wip/**" not in str(exclude_docs):
        raise ValueError("Base zensical.toml must set exclude_docs containing 'wip/**'")

    if lang == "en":
        return base_config_text

    def replace_site_url(match: re.Match[str]) -> str:
        base_url = match.group(2).rstrip("/")
        return f"{match.group(1)}{base_url}/ja/{match.group(3)}"

    rendered = SITE_URL_RE.sub(replace_site_url, base_config_text, count=1)
    rendered = THEME_LANG_RE.sub(r"\1ja\2", rendered, count=1)
    for en_label, ja_label in JA_NAV_LABELS.items():
        rendered = rendered.replace(f'"{en_label}" =', f'"{ja_label}" =')

    tomllib.loads(rendered)
    return rendered


def stage_locale_docs(docs_src: Path, docs_dst: Path, lang: str) -> list[Path]:
    """Stage only whitelisted files from `docs_src` into `docs_dst` for `lang`."""
    if lang not in ("en", "ja"):
        raise ValueError(f"Unsupported locale: {lang}")
    if docs_dst.exists():
        shutil.rmtree(docs_dst)
    docs_dst.mkdir(parents=True, exist_ok=True)

    staged: list[Path] = []
    index_name = "index.md" if lang == "en" else "index.ja.md"
    src_index = docs_src / index_name
    if not src_index.is_file():
        raise FileNotFoundError(f"Missing required landing page: {src_index}")

    index_text = rewrite_markdown_links(src_index.read_text(encoding="utf-8"), Path("."), lang)
    (docs_dst / "index.md").write_text(index_text, encoding="utf-8")
    staged.append(Path("index.md"))

    for layer in WHITELIST_DOC_LAYERS:
        src_layer = docs_src / layer
        if not src_layer.is_dir():
            continue
        dst_layer = docs_dst / layer
        for src_file in sorted(src_layer.rglob("*")):
            if not src_file.is_file():
                continue
            rel_sub = src_file.relative_to(src_layer)
            if src_file.suffix != ".md":
                out_path = dst_layer / rel_sub
                out_path.parent.mkdir(parents=True, exist_ok=True)
                shutil.copy2(src_file, out_path)
                staged.append(out_path.relative_to(docs_dst))
                continue

            is_ja = src_file.name.endswith(".ja.md")
            if (lang == "en" and is_ja) or (lang == "ja" and not is_ja):
                continue
            out_rel = rel_sub.with_name(rel_sub.name[:-6] + ".md") if is_ja else rel_sub
            out_path = dst_layer / out_rel
            out_path.parent.mkdir(parents=True, exist_ok=True)
            rewritten = rewrite_markdown_links(src_file.read_text(encoding="utf-8"), Path(layer) / rel_sub.parent, lang)
            out_path.write_text(rewritten, encoding="utf-8")
            staged.append(out_path.relative_to(docs_dst))

    for static_dir in WHITELIST_STATIC_DIRS:
        src_static = docs_src / static_dir
        if not src_static.is_dir():
            continue
        for asset in sorted(src_static.rglob("*")):
            if not asset.is_file():
                continue
            rel_asset = asset.relative_to(docs_src)
            dst_asset = docs_dst / rel_asset
            dst_asset.parent.mkdir(parents=True, exist_ok=True)
            shutil.copy2(asset, dst_asset)
            staged.append(rel_asset)

    return sorted(staged)


def mount_api_docs(api_src: Path, site_out: Path) -> None:
    """Mount prebuilt rustdoc output under `<site_out>/api/`."""
    if not api_src.is_dir():
        raise FileNotFoundError(f"API documentation directory does not exist: {api_src}")
    api_dst = site_out / "api"
    if api_dst.exists():
        shutil.rmtree(api_dst)
    shutil.copytree(api_src, api_dst)


def run_zensical_build(zensical_bin: str, config_file: Path) -> None:
    """Execute `zensical build --clean` for a staged locale directory."""
    resolved_config = config_file.resolve()
    subprocess.run(
        [zensical_bin, "build", "--clean", "-f", str(resolved_config)], cwd=resolved_config.parent, check=True
    )


def build_site(
    docs_src: Path,
    config_path: Path,
    out_dir: Path,
    work_dir: Path,
    with_api: Path | None = None,
    zensical_bin: str = "zensical",
) -> dict[str, float]:
    """Stage EN and JA trees, build both with Zensical, and assemble the merged site."""
    base_config_text = config_path.read_text(encoding="utf-8")
    if out_dir.exists():
        shutil.rmtree(out_dir)

    t0 = time.perf_counter()
    locale_cfgs: dict[str, Path] = {}
    for lang in ("en", "ja"):
        locale_work = work_dir / lang
        stage_locale_docs(docs_src, locale_work / "docs", lang)
        cfg_path = locale_work / "zensical.toml"
        cfg_path.write_text(render_locale_config(base_config_text, lang), encoding="utf-8")
        locale_cfgs[lang] = cfg_path
    t_stage = time.perf_counter()

    run_zensical_build(zensical_bin, locale_cfgs["en"])
    t_en = time.perf_counter()
    run_zensical_build(zensical_bin, locale_cfgs["ja"])
    t_ja = time.perf_counter()

    shutil.copytree(locale_cfgs["en"].parent / "site", out_dir)
    shutil.copytree(locale_cfgs["ja"].parent / "site", out_dir / "ja")
    if with_api is not None:
        mount_api_docs(with_api, out_dir)
    t_merge = time.perf_counter()

    return {
        "stage_seconds": t_stage - t0,
        "en_seconds": t_en - t_stage,
        "ja_seconds": t_ja - t_en,
        "merge_seconds": t_merge - t_ja,
        "total_seconds": t_merge - t0,
    }


def parse_args(argv: list[str] | None = None) -> argparse.Namespace:
    """Parse CLI arguments for site builds."""
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--docs-src", type=Path, default=DEFAULT_DOCS_SRC, help="Source docs directory")
    parser.add_argument("--config", type=Path, default=DEFAULT_CONFIG, help="Base zensical.toml path")
    parser.add_argument("--out", type=Path, default=DEFAULT_OUT_DIR, help="Output directory for merged site")
    parser.add_argument("--work-dir", type=Path, default=DEFAULT_WORK_DIR, help="Staging working directory")
    parser.add_argument("--with-api", type=Path, default=None, help="Optional rustdoc directory mounted at /api/")
    parser.add_argument("--zensical-bin", default="zensical", help="Zensical executable name or path")
    return parser.parse_args(argv)


def main(argv: list[str] | None = None) -> int:
    """CLI entrypoint."""
    args = parse_args(argv)
    timings = build_site(
        docs_src=args.docs_src,
        config_path=args.config,
        out_dir=args.out,
        work_dir=args.work_dir,
        with_api=args.with_api,
        zensical_bin=args.zensical_bin,
    )
    print(
        "Zensical build OK: "
        f"stage={timings['stage_seconds']:.3f}s "
        f"en={timings['en_seconds']:.3f}s "
        f"ja={timings['ja_seconds']:.3f}s "
        f"merge={timings['merge_seconds']:.3f}s "
        f"total={timings['total_seconds']:.3f}s"
    )
    return 0


if __name__ == "__main__":
    sys.exit(main())
