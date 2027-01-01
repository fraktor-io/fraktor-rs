"""The text that `license_headers.py --apply` gives one file, and why it refuses (#4168)."""

from header_core import (
    ANY_SPDX_TOKEN,
    HeaderError,
    apply_header,
    header_notice_hash,
    header_notice_lines,
    parse_header,
    remove_header,
)
from original_apache import original_apache
from provenance import carries_lightbend, has_text_evidence

UNPROVEN = (
    "nothing in the file ties it to Pekko, so it gets no Lightbend notice. Original code: add a row to "
    "docs/design/original-apache.tsv and use --kind original-apache. A port: name its upstream file with --source"
)


def original_text(provenance, rel, text, digest):
    """`text` with the reviewed original header, also in place of a Pekko notice that it got by mistake."""
    parsed = parse_header(text)
    if digest is None or parsed.state != "APACHE":
        return original_apache(text, digest)
    new_text = original_apache(remove_header(text)[0], digest)
    if not provenance.may_leave_pekko([provenance.working(rel, text)], header_notice_lines(parsed)):
        raise HeaderError("origin-conflict", "the file or its notice shows an upstream origin")
    return new_text


def renoticed_text(provenance, rel, text, notice_lines):
    """`text` with the notice of its ASF-only upstream file in place of a wrong Lightbend one."""
    parsed = parse_header(text)
    before = header_notice_lines(parsed)
    if parsed.state != "APACHE" or before == notice_lines:
        return text
    if not carries_lightbend(before):
        refusal = "the file has another notice, and only a wrong Lightbend one is replaced"
    elif carries_lightbend(notice_lines):
        refusal = "--source names an upstream file under a Lightbend copyright of other years"
    else:
        refusal = provenance.lightbend_refusal([provenance.working(rel, text)], before, notice_lines)
    if refusal:
        raise HeaderError("notice-conflict", refusal)
    return remove_header(text)[0]


def pekko_text(provenance, rel, text, notice_lines, allowed):
    if notice_lines is not None:
        text = renoticed_text(provenance, rel, text, notice_lines)
    new_text = apply_header(text, "pekko", notice_lines=notice_lines, allowed_external=allowed)
    if notice_lines is None and new_text != text and not has_text_evidence(provenance.repo, rel, text):
        raise HeaderError("origin-unproven", UNPROVEN)
    return new_text


def has_header(text, spdx, expected_hash, allowed):
    """ファイルが、その SPDX の式と表示のハッシュのヘッダーを既に持つか。

    一覧が今のヘッダーの表示を引き継いだ行（`原典ファイル` が空でハッシュだけある行）は、
    表示を原典から描き直せない。既に同じヘッダーがあれば、描き直さずにそのまま残す。
    """
    try:
        parsed = parse_header(text, allowed_external=allowed)
    except HeaderError:
        return False
    if ANY_SPDX_TOKEN.search(parsed.body):
        raise HeaderError("duplicate-spdx", "body already contains SPDX-License-Identifier:")
    return parsed.spdx == spdx and header_notice_hash(text) == expected_hash


def error_code(exc):
    if isinstance(exc, HeaderError):
        return exc.code
    if isinstance(exc, ImportError):
        return "missing-dependency"
    return "missing-file" if isinstance(exc, FileNotFoundError) else "upstream-source"
