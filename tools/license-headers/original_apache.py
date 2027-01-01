"""Evidence for original Rust files licensed under Apache-2.0 (#14)."""

import csv
import hashlib
import re
from pathlib import Path

import notice_render
from header_core import ANY_SPDX_TOKEN, SPDX_APACHE, HeaderError, has_c3_pekko_marker, newline_of, split_prefix
from origin_decisions import DECISIONS_DEFAULT

LEDGER = Path("docs/design/original-apache.tsv")
FIELDS = "path sha256 introduced upstream history comparison third_party".split()
LINE = "// SPDX-License-Identifier: Apache-2.0"
# Same holders and years as the head of the root NOTICE file (#3532).
PROJECT_HEADER = (
    LINE,
    "//",
    "// Copyright 2024-2026 IDEO PLUS LLC",
    "// Copyright 2026 The Fraktor Project Authors",
    "//",
    "// Licensed under the Apache License, Version 2.0. See LICENSE-APACHE and NOTICE",
    "// at the repository root.",
)
HEADERS = ((LINE,), PROJECT_HEADER)
ATTRIBUTION = re.compile(r"copyright|©|licensed (?:to|under)|lightbend|apache software foundation|SPDX-File", re.I)


def is_self_authored_row(row):
    """Whether the frozen manifest found no trace of Pekko in the file and settled on Apache-2.0 (#4168)."""
    return row.get("判定") == "自分で書いた" and row.get("付けるSPDX") == SPDX_APACHE


def read_evidence(root, decisions):
    path = root / LEDGER
    if not path.exists():
        return {}
    reserved = {target for _, target, *_ in decisions}
    manifest = root / "docs/design/issue-206-file-origin.tsv"
    if not manifest.is_file() or not (root / DECISIONS_DEFAULT).is_file():
        raise HeaderError("invalid-evidence", "missing origin manifest or decisions")
    with manifest.open(encoding="utf-8") as source:
        rows = csv.DictReader(source, delimiter="\t", quoting=csv.QUOTE_NONE)
        if not rows.fieldnames or "path" not in rows.fieldnames:
            raise HeaderError("invalid-evidence", "missing manifest path column")
        reserved.update(row["path"] for row in rows if not is_self_authored_row(row))
    evidence = {}
    with path.open(encoding="utf-8") as source:
        rows = csv.reader(source, delimiter="\t")
        if next(rows, None) != FIELDS:
            raise HeaderError("invalid-evidence", "unexpected original-apache ledger columns")
        for row in rows:
            if len(row) != len(FIELDS) or not all(value.strip() for value in row):
                raise HeaderError("invalid-evidence", f"incomplete evidence at line {rows.line_num}")
            rel, digest, introduced, upstream, history, comparison, third_party = row
            if (
                rel in reserved
                or rel in evidence
                or not rel.startswith("crates/")
                or not rel.endswith(".rs")
                or ".." in Path(rel).parts
                or Path(rel).as_posix() != rel
                or not re.fullmatch("[a-f0-9]{64}", digest)
                or not re.fullmatch("[a-f0-9]{40}", introduced)
                or upstream != notice_render.PEKKO_COMMIT
                or any(
                    value.strip().lower() in {"unknown", "pending", "n/a", "tbd", "none", "-"}
                    for value in (history, comparison)
                )
                or third_party != "none"
            ):
                raise HeaderError("invalid-evidence", f"conflicting or invalid evidence for {rel}")
            evidence[rel] = digest
    return evidence


def split_original_header(text):
    """Split `text` into its prefix, the original header it has (or None), and its body."""
    bom, shebang, rest = split_prefix(text)
    newline = newline_of(text)
    for header in HEADERS:
        block = newline.join(header) + newline * 2
        if rest.startswith(block):
            return bom + shebang, header, rest.removeprefix(block)
    return bom + shebang, None, rest


def has_project_header(text):
    return split_original_header(text)[1] == PROJECT_HEADER


def original_apache(text, digest, *, remove=False):
    """Validate the reviewed headed bytes before adding or removing the header.

    The digest covers the header, so it also says which of `HEADERS` a file without one gets.
    A header that is already there is never replaced by another one.
    """
    prefix, header, body = split_original_header(text)
    if (
        not digest
        or not body.strip()
        or ANY_SPDX_TOKEN.search(body)
        or has_c3_pekko_marker(body)
        or ATTRIBUTION.search(body)
    ):
        raise HeaderError("origin-conflict", "missing original evidence or existing attribution")
    newline = newline_of(text)
    for candidate in HEADERS if header is None else (header,):
        result = prefix + newline.join(candidate) + newline * 2 + body
        if hashlib.sha256(result.encode()).hexdigest() == digest:
            return prefix + body if remove else result
    raise HeaderError("evidence-mismatch", "file differs from the reviewed original")
