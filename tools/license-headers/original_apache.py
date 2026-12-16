"""Evidence for original Rust files licensed under Apache-2.0 (#14)."""

import csv
import hashlib
import re
from pathlib import Path

import notice_render
from header_core import ANY_SPDX_TOKEN, HeaderError, has_c3_pekko_marker, newline_of, split_prefix
from origin_decisions import DECISIONS_DEFAULT

LEDGER = Path("docs/design/original-apache.tsv")
FIELDS = "path sha256 introduced upstream history comparison third_party".split()
LINE = "// SPDX-License-Identifier: Apache-2.0"
ATTRIBUTION = re.compile(r"copyright|©|licensed (?:to|under)|lightbend|apache software foundation|SPDX-File", re.I)


def read_evidence(root, decisions):
    path = root / LEDGER
    if not path.exists():
        return {}
    reserved = {target for _, target, *_ in decisions}
    manifest = root / "docs/design/issue-206-file-origin.tsv"
    if not manifest.is_file() or not (root / DECISIONS_DEFAULT).is_file():
        raise HeaderError("invalid-evidence", "missing origin manifest or decisions")
    with manifest.open(encoding="utf-8") as source:
        rows = csv.DictReader(source, delimiter="\t")
        if not rows.fieldnames or "path" not in rows.fieldnames:
            raise HeaderError("invalid-evidence", "missing manifest path column")
        reserved.update(row["path"] for row in rows)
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


def original_apache(text, digest, *, remove=False):
    """Validate the reviewed headed bytes before adding or removing the SPDX line."""
    bom, shebang, rest = split_prefix(text)
    prefix = LINE + newline_of(text) * 2
    body = rest.removeprefix(prefix)
    if (
        not digest
        or not body.strip()
        or ANY_SPDX_TOKEN.search(body)
        or has_c3_pekko_marker(body)
        or ATTRIBUTION.search(body)
    ):
        raise HeaderError("origin-conflict", "missing original evidence or existing attribution")
    result = bom + shebang + prefix + body
    if hashlib.sha256(result.encode()).hexdigest() != digest:
        raise HeaderError("evidence-mismatch", "file differs from the reviewed original")
    return bom + shebang + body if remove else result
