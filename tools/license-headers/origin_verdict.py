"""Asks `xtask license-origin` whether a Rust file may gain, lose or keep an upstream notice (#4168).

The rules are `check_domain::license_origin` in Rust, proven in `tools/lean/tooling/LicenseOrigin.lean`.
This module only says whose notice each line shows, sends the facts, and returns the verdict. Without a
verdict it raises an error and never falls back to rules of its own.
"""

import json
import re
import subprocess
import unicodedata
from functools import lru_cache
from pathlib import Path

from header_core import DEFAULT_PEKKO_NOTICE_LINES, SPDX_APACHE, HeaderError

ROOT = Path(__file__).resolve().parents[2]
COMMAND = ("cargo", "run", "--quiet", "--locked", "--manifest-path", str(ROOT / "tools/xtask/Cargo.toml"))
VERDICTS = {
    "row": {"reserved", "free"},
    "gain": {"accepted", "unproven", "read-origin"},
    "keep": {"accepted", "evidence-lost", "source-lost", "read-provenance"},
    "original": {"accepted", "reserved-row", "other-holder", "tied-to-pekko", "read-origin"},
    "swap": {
        "accepted",
        "no-lightbend-before",
        "no-asf-notice",
        "other-notice-lost",
        "read-sources",
        "lightbend-source",
        "no-named-source",
        "other-source",
    },
}

# These patterns read a line after `_folded`, so they need no variants for case or wide letters.
SIGN = r"(?:\bcopyright\b|©|\(c\))"
COPYRIGHT_LINE = re.compile(r"\bcopyright\b(?! ownership)|©|\(c\)\s*\d")
NAMES_LIGHTBEND = re.compile(r"light[\W_]*bend|type[\W_]*safe")
# A line with nothing but the notice of Lightbend: a sign, years, the name, and its web page.
LIGHTBEND_ALONE = re.compile(
    rf"{SIGN}(?:\s*{SIGN})*\s*(?:extends event\s|since\s)?[\d\s,\u2010-\u2015-]*(?:{NAMES_LIGHTBEND.pattern})"
    r"(?:\s*,?\s*inc\b\.?)?(?:\s*<?https?://(?:www\.)?(?:lightbend|typesafe)\.com/?>?)?\s*"
)
# The Scala library, which is a third party for Pekko. The line names Lightbend as a co-owner.
SCALA_LIBRARY = "copyright epfl and lightbend, inc."
COMMENT_MARK = re.compile(r"^\s*(?://[/!]?|/\*+|\*+/?)?\s*")


class OriginVerdictError(HeaderError):
    """`xtask license-origin` gave no verdict."""

    def __init__(self, message):
        super().__init__("no-verdict", message)


def _folded(line):
    return COMMENT_MARK.sub("", unicodedata.normalize("NFKC", line)).strip().casefold()


def holder(line):
    """Whose notice the line shows: `lightbend` alone, `shared` with others, `other`, or `nobody`."""
    text = _folded(line)
    if text == SCALA_LIBRARY:
        return "other"
    if NAMES_LIGHTBEND.search(text):
        return "lightbend" if LIGHTBEND_ALONE.fullmatch(text) else "shared"
    return "other" if COPYRIGHT_LINE.search(text) else "nobody"


def names_lightbend(line):
    return holder(line) in ("lightbend", "shared")


def line_facts(notice, after=()):
    """The facts about each line of `notice`. It stays when `after` or the ASF text of Pekko has it."""
    kept = {*(after or ()), *DEFAULT_PEKKO_NOTICE_LINES}
    return [{"holder": holder(line), "stays": line in kept} for line in notice or ()]


@lru_cache(maxsize=None)
def _verdict(question):
    try:
        completed = subprocess.run(
            [*COMMAND, "-p", "xtask", "--", "license-origin"],
            input=question,
            capture_output=True,
            text=True,
            check=False,
        )
    except OSError as exc:
        raise OriginVerdictError(f"cannot run xtask license-origin: {exc}") from exc
    if completed.returncode != 0:
        raise OriginVerdictError(completed.stderr.strip() or f"xtask exited {completed.returncode}")
    try:
        return json.loads(completed.stdout)
    except json.JSONDecodeError as exc:
        raise OriginVerdictError(f"xtask printed no JSON: {exc}") from exc


def ask(question, **facts):
    """The verdict on one question. Equal questions run `xtask` once."""
    verdict = _verdict(json.dumps({"question": question, **facts}, sort_keys=True))
    if verdict not in VERDICTS[question]:
        raise OriginVerdictError(f"unknown verdict on {question}: {verdict!r}")
    return verdict


def row_fact(row):
    """What a row of the frozen manifest found, or None for a file without a row."""
    if row is None:
        return None
    return {"self_authored": row.get("判定") == "自分で書いた", "apache": row.get("付けるSPDX") == SPDX_APACHE}


def row_reserves(row):
    """Whether the frozen manifest keeps the file from becoming an original one."""
    return row is not None and ask("row", row=row_fact(row)) == "reserved"
