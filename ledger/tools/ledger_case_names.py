#!/usr/bin/env python3
"""Case names attributed from Rust comments (issue #225).

Turns the comment block before a #[test] function into the ledger's
(heading, name) pair, and resolves that pair against the original's cases.
"""

import re

_HEADING_SECTION = re.compile(r'^---\s*"(.+)"\s*---$')
_UNDER = re.compile(r'^under\s+"(.+)"$')
_QUOTED = re.compile(r'^"([^"]+)"$')
_ONE_LINE = re.compile(r"^(.+?\s+(?:must|should)):\s*(.+)$")


def section_heading(comment):
    """Return the heading of a ``// --- "Heading" ---`` comment, or None."""
    match = _HEADING_SECTION.match(comment.strip())
    return match.group(1) if match else None


def case_from_comments(comments, *, section_heading=None, allow_bare_quoted=False):
    """Return (heading, name) attributed by a comment block, or None.

    A split form (``under "..."`` plus ``"..."``) wins over a one-line
    ``... must|should: ...`` note. A bare quoted line is attributed to the current
    section heading; without one it is ambiguous and returns None unless
    ``allow_bare_quoted`` is set.
    """
    contents = [c.strip() for c in comments]
    heading = None
    for content in contents:
        matched = _HEADING_SECTION.match(content)
        if matched:
            heading = matched.group(1)
    under = None
    quoted = None
    for content in contents:
        matched = _UNDER.match(content)
        if matched:
            under = matched.group(1)
        matched = _QUOTED.match(content)
        if matched:
            quoted = matched.group(1)
    if under is not None and quoted is not None:
        return (under, quoted)
    for content in contents:
        matched = _ONE_LINE.match(content)
        if matched:
            return (matched.group(1).strip(), matched.group(2).strip())
    if quoted is not None:
        if heading is not None:
            return (heading, quoted)
        if section_heading is not None:
            return (section_heading, quoted)
        if allow_bare_quoted:
            return (None, quoted)
    return None


def parse_case_string(case):
    """Split a ledger case string into (heading, name)."""
    if ": " in case:
        heading, name = case.split(": ", 1)
        return (heading.strip(), name.strip())
    return (None, case.strip())


def canonical_case(case, original_cases):
    """Resolve a (heading, name) pair against the original when possible."""
    heading, name = case
    if original_cases is None:
        return case
    if heading is not None:
        return case
    matches = {c for c in original_cases if c[1] == name}
    if len(matches) == 1:
        return next(iter(matches))
    return case
