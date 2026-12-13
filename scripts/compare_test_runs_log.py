#!/usr/bin/env python3
# SPDX-License-Identifier: Apache-2.0
"""Reads the tests one CI run ran, from `gh run view --log`, for scripts/compare_test_runs.py.

Each test is keyed by (job, step, binary, test) and keeps its status; the
libtest summary of each binary is checked against the tests read for it.
"""

from __future__ import annotations

import re
from collections import Counter
from dataclasses import dataclass, field

# libtest prints the status right after the name, but a test's captured
# output can land between them: "test a ... [WARN] ..." and then "ok" on a
# later line, or "ok[ERROR] ..." with the output glued on.
STATUS = r"(ok|FAILED|ignored(?:, [^\[]*)?)(?:\[.*)?"
TEST_LINE = re.compile(r"^test (.+?) \.\.\. ?(.*)$")
STATUS_ONLY = re.compile(rf"^{STATUS}$")
RUNNING = re.compile(r"^\s*Running (\S+(?: \S+)?) \((.+)\)$")
DOC_TESTS = re.compile(r"^\s*Doc-tests (\S+)$")
RESULT = re.compile(r"^test result: \w+\. (\d+) passed; (\d+) failed; (\d+) ignored;")
TIMESTAMP = re.compile(r"^﻿?\d{4}-\d\d-\d\dT[\d:.]+Z ?")
DOC_LINE = re.compile(r" \(line \d+\)$")
TEST_ATTRIBUTE = re.compile(r"^\s*#\[test\]\s*$")
QUIET = "(--quiet: names not printed)"
FN_NAME = re.compile(r"^\s*(?:pub(?:\([^)]*\))? )?(?:const )?(?:async )?(?:unsafe )?fn (\$?\w+)")
BETWEEN = re.compile(r"^\s*(?:#\[.*|//.*)?$")


@dataclass(frozen=True, order=True)
class Ran:
    job: str
    step: str
    binary: str
    test: str
    status: str


@dataclass
class RunLog:
    tests: list[Ran] = field(default_factory=list)
    # (job, step, binary, parsed, summary): blocks whose parsed counts of
    # passed, failed and ignored tests differ from libtest's own "test result:"
    # line. Comparing each status, not only the total, catches a line of
    # captured output that took the place of a test's real status.
    mismatches: list[tuple[str, str, str, str, str]] = field(default_factory=list)


def binary_label(kind_and_source: str, executable: str) -> str:
    """Names a test binary the same way on Linux and Windows, without its hash."""
    source = kind_and_source.replace("\\", "/")
    stem = re.split(r"[\\/]", executable)[-1]
    stem = re.sub(r"\.exe$", "", stem)
    stem = re.sub(r"-[0-9a-f]{16}$", "", stem)
    return f"{source} [{stem}]"


def counts(summary: tuple[int, ...] | None) -> str:
    if summary is None:
        return "no test result line"
    return "{} passed, {} failed, {} ignored".format(*summary)


def normalize_status(status: str) -> str:
    return "ignored" if status.startswith("ignored") else status


@dataclass
class Block:
    """The stdout of one test binary, from "running N tests" to "test result:"."""

    tests: list[tuple[str, str]] = field(default_factory=list)
    pending: list[str] = field(default_factory=list)
    # passed, failed, ignored from "test result:"; None until that line comes.
    summary: tuple[int, int, int] | None = None


def parse_log(text: str) -> RunLog:
    """Reads `gh run view --log` output: one "job<TAB>step<TAB>timestamp line" per line.

    Cargo writes "Running <binary>" to stderr and libtest writes the tests to
    stdout, and the log does not keep their order, so a "Running" line can
    come after the tests of its binary. The n-th "Running" (or "Doc-tests")
    line of a step names the n-th block of test lines of that step.
    """
    labels: dict[tuple[str, str], list[str]] = {}
    blocks: dict[tuple[str, str], list[Block]] = {}
    open_block: dict[tuple[str, str], Block] = {}

    for raw in text.splitlines():
        parts = raw.split("\t", 2)
        if len(parts) != 3:
            continue
        job, step, rest = parts
        context = (job, step)
        line = TIMESTAMP.sub("", rest).rstrip()
        if match := RUNNING.match(line):
            labels.setdefault(context, []).append(binary_label(match.group(1), match.group(2)))
            continue
        if match := DOC_TESTS.match(line):
            labels.setdefault(context, []).append(f"doc [{match.group(1)}]")
            continue
        if re.match(r"^running \d+ tests?$", line):
            open_block[context] = Block()
            blocks.setdefault(context, []).append(open_block[context])
            continue
        block = open_block.get(context)
        if block is None:
            continue
        if match := RESULT.match(line):
            passed, failed, ignored = (int(group) for group in match.groups())
            block.summary = (passed, failed, ignored)
            del open_block[context]
            continue
        if match := TEST_LINE.match(line):
            name = DOC_LINE.sub("", match.group(1))
            if status := re.match(rf"^{STATUS}$", match.group(2)):
                block.tests.append((name, status.group(1)))
            else:
                block.pending.append(name)
            continue
        if (match := STATUS_ONLY.match(line)) and block.pending:
            block.tests.append((block.pending.pop(0), match.group(1)))

    log = RunLog()
    for context in sorted(set(labels) | set(blocks)):
        job, step = context
        names, found = labels.get(context, []), blocks.get(context, [])
        if not names and all(block.summary and not block.tests for block in found):
            # `cargo test --quiet` prints no names: compare the step's counts.
            for block in found:
                for status, count in zip(("ok", "FAILED", "ignored"), block.summary or ()):
                    log.tests.extend(Ran(job, step, QUIET, QUIET, status) for _ in range(count))
            continue
        if len(names) != len(found):
            log.mismatches.append((job, step, "the binaries", f"{len(found)} blocks", f"{len(names)} binaries"))
        for label, block in zip(names, found):
            for name, status in block.tests:
                log.tests.append(Ran(job, step, label, name, normalize_status(status)))
            read = Counter(normalize_status(status) for _, status in block.tests)
            parsed = tuple(read[status] for status in ("ok", "FAILED", "ignored"))
            if parsed != block.summary:
                log.mismatches.append((job, step, label, counts(parsed), counts(block.summary)))
    return log
