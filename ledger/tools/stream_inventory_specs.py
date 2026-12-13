#!/usr/bin/env python3
# SPDX-License-Identifier: Apache-2.0
"""Spec and Test case extraction for Apache Pekko stream modules."""

from __future__ import annotations

import json
import os
import pathlib
import re
import sys
import tempfile

SCRIPT_DIR = pathlib.Path(__file__).resolve().parent
if str(SCRIPT_DIR) not in sys.path:
    sys.path.insert(0, str(SCRIPT_DIR))

import ledger_scala_cases  # noqa: E402
from stream_inventory_git import SPEC_TEST_RE, STREAM_MODULES, git_ls_tree, git_resolve_commit, git_show_text  # noqa: E402

_SCALA_BLOCK_HEADING = re.compile(r'^\s*(?:s)?"([^"]*)"\s+(must|should|when|can)\s*\{')
_SCALA_BEHAVIOR_OF = re.compile(r'^\s*behavior(?:\.of|\s+of)\s*\(?\s*"([^"]*)"')
_SCALA_INTERPOLATED_CASE = re.compile(r'^(?:it\s+(?:should|must)\s+)?s"')
_SCALA_CASE_IN = re.compile(r'^\s*(?:(?:it\s+(?:should|must)\s+)?(?:s)?"([^"]*)"(?:\s+taggedAs\b[^{]*?)?\s+in\b)')
_SCALA_FUNSUITE_TEST = re.compile(r'^\s*test\(\s*(?:s)?"([^"]*)"')
_SCALA_CLASS_EXTENDS = re.compile(
    r"^\s*(?:abstract\s+|final\s+|sealed\s+)*(?:class|trait|object)\s+"
    r"([A-Za-z0-9_]+)(?:\[[^\]]*\])?(?:\([^)]*\))?\s+extends\s+([A-Za-z0-9_.]+)"
)
_SCALA_ABSTRACT_CLASS = re.compile(r"^\s*abstract\s+class\s+([A-Za-z0-9_]+)")
_SCALA_TRAIT_DEF = re.compile(r"^\s*(?:sealed\s+)?trait\s+([A-Za-z0-9_]+)")
_JAVA_TEST_ANNOT = re.compile(r"^\s*@(?:Test|ParameterizedTest|RepeatedTest)\b")
_JAVA_METHOD_SIG = re.compile(
    r"\b(?:public|protected|private)?\s*(?:static\s+)?"
    r"(?:void|[\w<>?\[\]]+)\s+([A-Za-z_][A-Za-z0-9_]*)\s*\("
)
_TCK_BASES = (
    "PekkoPublisherVerification",
    "PekkoSubscriberBlackboxVerification",
    "PekkoSubscriberWhiteboxVerification",
    "PekkoIdentityProcessorVerification",
    "PublisherVerification",
    "SubscriberBlackboxVerification",
    "SubscriberWhiteboxVerification",
    "IdentityProcessorVerification",
)


def _strip_scala_line(raw: str, in_block: bool, in_triple: bool) -> tuple[str, bool, bool]:
    out: list[str] = []
    i = 0
    n = len(raw)
    in_str = False
    while i < n:
        if in_block:
            end = raw.find("*/", i)
            if end < 0:
                return "".join(out), True, in_triple
            i = end + 2
            in_block = False
            continue
        if in_triple:
            end = raw.find('"""', i)
            if end < 0:
                return "".join(out), in_block, True
            i = end + 3
            in_triple = False
            out.append('""')
            continue
        ch = raw[i]
        if in_str:
            out.append(ch)
            if ch == "\\" and i + 1 < n:
                out.append(raw[i + 1])
                i += 2
                continue
            if ch == '"':
                in_str = False
            i += 1
            continue
        if raw[i : i + 3] == '"""':
            in_triple = True
            i += 3
            continue
        if ch == '"':
            in_str = True
            out.append(ch)
            i += 1
            continue
        if ch == "/" and i + 1 < n and raw[i + 1] == "*":
            in_block = True
            i += 2
            continue
        if ch == "/" and i + 1 < n and raw[i + 1] == "/":
            break
        out.append(ch)
        i += 1
    return "".join(out), in_block, in_triple


def strip_scala_comments_and_triple_quotes(lines: list[str]) -> list[str]:
    """Strip // comments, /* ... */ block comments, and triple-quoted string bodies."""
    cleaned: list[str] = []
    in_block = False
    in_triple = False
    for raw in lines:
        text, in_block, in_triple = _strip_scala_line(raw, in_block, in_triple)
        cleaned.append(text)
    return cleaned


def _brace_delta(work: str) -> int:
    delta = 0
    in_str = False
    j = 0
    while j < len(work):
        c = work[j]
        if in_str:
            if c == "\\":
                j += 2
                continue
            if c == '"':
                in_str = False
        else:
            if c == '"':
                in_str = True
            elif c == "{":
                delta += 1
            elif c == "}":
                delta -= 1
        j += 1
    return delta


def _extract_testng_methods(lines: list[str]) -> list[str]:
    found: list[str] = []
    for idx, line in enumerate(lines):
        if not re.match(r"^\s*@Test\b", line):
            continue
        for nxt in lines[idx + 1 : idx + 5]:
            m_def = re.match(r"^\s*(?:override\s+)?def\s+([A-Za-z0-9_]+)", nxt)
            if m_def:
                found.append(m_def.group(1))
                break
    return found


def _detect_tck_base(extends_list: list[tuple[str, str]]) -> str | None:
    for _, base in extends_list:
        for tb in _TCK_BASES:
            if base.endswith(tb):
                return tb
    return None


def parse_stream_scala(text: str) -> dict:
    """Parse Scala Spec/Test file with stream-aware heuristics."""
    lines = strip_scala_comments_and_triple_quotes(text.splitlines())
    cases: list[str] = []
    heading_stack: list[tuple[str, int]] = []
    flat_subject: str | None = None
    depth = 0
    dynamic_flags: set[str] = set()
    extends_list: list[tuple[str, str]] = []
    is_abstract_only = False
    has_concrete_class = False

    for line in lines:
        m_ext = _SCALA_CLASS_EXTENDS.match(line)
        if m_ext:
            extends_list.append((m_ext.group(1), m_ext.group(2)))
            if not _SCALA_ABSTRACT_CLASS.match(line) and not _SCALA_TRAIT_DEF.match(line):
                has_concrete_class = True
        if _SCALA_ABSTRACT_CLASS.match(line):
            is_abstract_only = True

        work = line.strip()
        while work.startswith("}"):
            depth -= 1
            while heading_stack and depth <= heading_stack[-1][1]:
                heading_stack.pop()
            work = work[1:].lstrip()

        m_beh = _SCALA_BEHAVIOR_OF.match(work)
        m_head = _SCALA_BLOCK_HEADING.match(work)
        m_case = _SCALA_CASE_IN.match(work)
        m_fun = _SCALA_FUNSUITE_TEST.match(work)

        if m_beh:
            flat_subject = m_beh.group(1)
        elif m_head:
            heading_stack.append((f"{m_head.group(1)} {m_head.group(2)}", depth))
            if work.startswith('s"'):
                dynamic_flags.add("interpolated_heading")
        elif m_case:
            if heading_stack:
                prefix = " :: ".join(h for h, _ in heading_stack)
            else:
                prefix = flat_subject or ""
            cases.append(f"{prefix} :: {m_case.group(1)}" if prefix else m_case.group(1))
            if _SCALA_INTERPOLATED_CASE.match(work):
                dynamic_flags.add("interpolated_case")
            if re.search(r"\bin\s+pending\b", work):
                dynamic_flags.add("pending_case")
        elif m_fun:
            cases.append(m_fun.group(1))

        if re.search(r"\bfor\s*\(", work) or ".foreach" in work:
            dynamic_flags.add("has_loop")

        depth += _brace_delta(work)
        while heading_stack and depth <= heading_stack[-1][1]:
            heading_stack.pop()

    ng_tests = _extract_testng_methods(lines)
    if ng_tests:
        cases.extend(f"@Test {m}" for m in ng_tests)
        dynamic_flags.add("testng_annotation")

    return {
        "cases": cases,
        "case_count": len(cases),
        "extends": extends_list,
        "tck_base": _detect_tck_base(extends_list),
        "abstract_or_trait_only": (False if has_concrete_class else (is_abstract_only or bool(extends_list))),
        "dynamic_flags": sorted(dynamic_flags),
    }


def parse_stream_java(text: str) -> dict:
    """Parse Java JUnit 5/4 test file."""
    lines = strip_scala_comments_and_triple_quotes(text.splitlines())
    cases: list[str] = []
    junit_style = "unknown"
    if "org.junit.jupiter" in text or "StreamTestJupiter" in text:
        junit_style = "junit5"
    elif "org.junit.Test" in text:
        junit_style = "junit4"

    for i, line in enumerate(lines):
        if not _JAVA_TEST_ANNOT.match(line):
            continue
        annot = line.strip()
        found_method = None
        for nxt in lines[i + 1 : i + 8]:
            s = nxt.strip()
            if not s or s.startswith("@"):
                continue
            m = _JAVA_METHOD_SIG.search(s)
            if m:
                found_method = m.group(1)
                break
        cases.append(found_method or f"{annot}@L{i + 1}")

    m_cls = re.search(r"\bclass\s+([A-Za-z0-9_]+)(?:\s+extends\s+([A-Za-z0-9_.]+))?", text)
    extends_list = [(m_cls.group(1), m_cls.group(2))] if (m_cls and m_cls.group(2)) else []
    return {
        "cases": cases,
        "case_count": len(cases),
        "extends": extends_list,
        "tck_base": None,
        "junit_style": junit_style,
        "abstract_or_trait_only": bool(re.search(r"\babstract\s+class\b", text)),
        "dynamic_flags": ["junit_java"],
    }


def inspect_spec_text(path: str, text: str) -> dict:
    """Inspect one Spec/Test source text with both legacy and stream-aware parsers."""
    lang = "scala" if path.endswith(".scala") else "java"
    if lang == "scala":
        with tempfile.NamedTemporaryFile("w", suffix=".scala", encoding="utf-8") as tf:
            tf.write(text)
            tf.flush()
            legacy = ledger_scala_cases.read_scala_cases(tf.name)
        legacy_acc = legacy.unreadable is None
        legacy_count = len(legacy.cases) if legacy.cases is not None else 0
        parsed = parse_stream_scala(text)
    else:
        legacy_acc = None
        legacy_count = None
        parsed = parse_stream_java(text)

    is_tck = parsed["tck_base"] is not None
    legacy_verified = (
        lang == "scala"
        and not is_tck
        and legacy_acc is True
        and parsed["case_count"] > 0
        and legacy_count == parsed["case_count"]
    )
    return {
        "id": path,
        "module": path.split("/", 1)[0],
        "class": pathlib.Path(path).stem,
        "lang": lang,
        "lines": len(text.splitlines()),
        "legacy_accounted": legacy_acc,
        "legacy_case_count": legacy_count,
        "legacy_verified": legacy_verified,
        "case_count": parsed["case_count"],
        "cases": parsed["cases"],
        "tck_base": parsed["tck_base"],
        "extends": parsed["extends"],
        "abstract_or_trait_only": parsed["abstract_or_trait_only"],
        "dynamic_flags": parsed["dynamic_flags"],
    }


def _summarize_module(mod: str, entries: list[dict], counts: dict[str, int]) -> dict:
    m_entries = [e for e in entries if e["module"] == mod]
    m_scala = [e for e in m_entries if e["lang"] == "scala"]
    m_java = [e for e in m_entries if e["lang"] == "java"]
    return {
        "main_files": counts["main"],
        "spec_files_total": len(m_entries),
        "scala_files": len(m_scala),
        "java_files": len(m_java),
        "helper_code_files": counts["helper"],
        "resource_files": counts["resource"],
        "legacy_accounted_true": sum(1 for e in m_scala if e["legacy_accounted"] is True),
        "legacy_accounted_false": sum(1 for e in m_scala if e["legacy_accounted"] is False),
        "legacy_cases_sum": sum(e["legacy_case_count"] or 0 for e in m_scala),
        "parsed_cases_total": sum(e["case_count"] for e in m_entries),
        "parsed_scala_cases": sum(e["case_count"] for e in m_scala),
        "parsed_java_cases": sum(e["case_count"] for e in m_java),
        "tck_files": sum(1 for e in m_entries if e["tck_base"] is not None),
        "zero_case_files": [e["id"] for e in m_entries if e["case_count"] == 0],
    }


def cmd_specs(args) -> int:
    pekko_repo = os.path.expanduser(args.pekko)
    commit = git_resolve_commit(pekko_repo, args.ref)
    all_files = git_ls_tree(pekko_repo, commit, STREAM_MODULES)

    test_code = [p for p in all_files if "/src/test/" in p and p.endswith((".scala", ".java"))]
    spec_files = sorted(p for p in test_code if SPEC_TEST_RE.search(p))
    helper_files = sorted(p for p in test_code if not SPEC_TEST_RE.search(p))
    resource_files = [p for p in all_files if "/src/test/" in p and not p.endswith((".scala", ".java"))]
    main_files = [p for p in all_files if "/src/main/" in p]
    entries = [inspect_spec_text(p, git_show_text(pekko_repo, commit, p)) for p in spec_files]
    summary_by_mod = {
        mod: _summarize_module(
            mod,
            entries,
            {
                "main": sum(1 for p in main_files if p.startswith(mod + "/")),
                "helper": sum(1 for p in helper_files if p.startswith(mod + "/")),
                "resource": sum(1 for p in resource_files if p.startswith(mod + "/")),
            },
        )
        for mod in STREAM_MODULES
    }
    totals = {
        "main_files": len(main_files),
        "spec_files_total": len(entries),
        "scala_files": sum(1 for e in entries if e["lang"] == "scala"),
        "java_files": sum(1 for e in entries if e["lang"] == "java"),
        "helper_code_files": len(helper_files),
        "resource_files": len(resource_files),
        "legacy_accounted_true": sum(1 for e in entries if e["legacy_accounted"] is True),
        "legacy_accounted_false": sum(1 for e in entries if e["legacy_accounted"] is False),
        "parsed_cases_total": sum(e["case_count"] for e in entries),
        "parsed_scala_cases": sum(e["case_count"] for e in entries if e["lang"] == "scala"),
        "parsed_java_cases": sum(e["case_count"] for e in entries if e["lang"] == "java"),
        "tck_files": sum(1 for e in entries if e["tck_base"] is not None),
    }
    result = {
        "pekko_ref": args.ref,
        "pekko_commit": commit,
        "modules": list(STREAM_MODULES),
        "totals": totals,
        "by_module": summary_by_mod,
        "helper_files": helper_files,
        "entries": entries,
    }
    if args.json:
        pathlib.Path(args.json).write_text(json.dumps(result, ensure_ascii=False, indent=2) + "\n", encoding="utf-8")
    sys.stdout.write(json.dumps(totals, ensure_ascii=False, indent=2) + "\n")
    return 0
