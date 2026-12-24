#!/usr/bin/env python3
# SPDX-License-Identifier: Apache-2.0
"""要求の領域のトレーサビリティの規則（#1826）。設計は docs/design/srs-ears-gherkin-pilot.md。

各規則は Domain を読んで Finding を返すだけで、副作用を持たない。規則の名前（rule）は
設計の文書の表と同じ。
"""

from __future__ import annotations

import hashlib
import json
import re
import sys
from collections.abc import Iterator
from pathlib import Path

_SCRIPTS_DIR = Path(__file__).resolve().parents[2] / "scripts"
if str(_SCRIPTS_DIR) not in sys.path:
    sys.path.insert(0, str(_SCRIPTS_DIR))

from trace_model import EARS_PATTERNS, Domain, Finding, PatternCatalog, Tree, parse_feature  # noqa: E402
from trace_quint import QuintSymbols, quint_symbols  # noqa: E402
from workspace_crates import WorkspaceCratesError, load_workspace_crates  # noqa: E402

STATUSES = {"reverse-draft", "reviewed"}
REVIEW_FIELDS = ("status", "reviewed_by", "reviewed_at", "reviewed_hash")
PEKKO_REF = re.compile(r"^(?P<path>[^:]+):(?P<start>\d+)(?:-(?P<end>\d+))?$")
RUST_TEST = re.compile(r"^(?P<path>[^:]+\.rs)::(?P<name>\w+)$")
ISSUE = re.compile(r"^#\d+$")


def review_hash(item: dict) -> str:
    """reviewed にした項目の中身のハッシュ。状態と記録の欄は含めない。"""
    body = {k: v for k, v in item.items() if k not in REVIEW_FIELDS}
    canonical = json.dumps(body, ensure_ascii=False, sort_keys=True, separators=(",", ":"))
    return hashlib.sha256(canonical.encode("utf-8")).hexdigest()[:16]


def _quint_entries(quint: dict) -> tuple[bool, list[dict], list[int]]:
    """`quint.specs`（複数仕様・`<stem>::<name>` 修飾）と従来の単一 `quint.spec` の両方を正規化する。"""
    specs = quint.get("specs")
    if isinstance(specs, list):
        bad = [idx for idx, e in enumerate(specs) if not isinstance(e, dict)]
        return True, [e for e in specs if isinstance(e, dict)], bad
    return False, [quint], []


class Context:
    """規則が共有する読みもの。ドメインごとに1つ作る。"""

    def __init__(self, tree: Tree, domain: Domain, patterns: PatternCatalog):
        self.tree = tree
        self.domain = domain
        self.patterns = patterns
        self.srs = {r["id"]: r for r in domain.srs.get("requirements") or [] if "id" in r}
        self.ears = {r["id"]: r for r in domain.ears.get("requirements") or [] if "id" in r}
        self.scenarios, self.language, self.feature_error = (
            parse_feature(domain.feature_text)
            if domain.feature_text is not None
            else ([], None, "scenarios.feature が無い")
        )
        self.scenario_links: dict = domain.links.get("scenarios") or {}
        self.negative_controls: dict = domain.links.get("negative_control_runs") or {}
        self.gaps = {g["id"]: g for g in domain.links.get("gaps") or [] if "id" in g}
        self.multi_spec, entries, self.invalid_spec_entries = _quint_entries(domain.quint)
        self.spec_paths: set[str] = set()
        self.run_specs: dict[str, str] = {}
        self.missing_specs: list[str] = []
        self.invalid_specs: list[str] = []
        self.invalid_extra_invariants: set[str] = set()
        self.model_internal: set[str] = set()
        self.symbols = QuintSymbols()
        self.crate_dirs: set[str] | None = None
        self.workspace_crates_error: str | None = None
        if not hasattr(tree, "rev"):
            try:
                self.crate_dirs = {c.rel_dir for c in load_workspace_crates(tree.root)}
            except WorkspaceCratesError as exc:
                self.workspace_crates_error = str(exc)
                self.crate_dirs = set()
        for entry in entries:
            spec = str(entry.get("spec") or "")
            qnt = tree.read(spec) if spec else None
            if qnt is None:
                self.missing_specs.append(spec)
                continue
            self.spec_paths.add(spec)
            if not is_valid_quint_spec(tree, spec, self.crate_dirs):
                self.invalid_specs.append(spec)
            parsed = quint_symbols(qnt, entry.get("invariant_root", "invariant"), entry.get("step_action", "step"))
            prefix = f"{Path(spec).stem}::" if self.multi_spec else ""
            for run_name in parsed.runs:
                qualified = f"{prefix}{run_name}"
                self.symbols.runs.add(qualified)
                self.run_specs[qualified] = spec
            self.symbols.invariants |= {f"{prefix}{n}" for n in parsed.invariants}
            extra_names = entry.get("extra_invariants", [])
            if not isinstance(extra_names, list):
                self.invalid_extra_invariants.add(spec)
                extra_names = []
            for extra in extra_names:
                if not isinstance(extra, str):
                    self.invalid_extra_invariants.add(spec)
                elif extra in parsed.definitions:
                    self.symbols.invariants.add(f"{prefix}{extra}")
                else:
                    msg = f"extra_invariants {extra}"
                    self.symbols.missing_roots.append(f"{prefix}{msg}" if prefix else msg)
            self.symbols.actions |= {f"{prefix}{n}" for n in parsed.actions}
            self.symbols.definitions |= {f"{prefix}{n}" for n in parsed.definitions}
            self.symbols.missing_roots.extend(f"{prefix}{r}" if prefix else r for r in parsed.missing_roots)
            for item in entry.get("model_internal") or []:
                self.model_internal.add(item if (not prefix or "::" in item) else f"{prefix}{item}")
        for item in domain.quint.get("model_internal") or []:
            self.model_internal.add(item)
        self.qnt_missing = bool(self.missing_specs) and not self.spec_paths

    def finding(self, rule: str, key: str, message: str) -> Finding:
        return Finding(rule, self.domain.name, key, message)


QUINT_SPECS = re.compile(r"crates/(?:[^/]+/)*specs/(?:[^/.][^/]*/)*[^/.][^/]*\.qnt")


def is_valid_quint_spec(tree: Tree, spec: str, crate_dirs: set[str] | None = None) -> bool:
    """Return True if `spec` is `<workspace-crate>/specs/**/<name>.qnt`."""
    if not QUINT_SPECS.fullmatch(spec):
        return False
    crate_dir = spec.rsplit("/specs/", 1)[0]
    if crate_dirs is not None:
        return crate_dir in crate_dirs
    return tree.read(f"{crate_dir}/Cargo.toml") is not None


def case_wrapper_error(ctx: Context) -> str | None:
    wrappers = (ctx.domain.links.get("pekko") or {}).get("case_wrappers", [])
    if not isinstance(wrappers, list) or not all(isinstance(w, str) and w.isidentifier() for w in wrappers):
        return "links.yaml の pekko.case_wrappers はラッパー名の一覧で指定してください"
    return None


def check_load(ctx: Context) -> Iterator[Finding]:
    if ctx.workspace_crates_error is not None:
        yield ctx.finding("load", "Cargo.toml", ctx.workspace_crates_error)
    for error in ctx.patterns.errors:
        yield ctx.finding("load", EARS_PATTERNS, error)
    if error := case_wrapper_error(ctx):
        yield ctx.finding("load", "pekko.case_wrappers", error)
    for error in ctx.domain.load_errors:
        yield ctx.finding("load", error.split(" ")[0], error)
    for idx in ctx.invalid_spec_entries:
        yield ctx.finding("load", f"quint.specs[{idx}]", f"links.yaml の quint.specs の {idx} 番目の要素が対応表でない")
    for spec in sorted(ctx.invalid_extra_invariants):
        yield ctx.finding(
            "load", f"{spec}.extra_invariants", f"links.yaml の {spec} の extra_invariants は文字列の一覧で指定する"
        )
    for spec in ctx.missing_specs:
        key = f"spec.{spec}" if ctx.multi_spec else "spec"
        yield ctx.finding("quint-symbol", key, f"quint.spec {spec!r} が無い")
    for spec in ctx.invalid_specs:
        key = f"spec.{spec}" if ctx.multi_spec else "spec"
        yield ctx.finding(
            "quint-symbol",
            key,
            f"quint.spec {spec!r} は scripts/quint-check-specs.sh が流す "
            "crates/**/specs/**/*.qnt の外にあり、結んだ run を CI の quint test が見ない",
        )


def check_ids(ctx: Context) -> Iterator[Finding]:
    code = ctx.domain.code
    for layer, loaded in (("SRS", ctx.domain.srs), ("EARS", ctx.domain.ears)):
        ids = [r.get("id") for r in loaded.get("requirements") or [] if isinstance(r, dict)]
        for item_id in sorted({i for i in ids if i is not None and ids.count(i) > 1}):
            yield ctx.finding("id", item_id, f"{layer} の ID が {ids.count(item_id)} 行にある（後の行が前の行を隠す）")
    for layer, items in (("SRS", ctx.srs), ("EARS", ctx.ears)):
        for item_id in items:
            if not re.fullmatch(rf"{layer}-{re.escape(code)}-\d{{3}}", item_id):
                yield ctx.finding("id", item_id, f"ID が {layer}-{code}-NNN の形でない")
    for item_id, item in ctx.srs.items():
        parent = item.get("parent")
        if parent is not None and parent not in ctx.srs:
            yield ctx.finding("srs-parent", item_id, f"親 {parent} が srs.yaml に無い")
    roots = [i for i, r in ctx.srs.items() if r.get("parent") is None]
    if len(roots) != 1:
        yield ctx.finding("srs-parent", "root", f"親の無い SRS（最上位）が1つでない: {roots}")
    for item_id in ctx.srs:
        seen, current = [], item_id
        while current in ctx.srs and current not in seen:
            seen.append(current)
            current = ctx.srs[current].get("parent")
        if current is not None and current in seen:
            yield ctx.finding("srs-parent", item_id, f"親をたどると循環する: {' → '.join([*seen, current])}")


def check_ears(ctx: Context) -> Iterator[Finding]:
    dialect_patterns = ctx.patterns.by_dialect.get(ctx.language) if ctx.language is not None else None
    compiled = (
        {pid: re.compile(p["regex"]) for pid, p in dialect_patterns.items()} if dialect_patterns is not None else None
    )
    covered = {e for s in ctx.scenarios for e in s.tagged("EARS-")}
    for ears_id, item in ctx.ears.items():
        if compiled is not None:
            declared, text = item.get("pattern"), str(item.get("text", ""))
            matched = [pid for pid, regex in compiled.items() if regex.fullmatch(text)]
            if declared not in compiled:
                yield ctx.finding("ears-pattern", ears_id, f"pattern {declared!r} は ears-patterns.yaml の表に無い")
            elif matched != [declared]:
                yield ctx.finding(
                    "ears-pattern", ears_id, f"文が定型 {declared} だけに合うのでない（合う定型: {matched or 'なし'}）"
                )
        if item.get("parent") not in ctx.srs:
            yield ctx.finding("ears-parent", ears_id, f"親 {item.get('parent')!r} が srs.yaml に無い")
        if ears_id not in covered:
            yield ctx.finding("ears-scenario", ears_id, "この EARS を指すシナリオが無い")


def check_feature(ctx: Context) -> Iterator[Finding]:
    if ctx.feature_error:
        yield ctx.finding("gherkin-syntax", "scenarios.feature", ctx.feature_error)
        return
    allowed = ctx.patterns.dialects
    if ctx.language is None:
        yield ctx.finding(
            "gherkin-syntax", "language", f"# language: が無い（許可された方言: {', '.join(allowed) or 'なし'}）"
        )
    elif ctx.language not in allowed:
        yield ctx.finding(
            "gherkin-syntax",
            "language",
            f"# language: {ctx.language} は許可されていない（許可された方言: {', '.join(allowed) or 'なし'}）",
        )
    seen: set[str] = set()
    for scenario in ctx.scenarios:
        key = scenario.scenario_id or f"line {scenario.line}"
        if scenario.scenario_id is None:
            yield ctx.finding("scenario-tags", key, "@SCN-<CODE>-NNN のタグがちょうど1つでない")
        elif not re.fullmatch(rf"SCN-{re.escape(ctx.domain.code)}-\d{{3}}", scenario.scenario_id):
            yield ctx.finding("scenario-tags", key, f"ID が SCN-{ctx.domain.code}-NNN の形でない")
        elif scenario.scenario_id in seen:
            yield ctx.finding("scenario-tags", key, "同じ SCN の ID が2つある")
        seen.add(scenario.scenario_id or "")
        ears = scenario.tagged("EARS-")
        if not ears:
            yield ctx.finding("scenario-tags", key, "@EARS-* のタグが無い")
        for ears_id in ears:
            if ears_id not in ctx.ears:
                yield ctx.finding("scenario-tags", key, f"@{ears_id} が ears.yaml に無い")
        statuses = scenario.tagged("status:")
        if len(statuses) != 1 or statuses[0].removeprefix("status:") not in STATUSES:
            yield ctx.finding("scenario-tags", key, "@status:reverse-draft か @status:reviewed がちょうど1つでない")


def check_scenario_links(ctx: Context) -> Iterator[Finding]:
    in_feature = {s.scenario_id for s in ctx.scenarios if s.scenario_id}
    for scenario_id in sorted(in_feature - set(ctx.scenario_links)):
        yield ctx.finding("scenario-links", scenario_id, "links.yaml の scenarios に結びが無い")
    for scenario_id in sorted(set(ctx.scenario_links) - in_feature):
        yield ctx.finding("scenario-links", scenario_id, "scenarios.feature にこのシナリオが無い")
    for scenario_id, link in ctx.scenario_links.items():
        if not link.get("quint_runs") and not link.get("quint_excluded_reason"):
            yield ctx.finding("scenario-quint", scenario_id, "quint_runs も quint_excluded_reason も無い")


def _named(ctx: Context) -> Iterator[tuple[str, str, str, set[str]]]:
    """links.yaml が名指しする Quint の名前（場所、種類、名前、実在する名前の集合）。"""
    s = ctx.symbols
    for scenario_id, link in ctx.scenario_links.items():
        for kind, known in (("quint_runs", s.runs), ("quint_invariants", s.invariants), ("quint_actions", s.actions)):
            for name in link.get(kind) or []:
                yield scenario_id, kind, name, known
    for run, control in ctx.negative_controls.items():
        yield f"negative_control_runs.{run}", "run", run, s.runs
        for name in control.get("breaks") or []:
            yield f"negative_control_runs.{run}", "breaks", name, s.invariants


def check_quint(ctx: Context) -> Iterator[Finding]:
    if ctx.qnt_missing:
        return
    for root in ctx.symbols.missing_roots:
        yield ctx.finding(
            "quint-symbol",
            "root",
            f"{root} が .qnt に無いか読めない（links.yaml の quint の "
            "invariant_root・step_action を見る）。項と枝を挙げられないので、さかのぼれないものを見落とす",
        )
    for where, kind, name, known in _named(ctx):
        if name not in known:
            yield ctx.finding("quint-symbol", f"{where}.{name}", f"{kind} の {name} が .qnt に無い")
    internal = ctx.model_internal
    traced = {(kind, name) for _, kind, name, _ in _named(ctx)}
    for kind, names, sources in (
        ("run", ctx.symbols.runs, ("quint_runs", "run")),
        ("invariant", ctx.symbols.invariants, ("quint_invariants", "breaks")),
        ("action", ctx.symbols.actions, ("quint_actions",)),
    ):
        for name in sorted(names - internal):
            if not any((source, name) in traced for source in sources):
                yield ctx.finding(
                    "quint-untraced",
                    f"{kind}.{name}",
                    f"{kind} {name} がどのシナリオにも負の対照にも結ばれていない（意図の無い振る舞い）",
                )
    for run, control in ctx.negative_controls.items():
        if not control.get("breaks"):
            yield ctx.finding("negative-control", run, "breaks（破れる不変条件）が無い")
        for ears_id in control.get("ears_ids") or []:
            if ears_id not in ctx.ears:
                yield ctx.finding("negative-control", run, f"ears_ids の {ears_id} が ears.yaml に無い")
        if not control.get("ears_ids"):
            yield ctx.finding("negative-control", run, "ears_ids が無い")
