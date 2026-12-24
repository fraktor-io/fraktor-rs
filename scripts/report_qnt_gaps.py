#!/usr/bin/env python3
# SPDX-License-Identifier: Apache-2.0
"""Report missing Quint specs and MBT links without running the test suites."""

import argparse
import json
import re
import subprocess
import sys
import tempfile
from dataclasses import dataclass, field
from pathlib import Path

import mbt_registry
from mbt_test_selection import COLLECTING_JOBS, default_directory
from report_qnt_gaps_policy import (
    CANDIDATE_GAPS,
    CANDIDATE_SELECTION,
    EVIDENCE_LABELS,
    candidate_sections,
    candidate_selection,
    has_text,
    pending_kind,
)

sys.path.insert(0, str(Path(__file__).resolve().parents[1] / "ledger/tools"))

from ledger_rust_source import parse_rust_tests  # noqa: E402

ISSUES = "https://github.com/fraktor-io/fraktor-rs/issues"
TOKENS = re.compile(r'//[^\n]*|/\*[\s\S]*?\*/|"(?:\\.|[^"\\])*"|[A-Za-z_][A-Za-z_0-9]*|\S')


@dataclass(frozen=True)
class Target:
    issue: int
    behavior: str
    spec: str
    module: str
    replay: str
    run: str | None = None
    tracking_issue: int | None = None
    evidence: dict = field(default_factory=dict)

    def fixture_key(self):
        reach = self.evidence.get("reach", {})
        return reach.get("fixture_key", self.run)

    def scope(self):
        reach = self.evidence.get("reach", {})
        mutant = self.evidence.get("rust", {})
        sampling = (reach.get("seed"), reach.get("samples"), reach.get("steps"))
        return (
            self.issue,
            self.behavior,
            self.spec,
            self.module,
            self.run,
            self.replay,
            self.evidence.get("operation"),
            self.evidence.get("observation"),
            self.fixture_key(),
            sampling,
            mutant.get("fixture_key"),
        )

    def describe(self, name):
        entry = self.module if self.run is None else f"{self.module}::{self.run}"
        detail = f"`{name}` (#{self.issue}) `{self.spec}` / `{entry}`。{self.behavior}"
        if self.tracking_issue is not None:
            detail += f"。追跡 [#{self.tracking_issue}]({ISSUES}/{self.tracking_issue})"
        return detail


@dataclass(frozen=True)
class TargetCheck:
    target: Target
    section: str
    structure_gap: str | None
    evidence_gaps: dict
    replays: dict

    def changed_from(self, previous):
        return self.target.scope() != previous.target.scope() or self.replays != previous.replays


def module_runs(source, module):
    """Find run declarations in the named module's body, ignoring comments and strings."""
    tokens = [token for token in TOKENS.findall(source) if not token.startswith(("//", "/*", '"'))]
    depth = 0
    module_name = None
    runs = None
    for token, following, after in zip(tokens, tokens[1:], tokens[2:]):
        if token == "{":
            depth += 1
        elif token == "}":
            depth -= 1
        elif depth == 0 and token == "module" and after == "{":
            module_name = following
            if module_name == module:
                runs = set()
        elif depth == 1 and module_name == module and token == "run" and after in ("=", ":"):
            runs.add(following)
    return runs


def json_object(source):
    value = json.loads(source)
    if not isinstance(value, dict):
        raise ValueError("Expected a JSON object")
    return value


def read_json(path):
    return json_object(path.read_text(encoding="utf-8"))


def git(root, *args):
    return subprocess.check_output(["git", "-C", str(root), *args], text=True)


def merge_first_parent(root):
    """Return the first parent SHA when HEAD is a 2-parent test merge, else None."""
    header = git(root, "cat-file", "commit", "HEAD").split("\n\n", 1)[0]
    parents = [line.split()[1] for line in header.splitlines() if line.startswith("parent ")]
    return parents[0] if len(parents) == 2 else None


def resolve_base(root, ref, fetch):
    if fetch:
        if not re.fullmatch(r"[0-9a-f]{40}", ref):
            raise ValueError("--fetch-base requires a full commit SHA")
        if subprocess.run(
            ["git", "-C", str(root), "cat-file", "-e", f"{ref}^{{commit}}"], capture_output=True
        ).returncode:
            git(root, "fetch", "--no-tags", "--depth=1", "origin", ref)
    return git(root, "rev-parse", "--verify", "--end-of-options", f"{ref}^{{commit}}").strip()


def snapshot_paths(root, commit, paths):
    names = git(root, "--literal-pathspecs", "ls-tree", "-r", "--name-only", "-z", commit, "--", *sorted(paths))
    return filter(None, names.split("\0"))


def copy_snapshot_inputs(root, commit, dest):
    tree = mbt_registry.GitTree(root, commit)
    replays = mbt_registry.load_replays(tree)
    targets = mbt_registry.load_targets(tree)["targets"]
    paths = {row["spec"] for row in targets.values()}
    for entries in replays.values():
        paths.update(row[key] for row in entries.values() for key in ("source", "fixture") if key in row)
    if paths:
        for path in snapshot_paths(root, commit, paths):
            output = dest / path
            output.parent.mkdir(parents=True, exist_ok=True)
            output.write_text(git(root, "show", f"{commit}:{path}"), encoding="utf-8")
    return replays, targets


def baseline_checks(root, commit):
    with tempfile.TemporaryDirectory() as directory:
        dest = Path(directory)
        replays, targets = copy_snapshot_inputs(root, commit, dest)
        candidate_specs = {
            row["spec"]
            for row in targets.values()
            if re.fullmatch(r"crates/(?:[^/]+/)*specs/(?:[^/.][^/]*/)*[^/.][^/]*\.qnt", row["spec"])
            and (dest / row["spec"]).is_file()
        }
        manifest_candidates = {f"{spec.rsplit('/specs/', 1)[0]}/Cargo.toml" for spec in candidate_specs}
        existing_manifests = set(snapshot_paths(root, commit, manifest_candidates)) if manifest_candidates else set()
        specs = {
            spec: dest / spec
            for spec in candidate_specs
            if f"{spec.rsplit('/specs/', 1)[0]}/Cargo.toml" in existing_manifests
        }
        return check_targets(dest, replays, targets, specs=specs)


def replay_gap(root, replays, spec, replay_id, fixture_key):
    if spec not in replays:
        return "対応表に仕様の登録がない"
    replay = replays[spec].get(replay_id)
    if replay is None:
        return f"対応表に再生 ID `{replay_id}` がない"
    tests = parse_rust_tests(root / replay["source"])
    if tests is None or not any(
        replay["test"] == test.name or replay["test"].endswith(f"::{test.name}") for test in tests
    ):
        return f"`{replay['source']}` の `#[test]` に `{replay['test']}` が見つからない"
    if "fixture" in replay:
        fixture = root / replay["fixture"]
        if not fixture_key:
            return f"`{replay['fixture']}` の fixture キーがない"
        if not fixture.is_file() or fixture_key not in read_json(fixture):
            return f"`{replay['fixture']}` に `{fixture_key}` の fixture がない"
    return None


def seed_recorded(record):
    return has_text(record, "seed") and all(
        type(record.get(key)) is int and record[key] > 0 for key in ("samples", "steps")
    )


def reach_gap(target, record, replay):
    if not has_text(target.evidence, "operation", "observation"):
        return "操作か照合する状態・出力が未記録"
    if not has_text(record, "detail", "url"):
        return "経路に到達した記録がない"
    if target.run is None and not (
        seed_recorded(record) or (replay.get("fixture") and has_text(record, "fixture_key"))
    ):
        return "乱択の seed、試行数、最大ステップ数か固定トレースがない"
    return None


def proof_gap(name, target, runs, kind, record):
    if not has_text(record, "target", "detail", "url"):
        return "対象 ID、観測した差、記録へのリンクが必要"
    if record["target"] != name:
        return f"対象 `{record['target']}` の証跡"
    if kind == "quint":
        if not has_text(record, "invariant") or not (record.get("run") in runs or seed_recorded(record)):
            return "破れた不変条件と、検出した run か乱択の再現条件が必要"
    elif kind == "rust":
        if not has_text(record, "replay"):
            return "変異を退ける Rust の再生 ID がない"
    elif has_text(record, "commit") and not re.fullmatch(r"[0-9a-f]{40}", record["commit"]):
        return "修正前の実装を実行したコミットが 40 桁の SHA でない"
    elif has_text(record, "replay"):
        rust = target.evidence.get("rust", {})
        if record["replay"] != rust.get("replay") or record.get("fixture_key") != rust.get("fixture_key"):
            return "修正前の振る舞いを退ける再生は、同じ対象の Rust の変異拒否に記録した負の対照でなければならない"
    elif not has_text(record, "commit"):
        return "修正前の実装を実行したコミットか、修正前の振る舞いを退ける負の対照の再生 ID が必要"
    return None


def mutant_replay_gap(root, replays, spec, record):
    replay_id, key = record["replay"], record.get("fixture_key")
    entries = replays.get(spec, {})
    replay = entries.get(replay_id, {})
    if key and not replay.get("fixture"):
        return "変異トレースの fixture が対応表にない"
    return replay_gap(root, replays, spec, replay_id, key)


def evidence_rows(name, check):
    target = check.target
    evidence = target.evidence
    lines = [
        f"{label} `{evidence[key]}`"
        for key, label in (("operation", "操作"), ("observation", "観測結果"))
        if has_text(evidence, key)
    ]
    reasons = evidence.get("pending", {})
    for kind, label in EVIDENCE_LABELS.items():
        record = evidence.get(kind, {})
        gap = check.evidence_gaps[kind]
        pending = reasons.get(kind)
        if gap is not None:
            state = "未測" if pending_kind(name, check, kind) else "未充足"
            lines.append(f"{label}（{state}）{gap}" + (f"。{pending}" if pending else ""))
        else:
            via = f"負の対照 `{record['replay']}` で示す。" if kind == "before_fix" and "replay" in record else ""
            lines.append(f"{label}（記録あり）{via}{record['detail']}。 [証跡]({record['url']})")
    return "\n".join(f"  - {line}" for line in lines)


def target_gap(root, specs, replays, target):
    if target.spec not in specs:
        return "期待する .qnt の欠落", "仕様がない", set()
    runs = module_runs(specs[target.spec].read_text(encoding="utf-8"), target.module)
    if runs is None or (target.run is not None and target.run not in runs):
        return "期待する run の欠落", "対象のモジュールか run がない", runs or set()
    gap = replay_gap(root, replays, target.spec, target.replay, target.fixture_key())
    return "再生の欠け", gap, runs


def discover_crate_specs(root: Path) -> dict[str, Path]:
    """Collect `specs/**/*.qnt` across all workspace crates under `crates/`, failing on 0 or unregistered crates."""
    from workspace_crates import load_workspace_crates

    resolved_root = root.resolve()
    specs: dict[str, Path] = {}
    for crate in load_workspace_crates(resolved_root):
        specs_dir = resolved_root / crate.rel_dir / "specs"
        if not specs_dir.is_dir():
            continue
        for path in sorted(specs_dir.rglob("*.qnt")):
            rel_parts = path.relative_to(specs_dir).parts
            if path.is_file() and not any(part.startswith(".") for part in rel_parts):
                specs[path.relative_to(resolved_root).as_posix()] = path
    return specs


def check_targets(root, replays, targets, *, specs=None):
    specs = discover_crate_specs(root) if specs is None else specs
    checks = {}
    for name, value in sorted(targets.items()):
        target = Target(**value)
        section, gap, runs = target_gap(root, specs, replays, target)
        entries = replays.get(target.spec, {})
        replay = entries.get(target.replay, {})
        reach = target.evidence.get("reach", {})
        gaps = {"reach": gap or reach_gap(target, reach, replay)}
        for kind in ("quint", "rust", "before_fix"):
            record = target.evidence.get(kind, {})
            gaps[kind] = proof_gap(name, target, runs, kind, record) if record else "記録がない"
        used_replays = {"reach": (target.replay, replay)}
        for kind in ("rust", "before_fix"):
            mutant = target.evidence.get(kind, {})
            if gaps[kind] is None and has_text(mutant, "replay"):
                gaps[kind] = mutant_replay_gap(root, replays, target.spec, mutant)
                used_replays[kind] = (mutant["replay"], entries.get(mutant["replay"], {}))
        checks[name] = TargetCheck(target, section, gap, gaps, used_replays)
    return checks


def target_sections(checks):
    sections = {"期待する .qnt の欠落": [], "期待する run の欠落": [], "再生の欠け": [], "照合済みの対象": []}
    sections["対象ごとの到達と負の対照"] = []
    for name, check in checks.items():
        detail = check.target.describe(name)
        gap = check.structure_gap
        section = check.section if gap else "照合済みの対象"
        sections[section].append(f"{detail}。{gap}" if gap else detail)
        sections["対象ごとの到達と負の対照"].append(f"{detail}\n{evidence_rows(name, check)}")
    return sections


def removed_rows(checks, baseline, retired):
    items = []
    for name in sorted(baseline.keys() - checks.keys()):
        reason = " ".join(retired.get(name, "").split()) or "理由未記載"
        items.append(f"{baseline[name].target.describe(name)}。削除理由 {reason}")
    return items


def collect_sections(root, base, selection_job, directory):
    tree = mbt_registry.WorkTree(root)
    registries = (
        (mbt_registry.REPLAYS_FILE, mbt_registry.REPLAYS_DIR),
        (mbt_registry.TARGETS_FILE, mbt_registry.TARGETS_DIR, mbt_registry.RETIRED_DIR),
    )
    missing = [f"{dirs[0]}/" for file, *dirs in registries if not mbt_registry.exists(tree, file, *dirs)]
    replays = mbt_registry.load_replays(tree)
    catalog = mbt_registry.load_targets(tree)
    checks = check_targets(root, replays, catalog["targets"])
    baseline = baseline_checks(root, base) if base else {}
    if selection_job is not None:
        sections = candidate_selection(checks, baseline, selection_job, directory)
        if missing:
            sections["入力ファイルの欠落"] = missing
        return sections
    specs = discover_crate_specs(root)
    sections = {
        "入力ファイルの欠落": [f"`{path}`" for path in missing],
        "未登録の .qnt": [f"`{path}`" for path in sorted(specs.keys() - replays.keys())],
        "対応表に登録された .qnt の欠落": [f"`{path}`" for path in sorted(replays.keys() - specs.keys())],
    }
    sections.update(target_sections(checks))
    if base:
        sections.update(candidate_sections(checks, baseline))
        retired = catalog["retired"]
        sections["対象行の削除"] = removed_rows(checks, baseline, retired)
        for name in sorted(baseline.keys() - checks.keys()):
            if not has_text(retired, name):
                sections[CANDIDATE_GAPS].append(f"`{name}` の削除理由がない")
    return sections


def render_report(sections, base):
    lines = ["# Quint 仕様と Rust MBT の照合", ""]
    if base is not None:
        lines.extend((f"対象一覧の比較基線 `{base}`", ""))
    for title, items in sections.items():
        lines.extend((f"## {title} ({len(items)})", ""))
        lines.extend(f"- {item}" for item in items)
        if items:
            lines.append("")
    return "\n".join(lines) + "\n"


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--root", type=Path, default=Path(__file__).resolve().parents[1])
    parser.add_argument("--base", help="Git ref used to compare targets and their evidence")
    parser.add_argument("--fetch-base", action="store_true", help="fetch the event's base SHA if it is missing")
    parser.add_argument(
        "--prefer-merge-parent", action="store_true", help="use HEAD^1 when HEAD is a 2-parent PR test merge"
    )
    parser.add_argument("--enforce", action="store_true", help="return 1 for gaps under the candidate policy")
    parser.add_argument(
        "--selection-job", choices=COLLECTING_JOBS, help="check the candidate against this job's test lists"
    )
    parser.add_argument("--lists", type=Path, default=default_directory())
    args = parser.parse_args()
    ref = args.base if args.base != "0" * 40 else None
    if args.prefer_merge_parent:
        parent = merge_first_parent(args.root)
        if parent is not None:
            ref = parent
    if (args.enforce or args.selection_job) and not ref:
        parser.error("--base is required with --enforce or --selection-job")
    if args.selection_job and args.lists is None:
        parser.error("--lists is required with --selection-job outside GitHub Actions")
    try:
        base = resolve_base(args.root, ref, args.fetch_base) if ref else None
        sections = collect_sections(args.root, base, args.selection_job, args.lists)
    except (OSError, ValueError, TypeError, KeyError, RuntimeError, subprocess.CalledProcessError) as error:
        sys.stderr.write(f"Quint MBT report: {error}\n")
        return 2
    sys.stdout.write(render_report(sections, base))
    if args.enforce and any(
        sections.get(title) for title in (CANDIDATE_GAPS, CANDIDATE_SELECTION, "入力ファイルの欠落")
    ):
        return 1
    return 0


if __name__ == "__main__":
    sys.exit(main())
