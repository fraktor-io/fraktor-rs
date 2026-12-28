#!/usr/bin/env python3
# SPDX-License-Identifier: Apache-2.0
"""requirements_trace.py の試験（#1826）。小さな領域 mini を一時のリポジトリに作り、壊して落ちることを見る。

uv run --with pyyaml --with gherkin-official==43.1.0 python3 tools/requirements-trace/requirements_trace_test.py
"""

import copy
import io
import json
import os
import shutil
import subprocess
import sys
import tempfile
import unittest
from dataclasses import replace
from pathlib import Path

import yaml

HERE = Path(__file__).resolve().parent
sys.path.insert(0, str(HERE))

import requirements_trace as rt  # noqa: E402
import trace_ledger  # noqa: E402
import trace_snapshot  # noqa: E402
from trace_model import Tree, parse_feature  # noqa: E402
from trace_rules import review_hash  # noqa: E402

GIT_ENV = {**os.environ, "GIT_CONFIG_GLOBAL": os.devnull, "GIT_CONFIG_NOSYSTEM": "1"}
PATTERNS = HERE.parents[1] / "specs" / "requirements" / "ears-patterns.yaml"
SPEC_PATH = "pekko/MiniSpec.scala"
QNT = """module mini {
  var n: int
  action init = n' = 0
  action bump = n' = n + 1
  action reset = n' = 0
  action step = any {
    bump,
    reset,
  }
  val nonNegative = n >= 0
  val invariant = and {
    nonNegative,
  }
  run bumpTest = init.then(bump).expect(invariant)
  run brokenTest = init.expect(invariant)
}
"""
FEATURE = """# SPDX-License-Identifier: Apache-2.0
# language: ja
機能: mini

  @SCN-MN-001 @EARS-MN-001 @status:reverse-draft
  シナリオ: 増やしても負にならない
    前提 n が 0 である
    もし n を増やす
    ならば n は負でない
"""
SRS = {
    "requirements": [
        {"id": "SRS-MN-000", "parent": None, "title": "互換", "status": "reverse-draft"},
        {
            "id": "SRS-MN-001",
            "parent": "SRS-MN-000",
            "title": "数",
            "status": "reverse-draft",
            "sources": [f"{SPEC_PATH}:3-5"],
        },
    ]
}
EARS = {
    "requirements": [
        {
            "id": "EARS-MN-001",
            "parent": "SRS-MN-001",
            "pattern": "event_driven",
            "status": "reverse-draft",
            "text": "数を増やしたとき、システムは数を負にしないようにしなければならない。",
            "sources": [f"{SPEC_PATH}:3-5"],
        }
    ]
}
LINKS = {
    "domain": "mini",
    "domain_code": "MN",
    "quint": {
        "spec": "crates/x/specs/mini.qnt",
        "invariant_root": "invariant",
        "step_action": "step",
        "model_internal": ["init", "step"],
    },
    "pekko": {"ref": "v2.0.0", "commit": None},
    "ledger": {"nodes": [SPEC_PATH]},
    "scenarios": {
        "SCN-MN-001": {
            "quint_runs": ["bumpTest"],
            "quint_invariants": ["nonNegative"],
            "quint_actions": ["bump", "reset"],
            "mbt_replays": ["mbt-replays/mini.json"],
            "rust_tests": ["crates/x/tests/mini_test.rs::bumps"],
            "pekko_sources": [f"{SPEC_PATH}:3-5"],
        }
    },
    "negative_control_runs": {
        "brokenTest": {"ears_ids": ["EARS-MN-001"], "breaks": ["nonNegative"], "mbt_excluded_reason": "壊れたモード"}
    },
    "source_cases": [
        {"node": SPEC_PATH, "case": "never goes negative", "scenarios": ["SCN-MN-001"]},
        {"node": SPEC_PATH, "case": "logs the bump", "gaps": ["GAP-MN-001"]},
    ],
    "gaps": [{"id": "GAP-MN-001", "kind": "missing-in-quint", "issue": "#1", "note": "ログは仕様に無い"}],
}
LEDGER = {
    "nodes": [
        {
            "id": SPEC_PATH,
            "kind": "test",
            "cases": {
                "total": 3,
                "excluded": [
                    {"name": "uses the JVM", "reason": "Java 固有", "approved_by": "owner", "approved_at": "2026-12-07"}
                ],
            },
        }
    ]
}
PEKKO_SPEC = (
    'class MiniSpec {\n  "Mini" must {\n    "never goes negative" in {\n    }\n  }\n'
    '  "logs the bump" in {\n  }\n  "uses the JVM" in {\n  }\n}\n'
)


def git(repo, *args):
    return subprocess.run(
        ["git", "-C", str(repo), "-c", "user.name=t", "-c", "user.email=t@example.invalid", *args],
        capture_output=True,
        text=True,
        env=GIT_ENV,
        check=True,
    ).stdout


class Fixture:
    """一時のディレクトリに mini の領域と、原典の git リポジトリを作る。"""

    def __init__(self, root: Path):
        self.root = root
        self.pekko = root / "_pekko"
        self.pekko.mkdir()
        git(self.pekko, "init", "-q")
        (self.pekko / "pekko").mkdir()
        (self.pekko / SPEC_PATH).write_text(PEKKO_SPEC)
        git(self.pekko, "add", ".")
        git(self.pekko, "commit", "-qm", "pekko")
        self.commit = git(self.pekko, "rev-parse", "HEAD").strip()
        self.links = copy.deepcopy(LINKS)
        self.links["pekko"]["commit"] = self.commit
        self.srs, self.ears = copy.deepcopy(SRS), copy.deepcopy(EARS)
        self.write("specs/requirements/ears-patterns.yaml", PATTERNS.read_text(encoding="utf-8"))
        self.ledger = copy.deepcopy(LEDGER)
        self.write("Cargo.toml", '[workspace]\nmembers = ["crates/x"]\nresolver = "2"\n')
        self.write("crates/x/Cargo.toml", '[package]\nname = "x"\nversion = "0.1.0"\nedition = "2021"\n')
        self.write("crates/x/src/lib.rs", "")
        self.write("crates/x/specs/mini.qnt", QNT)
        self.write("crates/x/tests/mini_test.rs", "#[test]\nfn bumps() {}\n")
        self.write("mbt-replays/mini.json", '{"spec": "crates/x/specs/mini.qnt", "excluded_runs": ["brokenTest"]}')
        self.write("specs/requirements/mini/scenarios.feature", FEATURE)
        self.save()
        trace_snapshot.write(root, rt.contexts(Tree(root)), self.pekko, io.StringIO())

    def write(self, path: str, text: str):
        target = self.root / path
        target.parent.mkdir(parents=True, exist_ok=True)
        target.write_text(text, encoding="utf-8")

    def save(self):
        for name, data in (("srs", self.srs), ("ears", self.ears), ("links", self.links)):
            self.write(f"specs/requirements/mini/{name}.yaml", yaml.safe_dump(data, allow_unicode=True))
        self.write("ledger/nodes.yaml", yaml.safe_dump(self.ledger, allow_unicode=True))

    def edit(self, path: str, old: str, new: str):
        target = self.root / path
        text = target.read_text(encoding="utf-8")
        assert old in text, old
        target.write_text(text.replace(old, new), encoding="utf-8")

    def rules(self) -> set[str]:
        return {f.rule for f in rt.findings(Tree(self.root))}


class FindingsTests(unittest.TestCase):
    def setUp(self):
        self.tmp = tempfile.mkdtemp()
        self.fx = Fixture(Path(self.tmp))

    def tearDown(self):
        shutil.rmtree(self.tmp)

    def assertFails(self, rule: str):
        found = rt.findings(Tree(self.fx.root))
        self.assertIn(rule, {f.rule for f in found}, [f.render() for f in found])

    def test_the_intact_domain_has_no_findings(self):
        self.assertEqual([f.render() for f in rt.findings(Tree(self.fx.root))], [])

    def test_two_level_crate_spec_passes_and_hidden_crate_fails(self):
        self.fx.write("Cargo.toml", '[workspace]\nmembers = ["crates/x", "crates/actor/bundle"]\nresolver = "2"\n')
        self.fx.write(
            "crates/actor/bundle/Cargo.toml",
            '[package]\nname = "fraktor-actor"\nversion = "0.1.0"\nedition = "2021"\n',
        )
        self.fx.write("crates/actor/bundle/src/lib.rs", "")
        self.fx.write("crates/actor/bundle/specs/mini.qnt", QNT)
        self.fx.links["quint"]["spec"] = "crates/actor/bundle/specs/mini.qnt"
        self.fx.write(
            "mbt-replays/mini.json",
            '{"spec": "crates/actor/bundle/specs/mini.qnt", "excluded_runs": ["brokenTest"]}',
        )
        self.fx.save()
        self.assertEqual([f.render() for f in rt.findings(Tree(self.fx.root))], [])

        # Hiding crates/actor/bundle from workspace members fails and names it.
        self.fx.write("Cargo.toml", '[workspace]\nmembers = ["crates/x"]\nresolver = "2"\n')
        found = [f.render() for f in rt.findings(Tree(self.fx.root))]
        self.assertTrue(any("crates/actor/bundle/Cargo.toml" in item for item in found), found)

    def test_contract_references_identify_the_affected_property(self):
        contract = {"pekko_sources": [f"{SPEC_PATH}:3-5"]}
        implementation = {
            "contract": "mini-nonnegative",
            "quint": ["crates/x/specs/mini.qnt#nonNegative"],
            "rule": "増加後の値を検査する",
        }
        profile = {"scope": "増加後も値は負にならない", "quint": ["crates/x/specs/mini.qnt#bumpTest"], "mbt": ["mini"]}
        self.fx.links["public_contracts"] = {"mini-nonnegative": contract}
        self.fx.links["implementation_properties"] = {"check-after-bump": implementation}
        self.fx.write("docs/verification/public-api-coverage.tsv", "api\tprofile\npub fn bump()\tmini-nonnegative\n")

        def findings():
            self.fx.save()
            self.fx.write("docs/verification/public-api-evidence.json", json.dumps({"mini-nonnegative": profile}))
            return [f.render() for f in rt.findings(Tree(self.fx.root))]

        self.assertEqual(findings(), [])
        for owner, field, diagnosis in (
            (implementation, "contract", "check-after-bump: contract"),
            (contract, "pekko_sources", "mini-nonnegative: pekko_sources"),
            (profile, "quint", "mini-nonnegative: quint"),
            (profile, "mbt", "mini-nonnegative: mbt"),
        ):
            with self.subTest(field=field):
                original = owner.pop(field)
                actual = findings()
                self.assertTrue(any(diagnosis in item for item in actual), actual)
                owner[field] = original

    def test_stash_contract_and_implementation_cannot_both_disappear(self):
        contract = "stash-buffer-lending"
        self.fx.write(
            "docs/verification/public-api-coverage.tsv",
            f"api\tprofile\npub fn fraktor_actor_typed_kernel::stash::StashBuffer::exists(&self) -> bool\t{contract}\n",
        )
        self.fx.write("docs/verification/public-api-evidence.json", json.dumps({contract: {"mbt": [contract]}}))
        (ctx,) = rt.contexts(Tree(self.fx.root))
        stash = rt.trace_rules.Context(ctx.tree, replace(ctx.domain, name="stash"), ctx.patterns)
        found = {(f.rule, f.key) for f in rt.trace_contracts.check_public_contracts(stash)}
        self.assertEqual(found, {("public-contract", contract)})

    def test_dropping_a_scenario_link_fails(self):
        del self.fx.links["scenarios"]["SCN-MN-001"]
        self.fx.save()
        self.assertFails("scenario-links")

    def test_renaming_a_run_fails_on_both_sides(self):
        self.fx.edit("crates/x/specs/mini.qnt", "run bumpTest", "run bumpRenamedTest")
        found = {(f.rule, f.key) for f in rt.findings(Tree(self.fx.root))}
        self.assertIn(("quint-symbol", "SCN-MN-001.bumpTest"), found)
        self.assertIn(("quint-untraced", "run.bumpRenamedTest"), found)

    def test_an_untraced_invariant_or_action_fails(self):
        self.fx.edit("crates/x/specs/mini.qnt", "    nonNegative,\n", "    nonNegative,\n    small,\n")
        self.fx.edit("crates/x/specs/mini.qnt", "    reset,\n", "    reset,\n    halve(2),\n")
        found = {(f.rule, f.key) for f in rt.findings(Tree(self.fx.root))}
        self.assertIn(("quint-untraced", "invariant.small"), found)
        self.assertIn(("quint-untraced", "action.halve"), found)

    def test_an_ears_text_off_its_pattern_fails(self):
        self.fx.ears["requirements"][0]["text"] = "数を増やすと、数は負にならない。"
        self.fx.save()
        self.assertFails("ears-pattern")

    def test_an_ears_text_matching_another_pattern_fails(self):
        self.fx.ears["requirements"][0]["text"] = (
            "もし数を増やした場合、システムは数を負にしないようにしなければならない。"
        )
        self.fx.save()
        self.assertFails("ears-pattern")

    def test_a_pekko_line_past_the_end_fails(self):
        self.fx.links["scenarios"]["SCN-MN-001"]["pekko_sources"] = [f"{SPEC_PATH}:3-99"]
        self.fx.save()
        self.assertFails("pekko-ref")

    def test_a_pekko_file_missing_from_the_snapshot_fails(self):
        self.fx.links["scenarios"]["SCN-MN-001"]["pekko_sources"].append("pekko/Other.scala:1")
        self.fx.save()
        self.assertFails("pekko-ref")

    def test_dropping_a_source_case_binding_fails(self):
        self.fx.links["source_cases"].pop(1)
        self.fx.save()
        self.assertFails("source-case")

    def _duplicate_the_first_case(self) -> list[dict]:
        """原典に「never goes negative」と同じ名前のケースをもう1つ（20 行）置いたスナップショットにする。"""
        path = self.fx.root / "specs/requirements/mini/pekko-snapshot.json"
        snapshot = json.loads(path.read_text(encoding="utf-8"))
        cases = snapshot["files"][SPEC_PATH]["cases"]
        cases.append({"line": 20, "name": "never goes negative"})
        path.write_text(json.dumps(snapshot), encoding="utf-8")
        self.fx.ledger["nodes"][0]["cases"]["total"] = len(cases)
        return cases

    def test_a_line_tells_apart_cases_with_the_same_name(self):
        first = self._duplicate_the_first_case()[0]
        self.fx.links["source_cases"][0]["line"] = first["line"]
        self.fx.links["source_cases"].append(
            {"node": SPEC_PATH, "case": "never goes negative", "line": 20, "gaps": ["GAP-MN-001"]}
        )
        self.fx.save()
        self.assertEqual([f.render() for f in rt.findings(Tree(self.fx.root))], [])
        ctx = next(c for c in rt.contexts(Tree(self.fx.root)) if c.domain.name == "mini")
        counts = trace_ledger.case_counts(ctx)
        self.assertEqual((counts.total, counts.bound, counts.holes), (4, 1, 2))

    def test_a_line_bound_case_leaves_its_namesake_unbound(self):
        first = self._duplicate_the_first_case()[0]
        self.fx.links["source_cases"][0]["line"] = first["line"]
        self.fx.save()
        self.assertFails("source-case")

    def test_an_empty_line_binds_by_name(self):
        self.fx.links["source_cases"][0]["line"] = None
        self.fx.save()
        self.assertEqual([f.render() for f in rt.findings(Tree(self.fx.root))], [])

    def test_a_line_off_the_source_fails(self):
        self.fx.links["source_cases"][0]["line"] = 999
        self.fx.save()
        self.assertFails("source-case")

    def test_a_case_named_off_the_source_fails(self):
        self.fx.links["source_cases"][1]["case"] = "logs a bump"
        self.fx.save()
        self.assertFails("source-case")

    def test_a_node_missing_from_the_ledger_fails(self):
        self.fx.ledger["nodes"] = []
        self.fx.save()
        self.assertFails("ledger")

    def test_a_ledger_count_off_the_source_fails(self):
        self.fx.ledger["nodes"][0]["cases"]["total"] = 4
        self.fx.save()
        self.assertFails("ledger")

    def test_a_case_the_ledger_did_not_exclude_must_be_bound(self):
        self.fx.ledger["nodes"][0]["cases"]["excluded"] = []
        self.fx.save()
        self.assertFails("source-case")

    def test_an_excluded_row_needs_a_reason_and_an_approval(self):
        self.fx.ledger["nodes"][0]["cases"]["excluded"] = []
        self.fx.links["source_cases"].append(
            {"node": SPEC_PATH, "case": "uses the JVM", "excluded": {"reason": "Java"}}
        )
        self.fx.save()
        self.assertFails("source-case")
        self.fx.links["source_cases"][-1]["excluded"]["approval"] = "docs/pekko-differences/336-no-std-catcher.yaml"
        self.fx.save()
        self.assertFails("source-case")
        self.fx.write("docs/pekko-differences/336-no-std-catcher.yaml", "topic: 'uses the JVM'\ncategory: Java 固有\n")
        self.assertEqual(self.fx.rules(), set())

    def test_an_excluded_approval_yaml_matches_escaped_single_quotes(self):
        self.fx.ledger["nodes"][0]["cases"]["excluded"] = []
        self.fx.edit("specs/requirements/mini/pekko-snapshot.json", "uses the JVM", "doesn't restart")
        self.fx.links["source_cases"].append(
            {
                "node": SPEC_PATH,
                "case": "doesn't restart",
                "excluded": {"reason": "Java", "approval": "docs/pekko-differences/336-no-std-catcher.yaml"},
            }
        )
        self.fx.write("docs/pekko-differences/336-no-std-catcher.yaml", "topic: 'doesn''t restart'\n")
        self.fx.save()
        self.assertEqual(self.fx.rules(), set())

    def test_an_excluded_row_naming_the_ledger_needs_the_ledger_row(self):
        self.fx.ledger["nodes"][0]["cases"]["excluded"] = []
        self.fx.links["source_cases"].append(
            {"node": SPEC_PATH, "case": "uses the JVM", "excluded": {"reason": "Java", "approval": "ledger/nodes.yaml"}}
        )
        self.fx.save()
        self.assertFails("source-case")

    def test_an_untraced_invariant_on_the_same_line_fails(self):
        self.fx.edit("crates/x/specs/mini.qnt", "    nonNegative,\n", "    nonNegative, small,\n")
        self.fx.edit("crates/x/specs/mini.qnt", "  val invariant", "  val small = n < 10\n  val invariant")
        self.assertFails("quint-untraced")

    def test_infix_and_and_all_block_invariants_are_parsed(self):
        self.fx.edit(
            "crates/x/specs/mini.qnt",
            "  val invariant = and {\n    nonNegative,\n  }",
            "  val small = n < 10\n  val invariant = nonNegative and small",
        )
        self.assertFails("quint-untraced")
        self.fx.edit(
            "crates/x/specs/mini.qnt",
            "  val invariant = nonNegative and small",
            "  val invariant: bool = all {\n    nonNegative,\n  }",
        )
        self.assertEqual(self.fx.rules(), set())
        self.fx.edit(
            "crates/x/specs/mini.qnt",
            "    nonNegative,\n  }",
            "    nonNegative,\n  } val unrelated = nonNegative and small",
        )
        self.assertEqual(self.fx.rules(), set())

    def test_invariant_after_all_block_is_reported_when_untraced(self):
        self.fx.edit(
            "crates/x/specs/mini.qnt",
            "  val invariant = and {\n    nonNegative,\n  }",
            "  val small = n < 10\n  val invariant = all { nonNegative } and small",
        )
        found = {(f.rule, f.key) for f in rt.findings(Tree(self.fx.root))}
        self.assertEqual(found, {("quint-untraced", "invariant.small")})

    def test_actions_on_one_line_are_each_read(self):
        self.fx.edit(
            "crates/x/specs/mini.qnt", "    bump,\n    reset,\n", "    bump, reset, nondet k = oneOf(Set(1, 2)) bump,\n"
        )
        self.assertEqual(self.fx.rules(), set())
        self.fx.edit("crates/x/specs/mini.qnt", "bump, reset,", "bump, reset, init,")
        self.fx.edit("crates/x/specs/mini.qnt", "  action init =", "  action halt = n' = n\n  action init =")
        self.fx.edit("crates/x/specs/mini.qnt", "bump, reset, init,", "bump, reset, halt,")
        self.assertFails("quint-untraced")

    def test_a_spec_outside_the_ci_glob_fails(self):
        self.fx.write("docs/specs/mini.qnt", QNT)
        self.fx.links["quint"]["spec"] = "docs/specs/mini.qnt"
        for replay in ("mbt-replays/mini.json",):
            self.fx.edit(replay, "crates/x/specs/mini.qnt", "docs/specs/mini.qnt")
        self.fx.save()
        self.assertFails("quint-symbol")

    def test_extra_invariants_must_be_a_list_of_names(self):
        for value in ([{}], "nonNegative", {"x": 1}, 0, None):
            with self.subTest(value=value):
                self.fx.links["quint"]["extra_invariants"] = value
                self.fx.save()
                findings = rt.findings(Tree(self.fx.root))
                self.assertTrue(any(f.rule == "load" and "extra_invariants" in f.message for f in findings))
                self.assertFalse(any(f.rule == "internal" for f in findings))

    def test_a_requirement_that_is_not_a_mapping_is_a_load_error(self):
        self.fx.ears["requirements"].append(None)
        self.fx.save()
        self.assertFails("load")

    def test_an_examples_cell_is_part_of_the_scenario(self):
        outline = FEATURE.replace(
            "  シナリオ: 増やしても負にならない", "  シナリオアウトライン: 増やしても負にならない"
        ).replace("ならば n は負でない", "ならば n は <結果>\n\n    例:\n      | 結果 |\n      | 負でない |")
        changed = outline.replace("| 負でない |", "| 正である |")
        self.assertIsNone(parse_feature(outline)[2])
        self.assertNotEqual(parse_feature(outline)[0][0].steps, parse_feature(changed)[0][0].steps)

    def test_a_misnamed_step_root_fails(self):
        self.fx.links["quint"]["step_action"] = "stpe"
        self.fx.save()
        self.assertFails("quint-symbol")

    def test_an_untagged_scenario_under_a_rule_fails(self):
        self.fx.write(
            "specs/requirements/mini/scenarios.feature",
            FEATURE
            + """
  ルール: 規則
    シナリオ: タグの無いシナリオ
      前提 n が 0 である
      ならば n は負でない
""",
        )
        self.assertFails("scenario-tags")

    def test_a_requirement_without_an_id_is_a_load_error(self):
        self.fx.ears["requirements"].append({"parent": "SRS-MN-001", "text": "x"})
        self.fx.save()
        self.assertFails("load")

    def test_a_snapshot_that_is_not_a_mapping_is_a_load_error(self):
        self.fx.write("specs/requirements/mini/pekko-snapshot.json", "[1]\n")
        self.assertFails("load")

    def test_an_srs_parent_cycle_fails(self):
        self.fx.srs["requirements"].append(
            {"id": "SRS-MN-002", "parent": "SRS-MN-001", "title": "x", "status": "reverse-draft"}
        )
        self.fx.srs["requirements"][1]["parent"] = "SRS-MN-002"
        self.fx.save()
        self.assertFails("srs-parent")

    def test_a_run_inside_a_block_comment_is_not_read(self):
        self.fx.edit(
            "crates/x/specs/mini.qnt", "  run brokenTest", "  /*\n  run obsoleteTest = init\n  */\n  run brokenTest"
        )
        self.assertEqual(self.fx.rules(), set())

    def test_a_requirement_id_that_is_not_a_string_is_a_load_error(self):
        self.fx.ears["requirements"].append({"id": ["EARS-MN-002"], "parent": "SRS-MN-001"})
        self.fx.save()
        self.assertFails("load")

    def test_a_scenario_id_off_the_domain_code_fails(self):
        self.fx.edit("specs/requirements/mini/scenarios.feature", "@SCN-MN-001", "@SCN-XX-001")
        self.fx.links["scenarios"] = {"SCN-XX-001": self.fx.links["scenarios"]["SCN-MN-001"]}
        self.fx.links["source_cases"][0]["scenarios"] = ["SCN-XX-001"]
        self.fx.save()
        self.assertFails("scenario-tags")

    def test_brackets_inside_a_string_do_not_end_the_block(self):
        self.fx.edit("crates/x/specs/mini.qnt", "    nonNegative,\n  }", '    "}" == "}", nonNegative,\n  }')
        self.fx.edit("crates/x/specs/mini.qnt", "    bump,\n", '    tagged(")"), bump,\n')
        self.fx.edit(
            "crates/x/specs/mini.qnt", "  val nonNegative", "  action tagged(s: str) = n' = n\n  val nonNegative"
        )
        self.fx.links["scenarios"]["SCN-MN-001"]["quint_actions"].append("tagged")
        self.fx.save()
        self.assertEqual(self.fx.rules(), set())

    def test_a_pipe_inside_a_cell_differs_from_two_cells(self):
        one = FEATURE.replace("前提 n が 0 である", "前提 n が次の値である\n      | a \\| b |")
        two = FEATURE.replace("前提 n が 0 である", "前提 n が次の値である\n      | a | b |")
        self.assertNotEqual(parse_feature(one)[0][0].steps, parse_feature(two)[0][0].steps)

    def test_a_duplicated_yaml_key_is_a_load_error(self):
        text = (self.fx.root / "specs/requirements/mini/ears.yaml").read_text(encoding="utf-8")
        self.fx.write("specs/requirements/mini/ears.yaml", text + "requirements: []\n")
        self.assertFails("load")

    def test_a_scenario_link_that_is_not_a_mapping_is_a_load_error(self):
        self.fx.links["scenarios"]["SCN-MN-001"] = None
        self.fx.save()
        self.assertFails("load")
        self.assertNotIn("internal", self.fx.rules())

    def test_a_rule_that_throws_becomes_a_finding(self):
        def broken(ctx):
            raise KeyError("x")
            yield

        rules = rt.RULES
        rt.RULES = [*rules, broken]
        try:
            self.assertFails("internal")
        finally:
            rt.RULES = rules

    def test_a_duplicated_ears_id_fails(self):
        self.fx.ears["requirements"].append(dict(self.fx.ears["requirements"][0]))
        self.fx.save()
        self.assertFails("id")

    def test_a_domain_without_links_is_still_checked(self):
        (self.fx.root / "specs/requirements/mini/links.yaml").unlink()
        self.assertFails("load")

    def test_a_step_table_cell_is_part_of_the_scenario(self):
        table = FEATURE.replace("前提 n が 0 である", "前提 n が次の値である\n      | n |\n      | 0 |")
        changed = table.replace("| 0 |", "| 1 |")
        self.assertNotEqual(parse_feature(table)[0][0].steps, parse_feature(changed)[0][0].steps)

    def test_counts_split_bound_excluded_other_and_holes(self):
        out = io.StringIO()
        rt.check_all(self.fx.root, out)
        self.assertIn("原典のケース 3：結べた 1、外した 1、ほかの領域 0、穴 1", out.getvalue())

    def test_an_ears_without_a_negative_control_or_gap_fails(self):
        self.fx.links["negative_control_runs"]["brokenTest"]["ears_ids"] = []
        self.fx.save()
        self.assertFails("ears-negative-control")
        self.fx.links["gaps"].append(
            {"id": "GAP-MN-002", "kind": "invariant-gap", "issue": "#2", "ears_ids": ["EARS-MN-001"]}
        )
        self.fx.save()
        self.assertNotIn("ears-negative-control", self.fx.rules())

    def test_reviewed_without_a_reviewer_fails(self):
        item = self.fx.ears["requirements"][0]
        item.update(status="reviewed", reviewed_by="", reviewed_at="2026-12-07", reviewed_hash=review_hash(item))
        self.fx.save()
        self.assertFails("review")

    def test_a_reviewed_item_that_changed_fails(self):
        item = self.fx.ears["requirements"][0]
        item.update(status="reviewed", reviewed_by="owner", reviewed_at="2026-12-07")
        item["reviewed_hash"] = review_hash(item)
        self.fx.save()
        self.assertEqual(self.fx.rules(), set())
        item["text"] = "数を増やしたとき、システムは数を0以上に保たなければならない。"
        self.fx.save()
        self.assertFails("review")

    def test_a_broken_feature_fails(self):
        self.fx.edit("specs/requirements/mini/scenarios.feature", "    もし n を増やす\n", "  背景:\n")
        self.assertFails("gherkin-syntax")

    def test_a_scenario_without_ears_fails_and_leaves_the_ears_bare(self):
        self.fx.edit("specs/requirements/mini/scenarios.feature", " @EARS-MN-001", "")
        self.assertFails("scenario-tags")
        self.assertFails("ears-scenario")

    def test_a_gap_without_an_issue_fails(self):
        self.fx.links["gaps"][0]["issue"] = None
        self.fx.save()
        self.assertFails("gap")

    def test_a_missing_rust_test_fails(self):
        self.fx.edit("crates/x/tests/mini_test.rs", "fn bumps", "fn bumped")
        self.assertFails("rust-test")

    def test_a_linked_run_the_replay_excludes_fails(self):
        self.fx.write(
            "mbt-replays/mini.json", '{"spec": "crates/x/specs/mini.qnt", "excluded_runs": ["brokenTest", "bumpTest"]}'
        )
        self.assertFails("mbt")

    def test_a_replay_excluded_run_named_in_the_link_reason_passes(self):
        self.fx.write(
            "mbt-replays/mini.json", '{"spec": "crates/x/specs/mini.qnt", "excluded_runs": ["brokenTest", "bumpTest"]}'
        )
        self.fx.links["scenarios"]["SCN-MN-001"]["mbt_excluded_reason"] = "bumpTest は再生できない"
        self.fx.save()
        found = rt.findings(Tree(self.fx.root))
        self.assertNotIn("mbt", {f.rule for f in found}, [f.render() for f in found])

    def test_an_id_off_the_domain_code_fails(self):
        self.fx.srs["requirements"][1]["id"] = "SRS-XX-001"
        self.fx.ears["requirements"][0]["parent"] = "SRS-XX-001"
        self.fx.save()
        self.assertFails("id")

    def test_an_srs_with_a_missing_parent_fails(self):
        self.fx.srs["requirements"][1]["parent"] = "SRS-MN-009"
        self.fx.save()
        self.assertFails("srs-parent")

    def test_a_missing_domain_file_fails(self):
        (self.fx.root / "specs/requirements/mini/srs.yaml").unlink()
        self.assertFails("load")

    def test_another_domain_without_a_reason_or_spec_fails(self):
        self.fx.links["source_cases"][1] = {
            "node": SPEC_PATH,
            "case": "logs the bump",
            "other_domain": {"domain": "mini_log", "spec": "crates/x/specs/no.qnt"},
        }
        self.fx.links["gaps"] = []
        self.fx.save()
        keys = {(f.rule, f.message[:8]) for f in rt.findings(Tree(self.fx.root))}
        self.assertEqual(
            {k for k in keys if k[0] == "other-domain"},
            {("other-domain", "ほかの領域に任せ"), ("other-domain", "領域 mini_")},
        )

    def test_a_pending_domain_passes_and_is_listed(self):
        self.fx.links["source_cases"][1] = {
            "node": SPEC_PATH,
            "case": "logs the bump",
            "other_domain": {"domain": "mini_log", "spec": "crates/x/specs/mini.qnt", "reason": "ログは別の仕様"},
        }
        self.fx.links["gaps"] = []
        self.fx.save()
        self.assertEqual(self.fx.rules(), set())
        out = io.StringIO()
        rt.check_all(self.fx.root, out)
        self.assertIn("置き場待ちの領域: mini_log", out.getvalue())


class SnapshotTests(unittest.TestCase):
    def test_invalid_case_wrappers_report_a_finding_and_skip_only_that_domain(self):
        with tempfile.TemporaryDirectory() as tmp:
            fx = Fixture(Path(tmp))
            valid = rt.contexts(Tree(fx.root))
            for value in (None, "wrapper", [None], ["bad name"]):
                with self.subTest(value=value):
                    fx.links["pekko"]["case_wrappers"] = value
                    fx.save()
                    invalid = rt.contexts(Tree(fx.root))
                    out = io.StringIO()
                    self.assertEqual(trace_snapshot.verify(fx.root, invalid + valid, fx.pekko, out), 1)
                    self.assertIn("case_wrappers", out.getvalue())
                    self.assertTrue(any("case_wrappers" in f.render() for f in rt.findings(Tree(fx.root))))
                    self.assertEqual(trace_snapshot.write(fx.root, invalid, fx.pekko, io.StringIO()), 1)

    def test_verify_fails_when_the_source_moved(self):
        with tempfile.TemporaryDirectory() as tmp:
            fx = Fixture(Path(tmp))
            targets = rt.contexts(Tree(fx.root))
            self.assertEqual(trace_snapshot.verify(fx.root, targets, fx.pekko, io.StringIO()), 0)
            (fx.pekko / SPEC_PATH).write_text("// moved\n" + PEKKO_SPEC)
            git(fx.pekko, "commit", "-qam", "move")
            fx.links["pekko"]["commit"] = git(fx.pekko, "rev-parse", "HEAD").strip()
            fx.save()
            self.assertEqual(trace_snapshot.verify(fx.root, rt.contexts(Tree(fx.root)), fx.pekko, io.StringIO()), 1)

    def test_write_keeps_the_snapshot_when_a_source_file_is_missing(self):
        with tempfile.TemporaryDirectory() as tmp:
            fx = Fixture(Path(tmp))
            snapshot = fx.root / "specs/requirements/mini/pekko-snapshot.json"
            before = snapshot.read_text(encoding="utf-8")
            git(fx.pekko, "rm", "-q", SPEC_PATH)
            git(fx.pekko, "commit", "-qm", "drop")
            fx.links["pekko"]["commit"] = git(fx.pekko, "rev-parse", "HEAD").strip()
            fx.save()
            out = io.StringIO()
            self.assertEqual(trace_snapshot.write(fx.root, rt.contexts(Tree(fx.root)), fx.pekko, out), 1)
            self.assertIn(SPEC_PATH, out.getvalue())
            self.assertEqual(snapshot.read_text(encoding="utf-8"), before)

    def test_cases_are_read_with_their_lines(self):
        self.assertEqual(
            trace_snapshot.spec_cases(PEKKO_SPEC),
            [
                {"line": 3, "name": "never goes negative"},
                {"line": 6, "name": "logs the bump"},
                {"line": 8, "name": "uses the JVM"},
            ],
        )
        intercept = '  "creating a top-level actor" in EventFilter[Ex](occurrences = 1).intercept {\n  }\n'
        self.assertEqual(trace_snapshot.spec_cases(intercept), [{"line": 1, "name": "creating a top-level actor"}])

    def test_assert_all_stages_stopped_case_is_read_with_its_line(self):
        spec = 'class StreamSpec {\n  "manual probes" in assertAllStagesStopped {\n  }\n}\n'
        self.assertEqual(trace_snapshot.spec_cases(spec), [])
        cases = trace_snapshot.spec_cases(spec, case_wrappers=("assertAllStagesStopped",))
        self.assertEqual(cases, [{"line": 2, "name": "manual probes"}])

    def test_flat_spec_cases_keep_their_lines_across_behaviors(self):
        spec = 'behavior.of("first")\n  it should "emit" in { }\nbehavior.of("second")\n  it should "emit" in { }'
        self.assertEqual(trace_snapshot.spec_cases(spec), [{"line": 2, "name": "emit"}, {"line": 4, "name": "emit"}])

    def test_within_case_is_read_with_its_line(self):
        spec = 'class ResizerSpec {\n  "backoff" in within(10.seconds) {\n  }\n}\n'
        self.assertEqual(trace_snapshot.spec_cases(spec), [{"line": 2, "name": "backoff"}])

    def test_unconfigured_domain_ignores_other_domains_wrappers(self):
        spec = '"remote" in withAssociation { }\n"stream" in assertAllStagesStopped { }\n"plain" in { }'
        self.assertEqual(trace_snapshot.spec_cases(spec), [{"line": 3, "name": "plain"}])

    def test_with_association_cases_keep_their_declaration_lines(self):
        spec = (
            '"idle" in withAssociation { (_, address) => }\n'
            '"echo" in withAssociation {\n'
            '  (system, address) => }\n'
            '"unrelated" in withAssociationExtra { }\n'
        )
        cases = trace_snapshot.spec_cases(spec, case_wrappers=("withAssociation",))
        self.assertEqual(cases, [{"line": 1, "name": "idle"}, {"line": 2, "name": "echo"}])

    def test_cases_with_multiline_tagged_as_are_read(self):
        spec = 'class S {\n  "wrapped case" taggedAs\n  TimingTest in {\n  }\n}\n'
        self.assertEqual(trace_snapshot.spec_cases(spec), [{"line": 2, "name": "wrapped case"}])
        three_lines = 'class S {\n  "split case" taggedAs(\n    TimingTest\n  ) in {\n  }\n  "next" in {\n  }\n}\n'
        self.assertEqual(
            trace_snapshot.spec_cases(three_lines), [{"line": 2, "name": "split case"}, {"line": 6, "name": "next"}]
        )

    def test_fixture_cases_inline_and_multiline_are_read(self):
        spec = (
            "class S {\n"
            '  "inline fixture case" in new CustomFixture {\n'
            "  }\n"
            '  "multiline fixture case" in\n'
            "    new AnotherFixture {\n"
            "  }\n"
            '  "tagged fixture case" taggedAs SlowTest in new SomeFixture {\n'
            "  }\n"
            '  "plain case" in {\n'
            "  }\n"
            "}\n"
        )
        self.assertEqual(
            trace_snapshot.spec_cases(spec),
            [
                {"line": 2, "name": "inline fixture case"},
                {"line": 4, "name": "multiline fixture case"},
                {"line": 7, "name": "tagged fixture case"},
                {"line": 9, "name": "plain case"},
            ],
        )


class ChangedTests(unittest.TestCase):
    """PR ごとの検査は base と head の差だけで落とす。"""

    def setUp(self):
        self.tmp = tempfile.mkdtemp()
        self.fx = Fixture(Path(self.tmp))
        shutil.rmtree(self.fx.pekko)
        git(self.fx.root, "init", "-q")
        git(self.fx.root, "add", ".")
        git(self.fx.root, "commit", "-qm", "base")
        self.base = git(self.fx.root, "rev-parse", "HEAD").strip()
        self.env = {k: os.environ.pop(k, None) for k in ("PR_NUMBER", "MERGE_GROUP_HEAD_REF")}

    def tearDown(self):
        for key, value in self.env.items():
            if value is not None:
                os.environ[key] = value
        shutil.rmtree(self.tmp)

    def changed(self) -> int:
        return rt.check_changed(self.fx.root, self.base, io.StringIO())

    def test_an_untraced_run_this_change_adds_fails(self):
        self.fx.edit("crates/x/specs/mini.qnt", "  run brokenTest", "  run extraTest = init\n  run brokenTest")
        self.assertEqual(self.changed(), 1)

    def test_a_new_break_on_a_key_the_base_already_flags_fails(self):
        self.fx.links["gaps"][0]["issue"] = None
        self.fx.save()
        git(self.fx.root, "commit", "-qam", "main has a gap without an issue")
        self.base = git(self.fx.root, "rev-parse", "HEAD").strip()
        self.fx.links["gaps"][0]["ears_ids"] = ["EARS-MN-009"]
        self.fx.save()
        self.assertEqual(self.changed(), 1)

    def test_a_finding_already_on_the_base_does_not_fail_a_bystander(self):
        self.fx.edit("crates/x/specs/mini.qnt", "  run brokenTest", "  run extraTest = init\n  run brokenTest")
        git(self.fx.root, "commit", "-qam", "main drifts")
        self.base = git(self.fx.root, "rev-parse", "HEAD").strip()
        self.fx.write("crates/x/tests/other.rs", "fn unrelated() {}\n")
        self.assertEqual(self.changed(), 0)

    def test_a_named_exclusion_lets_the_pr_through_in_the_queue_too(self):
        self.fx.edit("crates/x/specs/mini.qnt", "  run brokenTest", "  run extraTest = init\n  run brokenTest")
        self.fx.write(
            "specs/requirements/trace-exclusions.yaml", "exclusions:\n  - pr: 42\n    reason: 先に開いた PR\n"
        )
        os.environ["MERGE_GROUP_HEAD_REF"] = "refs/heads/gh-readonly-queue/main/pr-42-abc"
        self.assertEqual(self.changed(), 0)
        os.environ["MERGE_GROUP_HEAD_REF"] = "refs/heads/gh-readonly-queue/main/pr-43-abc"
        self.assertEqual(self.changed(), 1)


class PatternTableTests(unittest.TestCase):
    def test_each_example_matches_only_its_own_pattern(self):
        import re

        from trace_model import load_patterns

        catalog = load_patterns(Tree(HERE.parents[1]))
        self.assertEqual(catalog.errors, ())
        self.assertEqual(catalog.dialects, ("ja", "en"))
        examples = {
            "ja": {
                "ubiquitous": "アクターは、常に自分自身を監視しないようにしなければならない。",
                "event_driven": "子が停止したとき、システムは親へ知らせなければならない。",
                "state_driven": "停止処理中の間、アクターは監視一覧を空に保たなければならない。",
                "unwanted": "もし監視していない相手の通知を受けた場合、アクターは捨てなければならない。",
                "optional": "debug.lifecycle が有効な場合、アクターは監視の記録を出さなければならない。",
            },
            "en": {
                "ubiquitous": "The actor shall never watch itself.",
                "event_driven": "When a child terminates within 0.5s, the system shall notify 1 parent via ActorRef.tell.",
                "state_driven": "While stopping, the actor shall keep its watch set empty.",
                "unwanted": "If a notification arrives for an unwatched actor, then the actor shall ignore it.",
                "optional": "Where debug.lifecycle is enabled, the actor shall log lifecycle events.",
            },
        }
        for dialect, dialect_examples in examples.items():
            table = catalog.by_dialect[dialect]
            self.assertEqual(set(table), set(dialect_examples))
            for pattern_id, text in dialect_examples.items():
                matched = [pid for pid, row in table.items() if re.fullmatch(row["regex"], text)]
                self.assertEqual(matched, [pattern_id], f"{dialect}: {text}")


class EnglishDialectTests(unittest.TestCase):
    ENGLISH_FEATURE = """# SPDX-License-Identifier: Apache-2.0
# language: en
Feature: mini

  @SCN-MN-001 @EARS-MN-001 @status:reverse-draft
  Scenario: incrementing never produces a negative count
    Given n is 0
    When n is incremented
    Then n is non-negative
"""

    def setUp(self):
        self.tmp = tempfile.mkdtemp()
        self.fx = Fixture(Path(self.tmp))

    def tearDown(self):
        shutil.rmtree(self.tmp)

    def _switch_to_english(self):
        self.fx.write("specs/requirements/mini/scenarios.feature", self.ENGLISH_FEATURE)
        self.fx.ears["requirements"][0]["text"] = "When n is incremented, the system shall keep n non-negative."
        self.fx.save()

    def test_english_domain_passes_and_preserves_step_count(self):
        self._switch_to_english()
        self.assertEqual([f.render() for f in rt.findings(Tree(self.fx.root))], [])
        scenarios, language, error = parse_feature(self.ENGLISH_FEATURE)
        self.assertIsNone(error)
        self.assertEqual(language, "en")
        self.assertEqual([len(s.steps) for s in scenarios], [3])

    def test_missing_language_header_fails_closed(self):
        no_header = self.ENGLISH_FEATURE.replace("# language: en\n", "")
        self.fx.write("specs/requirements/mini/scenarios.feature", no_header)
        self.fx.ears["requirements"][0]["text"] = "When n is incremented, the system shall keep n non-negative."
        self.fx.save()
        found = {(f.rule, f.key) for f in rt.findings(Tree(self.fx.root))}
        self.assertIn(("gherkin-syntax", "language"), found)

    def test_unsupported_and_unknown_dialects_fail_closed(self):
        french = """# SPDX-License-Identifier: Apache-2.0
# language: fr
Fonctionnalité: mini

  @SCN-MN-001 @EARS-MN-001 @status:reverse-draft
  Scénario: augmenter ne devient jamais négatif
    Soit n égal à 0
    Quand on augmente n
    Alors n est positif ou nul
"""
        self.fx.write("specs/requirements/mini/scenarios.feature", french)
        found = {(f.rule, f.key) for f in rt.findings(Tree(self.fx.root))}
        self.assertIn(("gherkin-syntax", "language"), found)

        unknown = self.ENGLISH_FEATURE.replace("# language: en", "# language: xx")
        self.fx.write("specs/requirements/mini/scenarios.feature", unknown)
        self.assertIn("gherkin-syntax", self.fx.rules())

        for invalid_header in ("# language: en2", "# language: 123"):
            with self.subTest(header=invalid_header):
                self._switch_to_english()
                self.fx.write(
                    "specs/requirements/mini/scenarios.feature",
                    self.ENGLISH_FEATURE.replace("# language: en", invalid_header),
                )
                found = {(f.rule, f.key) for f in rt.findings(Tree(self.fx.root))}
                self.assertIn(("gherkin-syntax", "language"), found)

    def test_mixed_language_statements_never_fall_back(self):
        # English feature + Japanese EARS must fail ears-pattern
        self.fx.write("specs/requirements/mini/scenarios.feature", self.ENGLISH_FEATURE)
        self.assertIn("ears-pattern", self.fx.rules())

        # Japanese feature + English EARS must fail ears-pattern
        self.fx.write("specs/requirements/mini/scenarios.feature", FEATURE)
        self.fx.ears["requirements"][0]["text"] = "When n is incremented, the system shall keep n non-negative."
        self.fx.save()
        self.assertIn("ears-pattern", self.fx.rules())

    def test_english_negative_controls_wrong_pattern_missing_response_and_ambiguous_match(self):
        self._switch_to_english()
        # Wrong pattern
        self.fx.ears["requirements"][0]["text"] = "If n is incremented, then the system shall keep n non-negative."
        self.fx.save()
        self.assertIn("ears-pattern", self.fx.rules())

        # Missing response
        self.fx.ears["requirements"][0]["text"] = "When n is incremented, the system shall ."
        self.fx.save()
        self.assertIn("ears-pattern", self.fx.rules())

        # Ambiguous match (two English patterns match the same statement)
        self.fx.ears["requirements"][0]["text"] = "When n is incremented, the system shall keep n non-negative."
        self.fx.save()
        self.fx.edit(
            "specs/requirements/ears-patterns.yaml",
            "regex: '^While \\S(?:.*\\S)?, the \\S(?:.*\\S)? shall \\S(?:.*\\S)?\\.$'",
            "regex: '^When \\S(?:.*\\S)?, the \\S(?:.*\\S)? shall \\S(?:.*\\S)?\\.$'",
        )
        self.assertIn("ears-pattern", self.fx.rules())

    def test_english_missing_tag_malformed_step_and_broken_run_fail(self):
        self._switch_to_english()
        self.fx.edit("specs/requirements/mini/scenarios.feature", " @EARS-MN-001", "")
        self.assertIn("scenario-tags", self.fx.rules())

        self._switch_to_english()
        self.fx.edit("specs/requirements/mini/scenarios.feature", "    When n is incremented\n", "  Background:\n")
        self.assertIn("gherkin-syntax", self.fx.rules())

        self._switch_to_english()
        self.fx.links["scenarios"]["SCN-MN-001"]["quint_runs"] = ["missingRunTest"]
        self.fx.save()
        self.assertIn("quint-symbol", self.fx.rules())

    def test_catalog_rejects_duplicate_ids_and_missing_variants(self):
        raw = PATTERNS.read_text(encoding="utf-8")
        # Duplicate pattern ID
        dup = raw + (
            "  - id: optional\n"
            "    name: duplicate\n"
            "    template: dup\n"
            "    regex: '^dup$'\n"
            "    dialects:\n"
            "      en:\n"
            "        name: dup\n"
            "        template: dup\n"
            "        regex: '^dup$'\n"
        )
        self.fx.write("specs/requirements/ears-patterns.yaml", dup)
        self.assertIn("load", self.fx.rules())

        # Missing English variant on a pattern
        loaded = yaml.safe_load(raw)
        loaded["patterns"][0].pop("dialects", None)
        self.fx.write("specs/requirements/ears-patterns.yaml", yaml.safe_dump(loaded, allow_unicode=True))
        self.assertIn("load", self.fx.rules())

    def test_historical_unmarked_catalog_works_as_japanese_only_across_base_and_head(self):
        unmarked = (
            "patterns:\n"
            "  - id: event_driven\n"
            "    name: 事象\n"
            "    template: <契機>とき、<主語>は<応答>なければならない。\n"
            "    regex: '^(?!もし)[^。]+とき、[^。]+は[^。]+なければならない。$'\n"
        )
        self.fx.write("specs/requirements/ears-patterns.yaml", unmarked)
        shutil.rmtree(self.fx.pekko)
        git(self.fx.root, "init", "-q")
        git(self.fx.root, "add", ".")
        git(self.fx.root, "commit", "-qm", "base-unmarked")
        base = git(self.fx.root, "rev-parse", "HEAD").strip()

        # Unmarked base validates Japanese cleanly, rejects English
        self.assertEqual([f.render() for f in rt.findings(Tree(self.fx.root))], [])
        self.fx.write("specs/requirements/mini/scenarios.feature", self.ENGLISH_FEATURE)
        self.assertIn("gherkin-syntax", self.fx.rules())

        # Head upgrades catalog and translates domain to English; check_changed passes
        self.fx.write("specs/requirements/ears-patterns.yaml", PATTERNS.read_text(encoding="utf-8"))
        self._switch_to_english()
        self.assertEqual(rt.check_changed(self.fx.root, base, io.StringIO()), 0)


class MultiSpecAndSyntaxTests(unittest.TestCase):
    def setUp(self):
        self.tmp = tempfile.mkdtemp()
        self.fx = Fixture(Path(self.tmp))

    def tearDown(self):
        shutil.rmtree(self.tmp)

    def test_guarded_step_and_conjunction_invariant_are_parsed(self):
        from trace_quint import quint_symbols

        qnt = """module m {
  action step = all {
    guard,
    any {
      nondet x = Set(1).oneOf()
      actA(x),
      actB,
    },
  }
  val invariant = invA
    and invB
    and invC
}
"""
        sym = quint_symbols(qnt, "invariant", "step")
        self.assertEqual(sym.missing_roots, [])
        self.assertEqual(sym.invariants, {"invA", "invB", "invC"})
        self.assertEqual(sym.actions, {"actA", "actB"})

    def test_typed_all_invariant_is_parsed(self):
        from trace_quint import quint_symbols

        qnt = """module m {
  action step = any { actA }
  val invariant: bool = all { invA, invB }
}
"""
        sym = quint_symbols(qnt, "invariant", "step")
        self.assertEqual(sym.missing_roots, [])
        self.assertEqual(sym.invariants, {"invA", "invB"})

    def test_and_chain_and_block_any_syntax_are_parsed(self):
        from trace_quint import quint_symbols

        qnt = """module m {
  var x: int
  action stepWith(flag: bool): bool = {
    nondet k = Set(1, 2).oneOf()
    any {
      { nondet j = Set(1).oneOf() alpha(k, j) },
      if (flag) bugBeta else gamma(k),
    }
  }
  action step = stepWith(false)
  val a = x >= 0
  val b = x <= 10
  val sub = a and b
  val c = x != 5
  val invariant = sub and c
  run okTest = step
}
"""
        sym = quint_symbols(qnt, "invariant", "step")
        self.assertEqual(sym.missing_roots, [])
        self.assertEqual(sym.invariants, {"a", "b", "c"})
        self.assertEqual(sym.actions, {"alpha", "bugBeta", "gamma"})
        self.assertEqual(sym.runs, {"okTest"})

    def test_block_conjunction_alias_is_expanded_for_veil_invariants(self):
        from trace_quint import quint_symbols

        qnt = """module m {
  var x: int
  action step = any { bump }
  val a = x >= 0
  val b = and {
    x <= 10,
    x != 5,
  }
  val subInvariant = and {
    a,
    b,
  }
  val invariant = subInvariant
  run okTest = step
}
"""
        sym = quint_symbols(qnt, "invariant", "step")
        self.assertEqual(sym.missing_roots, [])
        self.assertEqual(sym.invariants, {"a", "b"})

    def test_guarded_step_branches_collect_actions_without_guards(self):
        from trace_quint import quint_symbols

        qnt = """module m {
  var x: int
  val ready = x >= 0
  action reset = x' = 0
  action stop = x' = -1
  action receive(i: int): bool = x' = i
  action step = any {
    all { ready, any { reset, stop } },
    all {
      ready,
      nondet i = Set(1, 2).oneOf()
      receive(i),
    },
  }
  val invariant = ready
}
"""
        sym = quint_symbols(qnt, "invariant", "step")
        self.assertEqual(sym.actions, {"reset", "stop", "receive"})

    def test_inline_only_and_block_falls_back_to_invariant_root(self):
        from trace_quint import quint_symbols

        qnt = """module m {
  var x: int
  action step = any { bump }
  val invariant = and { x >= 0, x < 10 }
  run okTest = bump
}
"""
        sym = quint_symbols(qnt, "invariant", "step")
        self.assertEqual(sym.invariants, {"invariant"})

    def test_multi_spec_domain_qualifies_symbols_and_validates_mbt(self):
        qnt2 = """module extra {
  var y: int
  action init = y' = 0
  action inc = y' = y + 1
  action step = {
    any { inc }
  }
  val yPos = y >= 0
  val invariant = yPos
  run incTest = init.then(inc).expect(invariant)
}
"""
        self.fx.write("crates/x/specs/extra.qnt", qnt2)
        self.fx.write("mbt-replays/extra.json", '{"spec": "crates/x/specs/extra.qnt", "excluded_runs": []}')
        self.fx.links["quint"] = {
            "specs": [
                {"spec": "crates/x/specs/mini.qnt", "model_internal": ["init", "step"]},
                {"spec": "crates/x/specs/extra.qnt", "model_internal": ["init", "step"]},
            ]
        }
        self.fx.links["scenarios"]["SCN-MN-001"].update(
            {
                "quint_runs": ["mini::bumpTest", "extra::incTest"],
                "quint_invariants": ["mini::nonNegative", "extra::yPos"],
                "quint_actions": ["mini::bump", "mini::reset", "extra::inc"],
                "mbt_replays": ["mbt-replays/mini.json", "mbt-replays/extra.json"],
            }
        )
        self.fx.links["negative_control_runs"] = {
            "mini::brokenTest": {
                "ears_ids": ["EARS-MN-001"],
                "breaks": ["mini::nonNegative"],
                "mbt_excluded_reason": "壊れたモード",
            }
        }
        self.fx.save()
        self.assertEqual([f.render() for f in rt.findings(Tree(self.fx.root))], [])
        self.fx.links["scenarios"]["SCN-MN-001"]["quint_runs"].remove("extra::incTest")
        self.fx.save()
        self.assertIn(
            ("quint-untraced", "run.extra::incTest"), {(f.rule, f.key) for f in rt.findings(Tree(self.fx.root))}
        )
        # Dropping one spec's replay fails mbt even when another spec's replay remains or prefix matches
        self.fx.links["scenarios"]["SCN-MN-001"]["quint_runs"].append("extra::incTest")
        self.fx.links["scenarios"]["SCN-MN-001"]["mbt_replays"] = ["mbt-replays/mini.json"]
        self.fx.links["scenarios"]["SCN-MN-001"]["mbt_excluded_reason"] = (
            "mini::incTest と extra::incTestExtended は対象外"
        )
        self.fx.save()
        self.assertIn(("mbt", "SCN-MN-001.extra::incTest"), {(f.rule, f.key) for f in rt.findings(Tree(self.fx.root))})
        self.fx.links["scenarios"]["SCN-MN-001"].pop("mbt_excluded_reason", None)
        # Excluding a bare run name in mini.json does not flag extra::incTest
        self.fx.write("mbt-replays/mini.json", '{"spec": "crates/x/specs/mini.qnt", "excluded_runs": ["incTest"]}')
        self.fx.links["scenarios"]["SCN-MN-001"]["mbt_replays"] = ["mbt-replays/mini.json", "mbt-replays/extra.json"]
        self.fx.save()
        self.assertEqual([f.render() for f in rt.findings(Tree(self.fx.root))], [])
        # Non-dict entry in quint.specs is reported as a load error
        self.fx.links["quint"]["specs"].append("crates/x/specs/bogus.qnt")
        self.fx.save()
        self.assertIn(("load", "quint.specs[2]"), {(f.rule, f.key) for f in rt.findings(Tree(self.fx.root))})

    def test_single_line_binding_before_identifier_starting_with_operator_word(self):
        from trace_quint import quint_symbols

        qnt = """module m {
  var x: int
  action step = any {
    { nondet k = Set(1).oneOf() order(k) },
  }
  val ok = x >= 0
  val invariant = ok
  run t = step
}
"""
        sym = quint_symbols(qnt, "invariant", "step")
        self.assertEqual(sym.actions, {"order"})

    def test_snapshot_expands_interpolated_and_abstract_subclass_cases(self):
        scala = """
abstract class BaseSpec(name: String) {
  name must {
    "base one" in {}
    "base two" in {}
  }
}
class BodylessSpec extends BaseSpec("Bodyless")
class AlphaSpec extends BaseSpec("Alpha") {
  "alpha only" in {}
}
class BetaSpec extends BaseSpec("Beta") {}
"""
        cases = [c["name"] for c in trace_snapshot.spec_cases(scala)]
        self.assertEqual(
            cases,
            [
                "Bodyless: base one",
                "Bodyless: base two",
                "Alpha: base one",
                "Alpha: base two",
                "Alpha: alpha only",
                "Beta: base one",
                "Beta: base two",
            ],
        )
        interp = 'class S {\n  s"interp ${x}" in {}\n}\n'
        self.assertEqual([c["name"] for c in trace_snapshot.spec_cases(interp)], ["interp ${x}"])

    def test_extra_invariants_are_registered_and_checked(self):
        extra_spec = """module extra {
  var ok: bool
  action init = ok' = true
  action create(flag: bool): bool = all { ok' = flag }
  action step = create(true)
  val extraInv = ok
  val invariant = all { ok == true }
  run incTest = init.then(step).expect(invariant and extraInv)
}
"""
        self.fx.write("crates/x/specs/extra.qnt", extra_spec)
        self.fx.write("mbt-replays/extra.json", '{"spec": "crates/x/specs/extra.qnt", "excluded_runs": []}')
        self.fx.links["quint"] = {
            "specs": [
                {"spec": "crates/x/specs/mini.qnt", "model_internal": ["init", "step"]},
                {
                    "spec": "crates/x/specs/extra.qnt",
                    "extra_invariants": ["extraInv"],
                    "model_internal": ["init", "step"],
                },
            ]
        }
        self.fx.links["scenarios"]["SCN-MN-001"].update(
            {
                "quint_runs": ["mini::bumpTest", "extra::incTest"],
                "quint_invariants": ["mini::nonNegative", "extra::invariant", "extra::extraInv"],
                "quint_actions": ["mini::bump", "mini::reset", "extra::create"],
                "mbt_replays": ["mbt-replays/mini.json", "mbt-replays/extra.json"],
            }
        )
        control = self.fx.links["negative_control_runs"].pop("brokenTest")
        control["breaks"] = ["mini::nonNegative"]
        self.fx.links["negative_control_runs"]["mini::brokenTest"] = control
        self.fx.save()
        self.assertEqual([f.render() for f in rt.findings(Tree(self.fx.root))], [])
        self.fx.links["quint"]["specs"][1]["extra_invariants"].append("missingInv")
        self.fx.save()
        self.assertIn(("quint-symbol", "root"), {(f.rule, f.key) for f in rt.findings(Tree(self.fx.root))})

    def test_typed_invariant_and_single_action_step_are_parsed(self):
        from trace_quint import quint_symbols

        qnt = """module m {
  var x: int
  action create(mode: int): bool = all { x' = x + mode }
  action step = create(1)
  val nonNeg: bool = x >= 0
  val bounded: bool = x <= 10
  val invariant: bool = nonNeg and bounded
  run okTest = step
}
"""
        sym = quint_symbols(qnt, "invariant", "step")
        self.assertEqual(sym.missing_roots, [])
        self.assertEqual(sym.invariants, {"nonNeg", "bounded"})
        self.assertEqual(sym.actions, {"create"})

    def test_nested_spec_kind_subdir_is_valid_quint_spec(self):
        from trace_rules import is_valid_quint_spec

        tree = Tree(self.fx.root)
        self.assertTrue(
            is_valid_quint_spec(tree, "crates/x/specs/interface/mini_contract.qnt", {"crates/x"})
        )
        self.assertTrue(
            is_valid_quint_spec(tree, "crates/x/specs/impl/mini_impl.qnt", {"crates/x"})
        )
        self.assertFalse(
            is_valid_quint_spec(tree, "crates/x/specs/.hidden/mini.qnt", {"crates/x"})
        )

    def test_resolve_base_uses_merge_group_base_sha_for_multi_commit_rebase(self):
        with tempfile.TemporaryDirectory() as tmp:
            repo = Path(tmp) / "repo"
            repo.mkdir()
            git(repo, "init", "-q", "-b", "main")
            (repo / "a.txt").write_text("0\n", encoding="utf-8")
            git(repo, "add", ".")
            git(repo, "commit", "-qm", "base")
            base_sha = git(repo, "rev-parse", "HEAD").strip()
            (repo / "a.txt").write_text("1\n", encoding="utf-8")
            git(repo, "commit", "-qam", "pr commit 1")
            (repo / "a.txt").write_text("2\n", encoding="utf-8")
            git(repo, "commit", "-qam", "pr commit 2")
            event_file = Path(tmp) / "event.json"
            event_file.write_text(json.dumps({"merge_group": {"base_sha": base_sha}}), encoding="utf-8")
            malformed_file = Path(tmp) / "malformed.json"
            malformed_file.write_text("{not json", encoding="utf-8")
            missing_sha_file = Path(tmp) / "missing_sha.json"
            missing_sha_file.write_text(json.dumps({"merge_group": {}}), encoding="utf-8")
            unreachable_file = Path(tmp) / "unreachable.json"
            unreachable_file.write_text(json.dumps({"merge_group": {"base_sha": "f" * 40}}), encoding="utf-8")

            old_env = {k: os.environ.get(k) for k in ("GITHUB_EVENT_NAME", "GITHUB_EVENT_PATH", "MBT_BASE_SHA")}
            try:
                os.environ["GITHUB_EVENT_NAME"] = "merge_group"
                os.environ["GITHUB_EVENT_PATH"] = str(event_file)
                os.environ.pop("MBT_BASE_SHA", None)
                self.assertEqual(rt.resolve_base(None, repo=repo), base_sha)
                # Fail closed on missing, malformed, incomplete, or unreachable merge_group base_sha.
                for bad_path in (None, str(Path(tmp) / "nonexistent.json"), str(malformed_file), str(missing_sha_file), str(unreachable_file)):
                    with self.subTest(event_path=bad_path):
                        if bad_path is None:
                            os.environ.pop("GITHUB_EVENT_PATH", None)
                        else:
                            os.environ["GITHUB_EVENT_PATH"] = bad_path
                        with self.assertRaises(SystemExit):
                            rt.resolve_base(None, repo=repo)
            finally:
                for key, val in old_env.items():
                    if val is None:
                        os.environ.pop(key, None)
                    else:
                        os.environ[key] = val


if __name__ == "__main__":
    unittest.main()
