#!/usr/bin/env python3
# SPDX-License-Identifier: Apache-2.0
"""Unit and negative-control tests for the SV1 schema, aliases, and fingerprint gate."""

from __future__ import annotations

import ast
import contextlib
import copy
import hashlib
import io
import json
import os
import re
import sys
import tempfile
import unittest
from pathlib import Path
from typing import Any
from unittest import mock

import yaml

TOOL_ROOT = Path(__file__).resolve().parent.parent
GATE_DIR = TOOL_ROOT / "gate"
SCHEMA_DIR = TOOL_ROOT / "schema"
LINKML_SCHEMA_PATH = SCHEMA_DIR / "doc_semantics.yaml"
JSON_SCHEMA_PATH = SCHEMA_DIR / "doc_semantics.schema.json"
ALIASES_PATH = SCHEMA_DIR / "concept_aliases.yaml"
GATE_SCRIPT_PATH = GATE_DIR / "fingerprint_gate.py"

if str(GATE_DIR) not in sys.path:
    sys.path.insert(0, str(GATE_DIR))

import fingerprint_gate


def _sha256_text(text: str) -> str:
    return hashlib.sha256(text.encode("utf-8")).hexdigest()


class FingerprintGateTests(unittest.TestCase):
    def setUp(self) -> None:
        self._tmp = tempfile.TemporaryDirectory()
        self.repo_root = Path(self._tmp.name) / "repo"
        self.outside_dir = Path(self._tmp.name) / "outside"
        self.outside_dir.mkdir(parents=True)
        (self.repo_root / "website" / "docs" / "common").mkdir(parents=True)
        (self.repo_root / "website" / "docs" / "user").mkdir(parents=True)
        (self.repo_root / "website" / "docs" / "dev").mkdir(parents=True)
        (self.repo_root / "website" / "docs" / "wip").mkdir(parents=True)
        (self.repo_root / "docs").mkdir(parents=True)

        self.en_rel = "website/docs/common/architecture.md"
        self.ja_rel = "website/docs/common/architecture.ja.md"
        self.en_text = (
            "# Architecture\n"
            "`fraktor-actor-kernel` must not depend on `std`.\n"
            "`ActorRef<T>` is a typed actor reference.\n"
            "For example, tests may inspect internal state.\n"
        )
        self.ja_text = (
            "# アーキテクチャ\n"
            "`fraktor-actor-kernel` は `std` に依存してはならない。\n"
            "`ActorRef<T>` は型付きアクター参照である。\n"
        )
        (self.repo_root / self.en_rel).write_text(self.en_text, encoding="utf-8")
        (self.repo_root / self.ja_rel).write_text(self.ja_text, encoding="utf-8")
        (self.repo_root / "website/docs/wip/draft.md").write_text("WIP draft line.\n", encoding="utf-8")
        (self.repo_root / "docs/legacy.md").write_text("Legacy doc line.\n", encoding="utf-8")
        (self.outside_dir / "secret.md").write_text("Outside repo secret.\n", encoding="utf-8")

    def tearDown(self) -> None:
        self._tmp.cleanup()

    def _valid_ir(self) -> dict[str, Any]:
        return {
            "schema_version": "1.0.0",
            "sources": [
                {"path": self.en_rel, "lang": "en", "sha256": _sha256_text(self.en_text)},
                {"path": self.ja_rel, "lang": "ja", "sha256": _sha256_text(self.ja_text)},
            ],
            "claims": [
                {
                    "id": "claim_en_1",
                    "lang": "en",
                    "subject": "actor_kernel",
                    "predicate": "depends_on",
                    "object": "std_library",
                    "polarity": "AFF",
                    "modality": "MUST_NOT",
                    "provenance": "mechanical",
                    "is_proved": False,
                    "evidence": {
                        "file": self.en_rel,
                        "line": 2,
                        "quote": "`fraktor-actor-kernel` must not depend on `std`.",
                    },
                },
                {
                    "id": "claim_ja_1",
                    "lang": "ja",
                    "subject": "actor_kernel",
                    "predicate": "depends_on",
                    "object": "std_library",
                    "polarity": "AFF",
                    "modality": "MUST_NOT",
                    "provenance": "ledger",
                    "is_proved": False,
                    "evidence": {
                        "file": self.ja_rel,
                        "line": 2,
                        "quote": "`fraktor-actor-kernel` は `std` に依存してはならない。",
                    },
                },
            ],
            "hierarchy_edges": [
                {
                    "id": "edge_1",
                    "relation": "is_a",
                    "source": "typed_actor_ref",
                    "target": "actor_system",
                    "lang": "en",
                    "provenance": "mechanical",
                    "evidence": {"file": self.en_rel, "line": 3, "quote": "`ActorRef<T>` is a typed actor reference."},
                }
            ],
            "parity_warnings": [
                {
                    "id": "warn_1",
                    "present_lang": "en",
                    "missing_lang": "ja",
                    "claim_id": "claim_en_1",
                    "message": "Example parity warning.",
                    "evidence": {"file": self.en_rel, "line": 1, "quote": "# Architecture"},
                }
            ],
            "dropped_diagnostics": [
                {
                    "id": "drop_1",
                    "lang": "en",
                    "reason": "EXAMPLE_SINGLE_SENTENCE",
                    "evidence": {
                        "file": self.en_rel,
                        "line": 4,
                        "quote": "For example, tests may inspect internal state.",
                    },
                }
            ],
        }

    def _write_ir(self, content: str | dict[str, Any], name: str = "ir.json") -> Path:
        path = Path(self._tmp.name) / name
        raw = content if isinstance(content, str) else json.dumps(content, ensure_ascii=False)
        path.write_text(raw, encoding="utf-8")
        return path

    def _assert_gate_error(self, content: str | dict[str, Any], expected_code: str) -> None:
        ir_path = self._write_ir(content)
        with self.assertRaises(fingerprint_gate.GateError) as ctx:
            fingerprint_gate.run_fingerprint_gate(ir_path, JSON_SCHEMA_PATH, self.repo_root)
        self.assertEqual(ctx.exception.code, expected_code, f"Unexpected error: {ctx.exception}")

    def test_valid_bilingual_ir_passes(self) -> None:
        ir_path = self._write_ir(self._valid_ir())
        result = fingerprint_gate.run_fingerprint_gate(ir_path, JSON_SCHEMA_PATH, self.repo_root)
        self.assertTrue(result.ok)
        self.assertEqual(result.checked_quotes, 5)
        self.assertEqual(set(result.sources.keys()), {self.en_rel, self.ja_rel})

    def test_cli_exit_codes(self) -> None:
        valid_path = self._write_ir(self._valid_ir(), "valid.json")
        stdout_buf = io.StringIO()
        with contextlib.redirect_stdout(stdout_buf):
            rc = fingerprint_gate.main(
                [str(valid_path), "--schema", str(JSON_SCHEMA_PATH), "--repo-root", str(self.repo_root)]
            )
        self.assertEqual(rc, 0)
        parsed = json.loads(stdout_buf.getvalue())
        self.assertTrue(parsed["ok"])
        self.assertEqual(parsed["checked_quotes"], 5)

        bad_ir = self._valid_ir()
        bad_ir["claims"][1]["is_proved"] = True
        invalid_path = self._write_ir(bad_ir, "invalid.json")
        stderr_buf = io.StringIO()
        with contextlib.redirect_stderr(stderr_buf):
            rc_fail = fingerprint_gate.main(
                [str(invalid_path), "--schema", str(JSON_SCHEMA_PATH), "--repo-root", str(self.repo_root)]
            )
        self.assertEqual(rc_fail, 1)
        self.assertIn("GATE_LEDGER_PROVED_FORBIDDEN", stderr_buf.getvalue())

    def test_rejects_duplicate_json_key(self) -> None:
        raw = '{"schema_version": "1.0.0", "schema_version": "2.0.0", "sources": [], "claims": []}'
        self._assert_gate_error(raw, "GATE_DUPLICATE_JSON_KEY")

        nested = '{"schema_version": "1.0.0", "sources": [{"path": "a", "path": "b", "lang": "en", "sha256": "0"}], "claims": []}'
        self._assert_gate_error(nested, "GATE_DUPLICATE_JSON_KEY")

    def test_rejects_closed_schema_violations(self) -> None:
        unknown_root = self._valid_ir()
        unknown_root["unexpected_field"] = True
        self._assert_gate_error(unknown_root, "GATE_SCHEMA_VIOLATION")

        unknown_pred = copy.deepcopy(self._valid_ir())
        unknown_pred["claims"][0]["predicate"] = "invents_new_predicate"
        self._assert_gate_error(unknown_pred, "GATE_SCHEMA_VIOLATION")

        unknown_modality = copy.deepcopy(self._valid_ir())
        unknown_modality["claims"][0]["modality"] = "MIGHT"
        self._assert_gate_error(unknown_modality, "GATE_SCHEMA_VIOLATION")

        unknown_lang = copy.deepcopy(self._valid_ir())
        unknown_lang["claims"][0]["lang"] = "fr"
        self._assert_gate_error(unknown_lang, "GATE_SCHEMA_VIOLATION")

        missing_req = copy.deepcopy(self._valid_ir())
        del missing_req["claims"][0]["evidence"]
        self._assert_gate_error(missing_req, "GATE_SCHEMA_VIOLATION")

        bool_as_int = copy.deepcopy(self._valid_ir())
        bool_as_int["claims"][0]["evidence"]["line"] = True
        self._assert_gate_error(bool_as_int, "GATE_SCHEMA_VIOLATION")

    def test_rejects_path_escapes_and_symlinks(self) -> None:
        traversal = copy.deepcopy(self._valid_ir())
        traversal["sources"][0]["path"] = "website/docs/common/../../../../outside/secret.md"
        self._assert_gate_error(traversal, "GATE_PATH_ESCAPE")

        absolute = copy.deepcopy(self._valid_ir())
        absolute["sources"][0]["path"] = str(self.outside_dir / "secret.md")
        self._assert_gate_error(absolute, "GATE_PATH_ESCAPE")

        symlink_rel = "website/docs/common/escape_link.md"
        os.symlink(self.outside_dir / "secret.md", self.repo_root / symlink_rel)
        symlink_ir = copy.deepcopy(self._valid_ir())
        symlink_ir["sources"][0]["path"] = symlink_rel
        symlink_ir["sources"][0]["sha256"] = _sha256_text("Outside repo secret.\n")
        self._assert_gate_error(symlink_ir, "GATE_PATH_ESCAPE")

    def test_rejects_out_of_scope_paths(self) -> None:
        wip_ir = copy.deepcopy(self._valid_ir())
        wip_ir["sources"][0]["path"] = "website/docs/wip/draft.md"
        wip_ir["sources"][0]["sha256"] = _sha256_text("WIP draft line.\n")
        self._assert_gate_error(wip_ir, "GATE_SCOPE_VIOLATION")

        legacy_ir = copy.deepcopy(self._valid_ir())
        legacy_ir["sources"][0]["path"] = "docs/legacy.md"
        legacy_ir["sources"][0]["sha256"] = _sha256_text("Legacy doc line.\n")
        self._assert_gate_error(legacy_ir, "GATE_SCOPE_VIOLATION")

        wip_symlink = "website/docs/common/to_wip.md"
        os.symlink(self.repo_root / "website/docs/wip/draft.md", self.repo_root / wip_symlink)
        symlink_scope_ir = copy.deepcopy(self._valid_ir())
        symlink_scope_ir["sources"][0]["path"] = wip_symlink
        symlink_scope_ir["sources"][0]["sha256"] = _sha256_text("WIP draft line.\n")
        self._assert_gate_error(symlink_scope_ir, "GATE_SCOPE_VIOLATION")

    def test_rejects_sha256_mismatch(self) -> None:
        bad_sha = copy.deepcopy(self._valid_ir())
        bad_sha["sources"][0]["sha256"] = "0" * 64
        self._assert_gate_error(bad_sha, "GATE_SHA256_MISMATCH")

    def test_rejects_line_out_of_range_and_quote_mismatch(self) -> None:
        out_of_range = copy.deepcopy(self._valid_ir())
        out_of_range["claims"][0]["evidence"]["line"] = 99
        self._assert_gate_error(out_of_range, "GATE_LINE_OUT_OF_RANGE")

        wrong_quote = copy.deepcopy(self._valid_ir())
        wrong_quote["claims"][0]["evidence"]["quote"] = "fabricated quote not on line 2"
        self._assert_gate_error(wrong_quote, "GATE_QUOTE_MISMATCH")

        multiline_quote = copy.deepcopy(self._valid_ir())
        multiline_quote["claims"][0]["evidence"]["quote"] = "# Architecture\n`fraktor-actor-kernel`"
        self._assert_gate_error(multiline_quote, "GATE_QUOTE_MISMATCH")

    def test_rejects_ledger_claim_with_is_proved_true(self) -> None:
        ledger_proved = copy.deepcopy(self._valid_ir())
        ledger_proved["claims"][1]["is_proved"] = True
        self._assert_gate_error(ledger_proved, "GATE_LEDGER_PROVED_FORBIDDEN")

    def test_rejects_evidence_file_not_bound_in_sources(self) -> None:
        unlisted_rel = "website/docs/user/unlisted.md"
        (self.repo_root / unlisted_rel).write_text("Unlisted allowlisted claim line.\n", encoding="utf-8")
        unlisted_ir = copy.deepcopy(self._valid_ir())
        unlisted_ir["claims"][0]["evidence"] = {
            "file": unlisted_rel,
            "line": 1,
            "quote": "Unlisted allowlisted claim line.",
        }
        self._assert_gate_error(unlisted_ir, "GATE_UNFINGERPRINTED_EVIDENCE_FILE")

    def test_splits_only_on_physical_line_endings(self) -> None:
        ls_rel = "website/docs/dev/unicode_sep.md"
        ls_text = "# Heading\nAlpha\u2028Beta\n"
        (self.repo_root / ls_rel).write_text(ls_text, encoding="utf-8")

        base_ir = {
            "schema_version": "1.0.0",
            "sources": [{"path": ls_rel, "lang": "en", "sha256": _sha256_text(ls_text)}],
            "claims": [
                {
                    "id": "claim_ls_1",
                    "lang": "en",
                    "subject": "actor_kernel",
                    "predicate": "supports",
                    "object": "no_std",
                    "polarity": "AFF",
                    "modality": "ASSERT",
                    "provenance": "mechanical",
                    "is_proved": False,
                    "evidence": {"file": ls_rel, "line": 2, "quote": "Alpha\u2028Beta"},
                }
            ],
        }
        valid_path = self._write_ir(base_ir, "unicode_valid.json")
        res = fingerprint_gate.run_fingerprint_gate(valid_path, JSON_SCHEMA_PATH, self.repo_root)
        self.assertTrue(res.ok)
        self.assertEqual(res.checked_quotes, 1)

        bad_line = copy.deepcopy(base_ir)
        bad_line["claims"][0]["evidence"] = {"file": ls_rel, "line": 3, "quote": "Beta"}
        self._assert_gate_error(bad_line, "GATE_LINE_OUT_OF_RANGE")

    def test_accepts_integral_json_numbers_and_rejects_fractional_or_below_min(self) -> None:
        float_ir = copy.deepcopy(self._valid_ir())
        float_ir["claims"][0]["evidence"]["line"] = 2.0
        raw_exp = json.dumps(float_ir, ensure_ascii=False).replace('"line": 2.0', '"line": 2e0', 1)
        for label, payload in (("float", float_ir), ("exp", raw_exp)):
            path = self._write_ir(payload, f"integral_{label}.json")
            res = fingerprint_gate.run_fingerprint_gate(path, JSON_SCHEMA_PATH, self.repo_root)
            self.assertTrue(res.ok)

        fractional_ir = copy.deepcopy(self._valid_ir())
        fractional_ir["claims"][0]["evidence"]["line"] = 2.5
        self._assert_gate_error(fractional_ir, "GATE_SCHEMA_VIOLATION")

        zero_float_ir = copy.deepcopy(self._valid_ir())
        zero_float_ir["claims"][0]["evidence"]["line"] = 0.0
        self._assert_gate_error(zero_float_ir, "GATE_SCHEMA_VIOLATION")

        near_int_raw = json.dumps(self._valid_ir(), ensure_ascii=False).replace(
            '"line": 2', '"line": 1.99999999999999999', 1
        )
        self._assert_gate_error(near_int_raw, "GATE_SCHEMA_VIOLATION")

    def test_checks_evidence_against_verified_byte_snapshot_not_post_hash_disk_mutation(self) -> None:
        original_verify = fingerprint_gate._verify_sources
        en_disk_path = self.repo_root / self.en_rel

        def mutate_after_hash(ir: dict[str, Any], repo_root_real: str) -> tuple[dict[str, str], dict[str, bytes]]:
            digests, byte_map = original_verify(ir, repo_root_real)
            en_disk_path.write_text("# Architecture\nPOST_HASH_MUTATED_QUOTE\n", encoding="utf-8")
            return digests, byte_map

        valid_path = self._write_ir(self._valid_ir(), "snapshot_valid.json")
        with mock.patch.object(fingerprint_gate, "_verify_sources", side_effect=mutate_after_hash):
            res = fingerprint_gate.run_fingerprint_gate(valid_path, JSON_SCHEMA_PATH, self.repo_root)
            self.assertTrue(res.ok)

        # Restore original file and verify a quote that only exists post-hash is rejected.
        en_disk_path.write_text(self.en_text, encoding="utf-8")
        mutated_quote_ir = copy.deepcopy(self._valid_ir())
        mutated_quote_ir["claims"][0]["evidence"]["quote"] = "POST_HASH_MUTATED_QUOTE"
        mutated_path = self._write_ir(mutated_quote_ir, "snapshot_mutated_quote.json")
        with mock.patch.object(fingerprint_gate, "_verify_sources", side_effect=mutate_after_hash):
            with self.assertRaises(fingerprint_gate.GateError) as ctx:
                fingerprint_gate.run_fingerprint_gate(mutated_path, JSON_SCHEMA_PATH, self.repo_root)
            self.assertEqual(ctx.exception.code, "GATE_QUOTE_MISMATCH")


class ContractAndHygieneTests(unittest.TestCase):
    def test_fingerprint_gate_has_no_extractor_imports(self) -> None:
        tree = ast.parse(GATE_SCRIPT_PATH.read_text(encoding="utf-8"), filename=str(GATE_SCRIPT_PATH))
        forbidden_roots = {"ast_parser", "nlp", "parse_md", "extract_en", "extract_ja", "merge_bilingual"}
        imported_roots: set[str] = set()
        for node in ast.walk(tree):
            if isinstance(node, ast.Import):
                for alias in node.names:
                    imported_roots.add(alias.name.split(".")[0])
            elif isinstance(node, ast.ImportFrom) and node.module:
                imported_roots.add(node.module.split(".")[0])
        self.assertTrue(
            imported_roots.isdisjoint(forbidden_roots),
            f"fingerprint_gate.py illegally imports extractor modules: {imported_roots & forbidden_roots}",
        )
        non_stdlib = imported_roots - sys.stdlib_module_names
        self.assertEqual(non_stdlib, set(), f"fingerprint_gate.py must remain stdlib-only, found: {non_stdlib}")

    def test_linkml_and_json_schema_enum_parity(self) -> None:
        linkml_data = yaml.safe_load(LINKML_SCHEMA_PATH.read_text(encoding="utf-8"))
        json_schema = json.loads(JSON_SCHEMA_PATH.read_text(encoding="utf-8"))

        required_enums = (
            "AllowedPredicate",
            "DeonticModality",
            "Polarity",
            "Provenance",
            "Lang",
            "HierarchyRelation",
            "DropReason",
        )
        for enum_name in required_enums:
            linkml_values = list(linkml_data["enums"][enum_name]["permissible_values"].keys())
            schema_values = json_schema["$defs"][enum_name]["enum"]
            self.assertEqual(
                linkml_values, schema_values, f"Enum mismatch between LinkML YAML and JSON Schema for {enum_name}"
            )

        self.assertIs(json_schema.get("additionalProperties"), False)
        for def_name, def_body in json_schema["$defs"].items():
            if def_body.get("type") == "object":
                self.assertIs(
                    def_body.get("additionalProperties"),
                    False,
                    f"JSON Schema $defs.{def_name} must set additionalProperties: false",
                )

        linkml_classes = linkml_data.get("classes", {})
        allowed_class_keys = {"tree_root", "description", "attributes"}
        for class_name, class_body in linkml_classes.items():
            self.assertNotIn(
                "closed", class_body, f"LinkML class {class_name} must not declare unsupported class-level 'closed' key"
            )
            unexpected = set(class_body.keys()) - allowed_class_keys
            self.assertEqual(unexpected, set(), f"LinkML class {class_name} has unexpected keys: {sorted(unexpected)}")

        self.assertEqual(
            linkml_classes["SourceDocument"]["attributes"]["sha256"].get("pattern"),
            json_schema["$defs"]["SourceDocument"]["properties"]["sha256"]["pattern"],
            "SourceDocument.sha256 pattern mismatch between LinkML YAML and JSON Schema",
        )
        self.assertEqual(
            linkml_classes["Evidence"]["attributes"]["line"].get("minimum_value"),
            json_schema["$defs"]["Evidence"]["properties"]["line"]["minimum"],
            "Evidence.line minimum constraint mismatch between LinkML YAML and JSON Schema",
        )
        self.assertEqual(
            linkml_classes["DocumentPairIR"]["attributes"]["sources"].get("minimum_cardinality"),
            json_schema["properties"]["sources"]["minItems"],
            "DocumentPairIR.sources minItems mismatch between LinkML YAML and JSON Schema",
        )

    def test_concept_aliases_integrity_and_no_collisions(self) -> None:
        data = yaml.safe_load(ALIASES_PATH.read_text(encoding="utf-8"))
        concepts = data.get("concepts", {})
        self.assertGreater(len(concepts), 0, "concept_aliases.yaml must define at least one concept")

        id_pattern = re.compile(r"^[a-z][a-z0-9_]*$")
        seen_aliases: dict[str, str] = {}
        for concept_id, entry in concepts.items():
            self.assertRegex(concept_id, id_pattern, f"Concept ID must be snake_case: {concept_id!r}")
            aliases_map = entry.get("aliases", {})
            all_aliases: list[str] = []
            for group in ("en", "ja", "code"):
                group_values = aliases_map.get(group, [])
                self.assertIsInstance(group_values, list)
                all_aliases.extend(group_values)
            self.assertGreater(len(all_aliases), 0, f"Concept {concept_id!r} must define at least one alias")
            for raw_alias in all_aliases:
                normalized = raw_alias.strip().strip("`").strip().lower()
                self.assertTrue(normalized, f"Empty alias in concept {concept_id!r}")
                if normalized in seen_aliases and seen_aliases[normalized] != concept_id:
                    self.fail(
                        f"Alias collision for {raw_alias!r} (normalized {normalized!r}): "
                        f"{seen_aliases[normalized]!r} vs {concept_id!r}"
                    )
                seen_aliases[normalized] = concept_id


if __name__ == "__main__":
    unittest.main()
