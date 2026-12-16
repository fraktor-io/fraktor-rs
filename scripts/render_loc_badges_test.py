#!/usr/bin/env python3
# SPDX-License-Identifier: Apache-2.0
"""Fail-First unit tests for scripts/render_loc_badges.py (#502)."""

from __future__ import annotations

import json
import subprocess
import sys
import tempfile
import unittest
from pathlib import Path

SCRIPTS = Path(__file__).resolve().parent
SCRIPT = SCRIPTS / "render_loc_badges.py"
sys.path.insert(0, str(SCRIPTS))

import render_loc_badges  # noqa: E402


def tokei(total: object = 12345, rust: object = 6789) -> dict:
    return {
        "Rust": {"blanks": 1, "code": rust, "comments": 2, "reports": [], "children": {}},
        "Total": {"blanks": 3, "code": total, "comments": 4, "reports": [], "children": {}},
    }


class FormatCountTests(unittest.TestCase):
    def test_boundaries_round_down_and_never_overstate(self):
        cases = {
            0: "0",
            1: "1",
            999: "999",
            1000: "1k",
            1499: "1k",
            1500: "1k",
            2500: "2k",
            12345: "12k",
            999_499: "999k",
            999_500: "999k",
            999_999: "999k",
            1_000_000: "1M",
            1_099_999: "1M",
            1_100_000: "1.1M",
            1_250_000: "1.2M",
            1_999_999: "1.9M",
            12_345_678: "12.3M",
            999_999_999: "999.9M",
            1_000_000_000: "1000M",
        }
        for count, expected in cases.items():
            with self.subTest(count=count):
                self.assertEqual(render_loc_badges.format_count(count), expected)


class RenderCliTests(unittest.TestCase):
    def run_cli(self, payload: object, *, raw: str | None = None, out: Path | None = None):
        tmp = tempfile.TemporaryDirectory()
        self.addCleanup(tmp.cleanup)
        root = Path(tmp.name)
        source = root / "tokei.json"
        source.write_text(raw if raw is not None else json.dumps(payload), encoding="utf-8")
        out_dir = out if out is not None else root / "out"
        if out is None:
            out_dir.mkdir()
        res = subprocess.run(
            [sys.executable, str(SCRIPT), str(source), str(out_dir)],
            capture_output=True,
            text=True,
            check=False,
        )
        return res, out_dir

    def test_writes_shields_endpoint_json_for_total_and_rust(self):
        res, out = self.run_cli(tokei(total=1_234_567, rust=999))
        self.assertEqual(res.returncode, 0, res.stderr)
        self.assertEqual(sorted(p.name for p in out.iterdir()), ["loc-rust.json", "loc.json"])
        total = json.loads((out / "loc.json").read_text(encoding="utf-8"))
        rust = json.loads((out / "loc-rust.json").read_text(encoding="utf-8"))
        self.assertEqual(total, {"schemaVersion": 1, "label": "lines of code", "message": "1.2M", "color": "blue"})
        self.assertEqual(rust, {"schemaVersion": 1, "label": "Rust lines of code", "message": "999", "color": "orange"})

    def test_output_is_byte_identical_across_runs(self):
        first, out1 = self.run_cli(tokei())
        second, out2 = self.run_cli(tokei())
        self.assertEqual((first.returncode, second.returncode), (0, 0))
        for name in ("loc.json", "loc-rust.json"):
            self.assertEqual((out1 / name).read_bytes(), (out2 / name).read_bytes())

    def assert_rejected(self, payload: object = None, *, raw: str | None = None, needle: str):
        res, out = self.run_cli(payload, raw=raw)
        self.assertNotEqual(res.returncode, 0)
        self.assertIn(needle, res.stderr)
        self.assertEqual(list(out.iterdir()), [], "no badge is written when the input is rejected")

    def test_rejects_malformed_json(self):
        self.assert_rejected(raw="{not json", needle="not valid JSON")

    def test_rejects_non_utf8_input(self):
        tmp = tempfile.TemporaryDirectory()
        self.addCleanup(tmp.cleanup)
        root = Path(tmp.name)
        (root / "tokei.json").write_bytes(b"\xff\xfe{}")
        (root / "out").mkdir()
        res = subprocess.run(
            [sys.executable, str(SCRIPT), str(root / "tokei.json"), str(root / "out")],
            capture_output=True,
            text=True,
            check=False,
        )
        self.assertEqual(res.returncode, 1)
        self.assertIn("not UTF-8", res.stderr)
        self.assertNotIn("Traceback", res.stderr)
        self.assertEqual(list((root / "out").iterdir()), [])

    def test_rejects_non_object_top_level(self):
        self.assert_rejected([1, 2], needle="top level")

    def test_rejects_missing_total_or_rust(self):
        self.assert_rejected({"Rust": tokei()["Rust"]}, needle="Total")
        self.assert_rejected({"Total": tokei()["Total"]}, needle="Rust")

    def test_rejects_non_object_language_entry(self):
        self.assert_rejected({**tokei(), "Rust": 5}, needle="Rust")

    def test_rejects_missing_code(self):
        payload = tokei()
        del payload["Rust"]["code"]
        self.assert_rejected(payload, needle="Rust.code")

    def test_rejects_non_integer_or_negative_code(self):
        for bad in (True, 1.5, 12.0, "12", None, -1):
            with self.subTest(bad=bad):
                self.assert_rejected(tokei(total=bad), needle="Total.code")
        self.assert_rejected(raw=json.dumps(tokei()).replace("6789", "NaN"), needle="Rust.code")

    def test_rejects_missing_input_and_missing_output_dir(self):
        with tempfile.TemporaryDirectory() as tmp:
            root = Path(tmp)
            missing = subprocess.run(
                [sys.executable, str(SCRIPT), str(root / "absent.json"), str(root)],
                capture_output=True,
                text=True,
                check=False,
            )
            self.assertNotEqual(missing.returncode, 0)
            self.assertIn("cannot read", missing.stderr)
        res, _ = self.run_cli(tokei(), out=Path(tempfile.gettempdir()) / "render-loc-badges-absent-dir" / "x")
        self.assertNotEqual(res.returncode, 0)
        self.assertIn("not a directory", res.stderr)

    def test_rejects_wrong_argument_count(self):
        res = subprocess.run([sys.executable, str(SCRIPT)], capture_output=True, text=True, check=False)
        self.assertNotEqual(res.returncode, 0)
        self.assertIn("usage", res.stderr)


if __name__ == "__main__":
    unittest.main()
