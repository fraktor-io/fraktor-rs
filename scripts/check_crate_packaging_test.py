#!/usr/bin/env python3
# SPDX-License-Identifier: Apache-2.0
"""Fail-First unit tests for scripts/check_crate_packaging.py (#242)."""

from __future__ import annotations

import os
import sys
import tempfile
import unittest
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parent))
import check_crate_packaging

SAMPLE_LICENSE = b"Apache License\nVersion 2.0, January 2004\n   END OF TERMS AND CONDITIONS\n"
SAMPLE_NOTICE = b"fraktor-rs\nApache Pekko derived notice\n"
VALID_CARGO_TOML = """[package]
name = "fraktor-sample"
version = "0.0.0"
edition = "2021"
license = "Apache-2.0"
publish = false
exclude = ["**/*.qnt"]
"""


def _write_repo(root: Path, crate_rel: str = "crates/fraktor-sample", cargo_toml: str = VALID_CARGO_TOML) -> Path:
    (root / "LICENSE-APACHE").write_bytes(SAMPLE_LICENSE)
    (root / "NOTICE").write_bytes(SAMPLE_NOTICE)
    crate_dir = root / crate_rel
    crate_dir.mkdir(parents=True, exist_ok=True)
    (crate_dir / "LICENSE-APACHE").write_bytes(SAMPLE_LICENSE)
    (crate_dir / "NOTICE").write_bytes(SAMPLE_NOTICE)
    (crate_dir / "src").mkdir(exist_ok=True)
    (crate_dir / "src/lib.rs").touch()
    (crate_dir / "Cargo.toml").write_text(cargo_toml.replace("fraktor-sample", crate_dir.name), encoding="utf-8")
    return crate_dir


class CheckCratePackagingTests(unittest.TestCase):
    def test_valid_crate_passes(self) -> None:
        with tempfile.TemporaryDirectory() as tmp:
            root = Path(tmp)
            _write_repo(root)
            violations = check_crate_packaging.check_all(root, ("crates/fraktor-sample",))
            self.assertEqual(violations, [])
            self.assertEqual(check_crate_packaging.main(["--root", str(root), "crates/fraktor-sample"]), 0)

    def test_missing_license_rejected(self) -> None:
        with tempfile.TemporaryDirectory() as tmp:
            root = Path(tmp)
            crate_dir = _write_repo(root)
            (crate_dir / "LICENSE-APACHE").unlink()
            violations = check_crate_packaging.check_all(root, ("crates/fraktor-sample",))
            self.assertEqual(len(violations), 1)
            self.assertEqual(violations[0].code, "missing-file")
            self.assertIn("LICENSE-APACHE", violations[0].message)
            self.assertEqual(check_crate_packaging.main(["--root", str(root), "crates/fraktor-sample"]), 1)

    def test_missing_notice_rejected(self) -> None:
        with tempfile.TemporaryDirectory() as tmp:
            root = Path(tmp)
            crate_dir = _write_repo(root)
            (crate_dir / "NOTICE").unlink()
            violations = check_crate_packaging.check_all(root, ("crates/fraktor-sample",))
            self.assertEqual(len(violations), 1)
            self.assertEqual(violations[0].code, "missing-file")
            self.assertIn("NOTICE", violations[0].message)

    def test_symlink_license_and_notice_rejected(self) -> None:
        with tempfile.TemporaryDirectory() as tmp:
            root = Path(tmp)
            crate_dir = _write_repo(root)
            for name in ("LICENSE-APACHE", "NOTICE"):
                target = crate_dir / name
                target.unlink()
                os.symlink(root / name, target)
            violations = check_crate_packaging.check_all(root, ("crates/fraktor-sample",))
            self.assertEqual([v.code for v in violations], ["symlink-not-allowed", "symlink-not-allowed"])

    def test_drifted_bytes_rejected(self) -> None:
        with tempfile.TemporaryDirectory() as tmp:
            root = Path(tmp)
            crate_dir = _write_repo(root)
            (crate_dir / "LICENSE-APACHE").write_bytes(SAMPLE_LICENSE + b"\n")
            (crate_dir / "NOTICE").write_bytes(SAMPLE_NOTICE.replace(b"Pekko", b"Drift"))
            violations = check_crate_packaging.check_all(root, ("crates/fraktor-sample",))
            self.assertEqual([v.code for v in violations], ["drifted-file", "drifted-file"])

    def test_missing_qnt_exclude_rejected(self) -> None:
        cargo_without_exclude = """[package]
name = "fraktor-sample"
version = "0.0.0"
edition = "2021"
license = "Apache-2.0"
publish = false
"""
        with tempfile.TemporaryDirectory() as tmp:
            root = Path(tmp)
            _write_repo(root, cargo_toml=cargo_without_exclude)
            violations = check_crate_packaging.check_all(root, ("crates/fraktor-sample",))
            self.assertEqual(len(violations), 1)
            self.assertEqual(violations[0].code, "missing-qnt-exclude")

    def test_exclude_without_qnt_pattern_rejected(self) -> None:
        cargo_other_exclude = """[package]
name = "fraktor-sample"
version = "0.0.0"
edition = "2021"
license = "Apache-2.0"
publish = false
exclude = ["*.tmp"]
"""
        with tempfile.TemporaryDirectory() as tmp:
            root = Path(tmp)
            _write_repo(root, cargo_toml=cargo_other_exclude)
            violations = check_crate_packaging.check_all(root, ("crates/fraktor-sample",))
            self.assertEqual(len(violations), 1)
            self.assertEqual(violations[0].code, "missing-qnt-exclude")
            self.assertIn("**/*.qnt", violations[0].message)

    def test_missing_crate_directory_rejected(self) -> None:
        with tempfile.TemporaryDirectory() as tmp:
            root = Path(tmp)
            _write_repo(root)
            violations = check_crate_packaging.check_all(root, ("crates/does-not-exist",))
            self.assertEqual(len(violations), 1)
            self.assertEqual(violations[0].code, "missing-crate")

    def test_missing_root_license_returns_exit_2(self) -> None:
        with tempfile.TemporaryDirectory() as tmp:
            root = Path(tmp)
            _write_repo(root)
            (root / "LICENSE-APACHE").unlink()
            self.assertEqual(check_crate_packaging.main(["--root", str(root), "crates/fraktor-sample"]), 2)

    def test_root_license_placeholder_rejected(self) -> None:
        placeholder_license = SAMPLE_LICENSE + b"   Copyright [yyyy] [name of copyright owner]\n"
        with tempfile.TemporaryDirectory() as tmp:
            root = Path(tmp)
            crate_dir = _write_repo(root)
            (root / "LICENSE-APACHE").write_bytes(placeholder_license)
            (crate_dir / "LICENSE-APACHE").write_bytes(placeholder_license)
            violations = check_crate_packaging.check_all(root, ("crates/fraktor-sample",))
            self.assertEqual([v.code for v in violations], ["placeholder-copyright", "placeholder-copyright"])

    def test_root_license_missing_terms_end_marker_rejected(self) -> None:
        truncated_license = b"Apache License\nVersion 2.0, January 2004\n"
        with tempfile.TemporaryDirectory() as tmp:
            root = Path(tmp)
            crate_dir = _write_repo(root)
            (root / "LICENSE-APACHE").write_bytes(truncated_license)
            (crate_dir / "LICENSE-APACHE").write_bytes(truncated_license)
            violations = check_crate_packaging.check_all(root, ("crates/fraktor-sample",))
            self.assertEqual([v.code for v in violations], ["invalid-root-license"])

    def test_include_overriding_exclude_rejected(self) -> None:
        cargo_with_include = """[package]
name = "fraktor-sample"
version = "0.0.0"
edition = "2021"
license = "Apache-2.0"
publish = false
include = ["**/*"]
exclude = ["**/*.qnt"]
"""
        with tempfile.TemporaryDirectory() as tmp:
            root = Path(tmp)
            _write_repo(root, cargo_toml=cargo_with_include)
            violations = check_crate_packaging.check_all(root, ("crates/fraktor-sample",))
            self.assertEqual([v.code for v in violations], ["include-overrides-exclude"])
            self.assertEqual(check_crate_packaging.main(["--root", str(root), "crates/fraktor-sample"]), 1)

    def test_negated_exclude_pattern_rejected(self) -> None:
        cargo_with_negated_exclude = """[package]
name = "fraktor-sample"
version = "0.0.0"
edition = "2021"
license = "Apache-2.0"
publish = false
exclude = ["**/*.qnt", "!specs/keep.qnt"]
"""
        with tempfile.TemporaryDirectory() as tmp:
            root = Path(tmp)
            _write_repo(root, cargo_toml=cargo_with_negated_exclude)
            violations = check_crate_packaging.check_all(root, ("crates/fraktor-sample",))
            self.assertEqual([v.code for v in violations], ["negated-exclude-not-allowed"])
            self.assertEqual(check_crate_packaging.main(["--root", str(root), "crates/fraktor-sample"]), 1)

    def test_dynamic_discovery_selects_only_crates_members(self) -> None:
        workspace_toml = """[workspace]
members = [
    "crates/fraktor-beta",
    "crates/fraktor-alpha",
    "examples",
    "tools/helper",
]
"""
        with tempfile.TemporaryDirectory() as tmp:
            root = Path(tmp)
            _write_repo(root, crate_rel="crates/fraktor-alpha")
            _write_repo(root, crate_rel="crates/fraktor-beta")
            _write_repo(root, crate_rel="examples")
            _write_repo(root, crate_rel="tools/helper")
            (root / "Cargo.toml").write_text(workspace_toml, encoding="utf-8")

            discovered = check_crate_packaging.discover_workspace_crates(root)
            self.assertEqual(discovered, ("crates/fraktor-alpha", "crates/fraktor-beta"))
            self.assertEqual(check_crate_packaging.check_all(root), [])
            self.assertEqual(check_crate_packaging.main(["--root", str(root)]), 0)

    def test_dynamic_discovery_catches_new_crate_missing_hygiene(self) -> None:
        workspace_toml = """[workspace]
members = [
    "crates/fraktor-existing",
    "crates/fraktor-stream-typed",
]
"""
        new_crate_toml = """[package]
name = "fraktor-stream-typed"
version = "0.0.0"
edition = "2021"
license = "Apache-2.0"
publish = false
"""
        with tempfile.TemporaryDirectory() as tmp:
            root = Path(tmp)
            _write_repo(root, crate_rel="crates/fraktor-existing")
            new_crate = root / "crates" / "fraktor-stream-typed"
            (new_crate / "src").mkdir(parents=True)
            (new_crate / "src/lib.rs").touch()
            (new_crate / "Cargo.toml").write_text(new_crate_toml, encoding="utf-8")
            (root / "Cargo.toml").write_text(workspace_toml, encoding="utf-8")

            violations = check_crate_packaging.check_all(root)
            self.assertEqual(
                [(v.crate, v.code) for v in violations],
                [
                    ("crates/fraktor-stream-typed", "missing-file"),
                    ("crates/fraktor-stream-typed", "missing-file"),
                    ("crates/fraktor-stream-typed", "missing-qnt-exclude"),
                ],
            )
            self.assertEqual(check_crate_packaging.main(["--root", str(root)]), 1)

    def test_dynamic_discovery_missing_workspace_manifest_returns_exit_2(self) -> None:
        with tempfile.TemporaryDirectory() as tmp:
            root = Path(tmp)
            _write_repo(root)
            self.assertEqual(check_crate_packaging.main(["--root", str(root)]), 2)

    def test_dynamic_discovery_empty_crates_members_returns_exit_2(self) -> None:
        with tempfile.TemporaryDirectory() as tmp:
            root = Path(tmp)
            _write_repo(root)
            (root / "Cargo.toml").write_text('[workspace]\nmembers = ["examples"]\n', encoding="utf-8")
            self.assertEqual(check_crate_packaging.main(["--root", str(root)]), 2)


if __name__ == "__main__":
    unittest.main()
