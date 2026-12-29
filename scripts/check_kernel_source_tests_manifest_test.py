#!/usr/bin/env python3
"""Tests for check_kernel_source_tests_manifest.py."""

from __future__ import annotations

import re
import shutil
import tempfile
import unittest
from pathlib import Path

import check_kernel_source_tests_manifest as check

REPO = Path(__file__).resolve().parents[1]


class ManifestCheckTest(unittest.TestCase):
    def setUp(self) -> None:
        self.root = Path(tempfile.mkdtemp())
        shutil.copy(REPO / "Cargo.toml", self.root / "Cargo.toml")
        for manifest in (check.KERNEL, check.COPY):
            target = self.root / manifest
            target.parent.mkdir(parents=True)
            shutil.copy(REPO / manifest, target)
        # The path dependencies must resolve to the same directories in the copy.
        for crate in ("crates/actor/port", "crates/actor/domain", "tools/kernel-test-host"):
            (self.root / crate).mkdir(parents=True, exist_ok=True)

    def tearDown(self) -> None:
        shutil.rmtree(self.root)

    def edit(self, manifest: Path, old: str, new: str) -> None:
        path = self.root / manifest
        text = path.read_text(encoding="utf-8")
        self.assertIn(old, text)
        path.write_text(text.replace(old, new, 1), encoding="utf-8")

    def test_the_manifests_in_the_repository_agree(self) -> None:
        self.assertEqual(check.main(["--repo", str(REPO)]), 0)

    def test_a_dependency_version_changed_on_one_side_fails(self) -> None:
        self.edit(check.COPY, 'linkme = "=0.3.38"', 'linkme = "=0.3.37"')
        self.assertEqual(check.main(["--repo", str(self.root)]), 1)

    def test_a_target_table_only_in_the_kernel_crate_fails(self) -> None:
        self.edit(
            check.KERNEL,
            "[dev-dependencies]\n",
            "[target.'cfg(windows)'.dependencies]\nwindows-sys = \"0.59\"\n\n[dev-dependencies]\n",
        )
        self.assertEqual(check.main(["--repo", str(self.root)]), 1)

    def test_a_target_dev_dependency_added_to_the_kernel_crate_fails(self) -> None:
        target = "[target.'cfg(not(target_has_atomic = \"ptr\"))'.dependencies]\n"
        self.edit(
            check.KERNEL,
            target,
            '[target.\'cfg(not(target_has_atomic = "ptr"))\'.dev-dependencies]\nproptest = "1"\n\n' + target,
        )
        self.assertEqual(check.main(["--repo", str(self.root)]), 1)

    def test_a_feature_missing_from_the_copy_fails(self) -> None:
        self.edit(check.COPY, "test-support = []\n", "")
        self.assertEqual(check.main(["--repo", str(self.root)]), 1)

    def test_a_dev_dependency_added_to_the_kernel_crate_fails(self) -> None:
        self.edit(check.KERNEL, 'itf = "0.4.0"\n', 'itf = "0.4.0"\nproptest = "1"\n')
        self.assertEqual(check.main(["--repo", str(self.root)]), 1)

    def test_a_target_dependency_changed_on_one_side_fails(self) -> None:
        self.edit(check.KERNEL, 'portable-atomic-util = { version = "0.2"', 'portable-atomic-util = { version = "0.3"')
        self.assertEqual(check.main(["--repo", str(self.root)]), 1)

    def test_a_workspace_dependency_path_mismatch_fails(self) -> None:
        path = self.root / "Cargo.toml"
        text = path.read_text(encoding="utf-8")
        updated, count = re.subn(
            r'(fraktor-actor-port\s*=\s*\{[^}]*path\s*=\s*)"crates/actor/port"',
            r'\1"crates/actor/domain"',
            text,
            count=1,
        )
        self.assertEqual(count, 1)
        path.write_text(updated, encoding="utf-8")
        self.assertEqual(check.main(["--repo", str(self.root)]), 1)

    def test_a_workspace_dependency_path_mismatch_fails_after_version_bump(self) -> None:
        path = self.root / "Cargo.toml"
        text = path.read_text(encoding="utf-8").replace('version = "0.0.0"', 'version = "0.1.0"')
        updated, count = re.subn(
            r'(fraktor-actor-port\s*=\s*\{[^}]*path\s*=\s*)"crates/actor/port"',
            r'\1"crates/actor/domain"',
            text,
            count=1,
        )
        self.assertEqual(count, 1)
        path.write_text(updated, encoding="utf-8")
        self.assertEqual(check.main(["--repo", str(self.root)]), 1)


WORKSPACE_DEPS = {"foo": {"version": "1", "features": ["a"]}}
INHERITING_KERNEL = {"dependencies": {"foo": {"workspace": True, "features": ["b"]}}}


class InheritedFeaturesTest(unittest.TestCase):
    def differences_against(self, copy_features: list[str]) -> list[str]:
        copy = {"dependencies": {"foo": {"version": "1", "features": copy_features}}}
        return check.differences(
            INHERITING_KERNEL, copy, Path("kernel/Cargo.toml"), Path("copy/Cargo.toml"), WORKSPACE_DEPS, None
        )

    def test_member_features_add_to_inherited_workspace_features(self) -> None:
        self.assertEqual(self.differences_against(["a", "b"]), [])

    def test_a_missing_inherited_workspace_feature_fails(self) -> None:
        self.assertNotEqual(self.differences_against(["b"]), [])

    def test_feature_order_does_not_matter(self) -> None:
        self.assertEqual(self.differences_against(["b", "a", "b"]), [])


if __name__ == "__main__":
    unittest.main()
