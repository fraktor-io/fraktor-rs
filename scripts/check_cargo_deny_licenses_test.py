#!/usr/bin/env python3
# SPDX-License-Identifier: Apache-2.0
"""Tests and negative controls for `deny.toml` and `check_cargo_deny_licenses.py` (#2675)."""

from __future__ import annotations

import shutil
import subprocess
import sys
import tempfile
import tomllib
import unittest
from pathlib import Path

SCRIPTS = Path(__file__).resolve().parent
ROOT = SCRIPTS.parent
DENY_TOML = ROOT / "deny.toml"
sys.path.insert(0, str(SCRIPTS))

import check_cargo_deny_licenses  # noqa: E402


def write_synthetic_workspace(
    base: Path,
    dep_license: str,
    *,
    app_private: bool = False,
    dep_section: str = "dependencies",
    optional_feature: str | None = None,
) -> Path:
    """Create a minimal app crate depending on a local crate with `dep_license`."""
    dep_dir = base / "fake-dep"
    app_dir = base / "app"
    (dep_dir / "src").mkdir(parents=True)
    (app_dir / "src").mkdir(parents=True)
    (dep_dir / "src" / "lib.rs").write_text("", encoding="utf-8")
    (app_dir / "src" / "lib.rs").write_text("", encoding="utf-8")
    (dep_dir / "Cargo.toml").write_text(
        f'[package]\nname = "fake-dep"\nversion = "0.1.0"\nedition = "2021"\nlicense = "{dep_license}"\n',
        encoding="utf-8",
    )
    app_license_line = "publish = false\n" if app_private else 'license = "Apache-2.0"\n'
    if optional_feature is not None:
        features_block = f'[features]\ndefault = []\n{optional_feature} = ["dep:fake-dep"]\n\n'
        dep_line = 'fake-dep = { path = "../fake-dep", optional = true }\n'
    else:
        features_block = ""
        dep_line = 'fake-dep = { path = "../fake-dep" }\n'
    (app_dir / "Cargo.toml").write_text(
        '[package]\nname = "sample-app"\nversion = "0.1.0"\nedition = "2021"\n'
        f"{app_license_line}\n"
        f"{features_block}"
        f"[{dep_section}]\n{dep_line}",
        encoding="utf-8",
    )
    return app_dir / "Cargo.toml"


def run_cargo_deny_licenses(manifest: Path) -> subprocess.CompletedProcess[str]:
    """Run `cargo deny check licenses` against `manifest` with the repo `deny.toml`."""
    return subprocess.run(
        ["cargo", "deny", "--config", str(DENY_TOML), "--manifest-path", str(manifest), "check", "licenses"],
        capture_output=True,
        text=True,
        check=False,
    )


class DenyTomlPolicyTest(unittest.TestCase):
    def test_only_licenses_section_is_configured(self) -> None:
        config = tomllib.loads(DENY_TOML.read_text(encoding="utf-8"))
        self.assertEqual(set(config.keys()), {"graph", "licenses"})
        self.assertIs(config["graph"].get("all-features"), True)
        for forbidden in ("advisories", "bans", "sources"):
            self.assertNotIn(forbidden, config)

    def test_allow_list_excludes_gpl_family_and_includes_mpl(self) -> None:
        config = tomllib.loads(DENY_TOML.read_text(encoding="utf-8"))
        allow = config["licenses"]["allow"]
        self.assertEqual(set(allow), {"Apache-2.0", "MIT", "BSD-2-Clause", "BSD-3-Clause", "Unicode-3.0", "MPL-2.0"})
        gpl_entries = [item for item in allow if "GPL" in item.upper()]
        self.assertEqual(gpl_entries, [], f"GPL family must not be allowed: {gpl_entries}")

    def test_tracked_lockfiles_discovers_sorted_paths(self) -> None:
        with tempfile.TemporaryDirectory() as tmp:
            repo = Path(tmp)
            git = ["git", "-C", str(repo)]
            subprocess.run([*git, "init", "-q"], check=True)
            (repo / "Cargo.lock").write_text("", encoding="utf-8")
            (repo / "sub").mkdir()
            (repo / "sub" / "Cargo.lock").write_text("", encoding="utf-8")
            (repo / "untracked").mkdir()
            (repo / "untracked" / "Cargo.lock").write_text("", encoding="utf-8")
            subprocess.run([*git, "add", "Cargo.lock", "sub/Cargo.lock"], check=True)
            found = check_cargo_deny_licenses.tracked_lockfiles(repo)
            self.assertEqual(found, [Path("Cargo.lock"), Path("sub/Cargo.lock")])


class CargoDenyNegativeControlTest(unittest.TestCase):
    def setUp(self) -> None:
        if shutil.which("cargo-deny") is None:
            self.fail("cargo-deny must be installed on PATH to run negative controls")

    def test_rejects_gpl_only_dependencies(self) -> None:
        for lic in ("GPL-3.0-only", "LGPL-3.0-only", "AGPL-3.0-only"):
            with self.subTest(license=lic), tempfile.TemporaryDirectory() as tmp:
                manifest = write_synthetic_workspace(Path(tmp), lic)
                result = run_cargo_deny_licenses(manifest)
                combined = f"{result.stdout}\n{result.stderr}"
                self.assertNotEqual(result.returncode, 0, f"{lic} unexpectedly passed:\n{combined}")
                self.assertIn("rejected", combined)

    def test_rejects_gpl_dependency_under_private_workspace_crate(self) -> None:
        with tempfile.TemporaryDirectory() as tmp:
            manifest = write_synthetic_workspace(Path(tmp), "GPL-3.0-only", app_private=True)
            result = run_cargo_deny_licenses(manifest)
            combined = f"{result.stdout}\n{result.stderr}"
            self.assertNotEqual(result.returncode, 0, f"GPL dep under private crate passed:\n{combined}")
            self.assertIn("rejected", combined)

    def test_rejects_gpl_dev_dependency(self) -> None:
        with tempfile.TemporaryDirectory() as tmp:
            manifest = write_synthetic_workspace(Path(tmp), "GPL-3.0-only", dep_section="dev-dependencies")
            result = run_cargo_deny_licenses(manifest)
            combined = f"{result.stdout}\n{result.stderr}"
            self.assertNotEqual(result.returncode, 0, f"GPL dev-dependency passed:\n{combined}")
            self.assertIn("rejected", combined)

    def test_rejects_gpl_optional_feature_dependency(self) -> None:
        with tempfile.TemporaryDirectory() as tmp:
            manifest = write_synthetic_workspace(Path(tmp), "GPL-3.0-only", optional_feature="extra")
            result = run_cargo_deny_licenses(manifest)
            combined = f"{result.stdout}\n{result.stderr}"
            self.assertNotEqual(result.returncode, 0, f"GPL optional feature dep passed:\n{combined}")
            self.assertIn("rejected", combined)

    def test_allows_permitted_optional_feature_dependency(self) -> None:
        with tempfile.TemporaryDirectory() as tmp:
            manifest = write_synthetic_workspace(Path(tmp), "MIT", optional_feature="extra")
            result = run_cargo_deny_licenses(manifest)
            combined = f"{result.stdout}\n{result.stderr}"
            self.assertEqual(result.returncode, 0, f"MIT optional feature dep failed:\n{combined}")

    def test_allows_dual_licensed_or_mpl_dependencies(self) -> None:
        for lic in ("MIT OR Apache-2.0 OR LGPL-2.1-or-later", "MPL-2.0"):
            with self.subTest(license=lic), tempfile.TemporaryDirectory() as tmp:
                manifest = write_synthetic_workspace(Path(tmp), lic)
                result = run_cargo_deny_licenses(manifest)
                combined = f"{result.stdout}\n{result.stderr}"
                self.assertEqual(result.returncode, 0, f"{lic} unexpectedly failed:\n{combined}")


class CheckPrCargoDenyGateTest(unittest.TestCase):
    _MINIMAL_PATH_TOOLS = (
        "bash",
        "sh",
        "env",
        "dirname",
        "basename",
        "date",
        "mkdir",
        "rm",
        "mktemp",
        "cat",
        "tee",
        "mv",
        "cp",
        "uname",
        "tr",
        "sed",
        "grep",
        "awk",
        "find",
        "ln",
        "readlink",
        "chmod",
        "sleep",
        "ps",
        "kill",
        "cksum",
        "wc",
        "head",
        "tail",
        "sort",
        "cut",
        "rmdir",
        "touch",
        "git",
    )

    def _populate_minimal_bin(self, bin_dir: Path) -> None:
        (bin_dir / "python3").symlink_to(sys.executable)
        for name in self._MINIMAL_PATH_TOOLS:
            resolved = shutil.which(name)
            if resolved is not None and not (bin_dir / name).exists():
                (bin_dir / name).symlink_to(resolved)

    def _run_check_pr_core(self, extra_env: dict[str, str]) -> subprocess.CompletedProcess[str]:
        with tempfile.TemporaryDirectory() as tmp:
            root = Path(tmp)
            repo = root / "repo"
            scripts_dir = repo / "scripts"
            bin_dir = root / "bin"
            scripts_dir.mkdir(parents=True)
            bin_dir.mkdir()
            self._populate_minimal_bin(bin_dir)
            self.assertIsNone(shutil.which("cargo-deny", path=str(bin_dir)))
            shutil.copy(SCRIPTS / "check_pr.sh", scripts_dir / "check_pr.sh")
            (scripts_dir / "local_rust_pause_guard.py").write_text("pass\n", encoding="utf-8")
            (scripts_dir / "select_rust_scope.py").write_text("print('')\n", encoding="utf-8")
            (scripts_dir / "select_check_pr_jobs.py").write_text("print('')\n", encoding="utf-8")
            fast_gates = scripts_dir / "check_fast_gates.sh"
            fast_gates.write_text("#!/usr/bin/env bash\nexit 0\n", encoding="utf-8")
            fast_gates.chmod(0o755)
            (scripts_dir / "check_cargo_deny_licenses_test.py").write_text(
                "import sys; sys.exit(2)\n", encoding="utf-8"
            )
            (scripts_dir / "check_cargo_deny_licenses.py").write_text("import sys; sys.exit(2)\n", encoding="utf-8")
            env = {
                "PATH": str(bin_dir),
                "HOME": str(root),
                "FRAKTOR_CHECK_PR_QUEUED": "1",
                "KACHE_DISABLED": "1",
                **extra_env,
            }
            return subprocess.run(
                [str(bin_dir / "bash"), str(scripts_dir / "check_pr.sh"), "--core-only"],
                cwd=repo,
                env=env,
                capture_output=True,
                text=True,
                timeout=30,
                check=False,
            )

    def test_local_run_without_hqrc_jobs_fails_closed_when_cargo_deny_missing(self) -> None:
        result = self._run_check_pr_core({})
        self.assertEqual(result.returncode, 2, result.stdout + result.stderr)

    def test_remote_container_with_hqrc_jobs_defers_to_host_when_cargo_deny_missing(self) -> None:
        result = self._run_check_pr_core({"HQRC_JOBS": "4"})
        self.assertEqual(result.returncode, 0, result.stdout + result.stderr)
        self.assertIn("heavy-queue-remote-check container", result.stdout)

    def test_ci_run_never_skips_even_if_hqrc_jobs_is_set(self) -> None:
        result = self._run_check_pr_core({"HQRC_JOBS": "4", "CI": "true"})
        self.assertEqual(result.returncode, 2, result.stdout + result.stderr)


if __name__ == "__main__":
    unittest.main()
