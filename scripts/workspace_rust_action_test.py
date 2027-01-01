#!/usr/bin/env python3
# SPDX-License-Identifier: Apache-2.0
"""Run the steps of .github/actions/workspace-rust/action.yml against preinstalled toolchain trees.

Each test runs the scripts of the action itself, in order, with the conditions
evaluated as GitHub does. `uname`, `rustup` and `rustc` are stand-ins: `uname`
names the host under test, and `rustup` records its arguments and fails when a
test expects no call. Both `rustup` and `rustc` fail when the toolchain that
RUSTUP_TOOLCHAIN or rust-toolchain.toml selects is not in RUSTUP_HOME. What a
call exports stays in the environment of the next call, as in a job.

A preinstalled tree is read-only while the action runs,
and its paths, modes, sizes and times are compared afterwards, because a root
user can write to a read-only file.

RUSTUP_HOME must stay a private, writable directory on a hit: the jobs
no-std-reentry (ci.yml) and verify (lean-verify.yml) install a second toolchain
after this action. RUSTUP_TOOLCHAIN must not be exported: it would outrank their
rust-toolchain files and give a hit another cache key than an installation.
"""

from __future__ import annotations

import os
import shutil
import subprocess
import sys
import tempfile
import tomllib
import unittest
from pathlib import Path

import yaml

sys.path.insert(0, str(Path(__file__).resolve().parent))

import gha_expr  # noqa: E402

ROOT = Path(__file__).resolve().parent.parent
ACTION = yaml.safe_load((ROOT / ".github/actions/workspace-rust/action.yml").read_text(encoding="utf-8"))
CHANNEL = "1.100.1"
LINUX = ("Linux", "x86_64", "x86_64-unknown-linux-gnu")
HOSTS = (
    LINUX,
    ("Linux", "aarch64", "aarch64-unknown-linux-gnu"),
    ("Darwin", "x86_64", "x86_64-apple-darwin"),
    ("Darwin", "arm64", "aarch64-apple-darwin"),
)
TARGETS = ("thumbv6m-none-eabi", "thumbv7em-none-eabihf", "thumbv8m.main-none-eabihf", "wasm32-unknown-unknown")
PROGRAMS = ("rustc", "cargo", "rustfmt", "cargo-fmt", "cargo-clippy", "clippy-driver")
# How rustup selects the toolchain of a command that names none, reduced to what the action depends on.
RESOLVE = """
channel=${RUSTUP_TOOLCHAIN:-$(sed -n 's/^channel = "\\(.*\\)"/\\1/p' rust-toolchain.toml)}
for toolchain in "$RUSTUP_HOME/toolchains/$channel"-*/; do
  [ -d "$toolchain" ] || { echo "error: toolchain '$channel' is not installed" >&2; exit 1; }
done
"""
RUSTUP = """
echo "$RUSTUP_HOME|$*" >> "$RUSTUP_LOG"
[ "$RUSTUP_EXIT" = 0 ] || exit "$RUSTUP_EXIT"
if [ "$1 $2" = 'toolchain install' ]; then
  mkdir -p "$RUSTUP_HOME/toolchains/$3-stand-in"
  exit 0
fi
"""


def resolve(text: str, context: dict) -> str:
    """Replace the `${{ }}` of a step's `env` value, each of which is one whole value."""
    if text.startswith("${{") and text.endswith("}}"):
        return str(gha_expr.evaluate(text[3:-2], context))
    return text


def snapshot(tree: Path) -> dict[str, tuple[int, int, int]]:
    """The mode, size and modification time of every path under tree."""
    stats = {str(path): path.lstat() for path in (tree, *tree.rglob("*"))}
    return {path: (stat.st_mode, stat.st_size, stat.st_mtime_ns) for path, stat in stats.items()}


def set_writable(tree: Path, writable: bool) -> None:
    subprocess.run(["chmod", "-R", "u+w" if writable else "a-w", str(tree)], check=True)


class WorkspaceRustActionTest(unittest.TestCase):
    def setUp(self) -> None:
        self.dir = Path(tempfile.mkdtemp()).resolve()
        self.addCleanup(shutil.rmtree, self.dir)
        self.bin = self.dir / "bin"
        self.workspace = self.dir / "workspace"
        self.runner_temp = self.dir / "runner temp"
        self.private = self.runner_temp / "workspace-rust"
        self.home = self.dir / "preinstalled"
        self.rustup_log = self.dir / "rustup.log"
        for directory in (self.bin, self.workspace, self.runner_temp):
            directory.mkdir()
        self.pin(CHANNEL)
        self.write_program(self.bin / "rustc", RESOLVE)
        self.write_program(self.bin / "rustup", RUSTUP + RESOLVE)
        self.use_host(LINUX)
        self.new_job()

    def new_job(self) -> None:
        """Forget what earlier calls of the action left: the private directory, the exports and the calls."""
        shutil.rmtree(self.private, ignore_errors=True)
        self.rustup_log.unlink(missing_ok=True)
        self.job_env: dict[str, str] = {}

    def pin(self, channel: str) -> None:
        (self.workspace / "rust-toolchain.toml").write_text(f'[toolchain]\nchannel = "{channel}"\n', encoding="utf-8")

    def write_program(self, path: Path, body: str = "exit 0") -> None:
        path.parent.mkdir(parents=True, exist_ok=True)
        path.write_text(f"#!/bin/sh\n{body}\n", encoding="utf-8")
        path.chmod(0o755)

    def use_host(self, host: tuple[str, str, str]) -> None:
        system, machine, _ = host
        self.write_program(self.bin / "uname", f'case "$1" in -s) echo {system} ;; -m) echo {machine} ;; esac')

    def preinstall(self, host: str = LINUX[2]) -> Path:
        """A tree as rustup lays it out, with every component and standard target of the action's callers."""
        toolchain = self.home / "toolchains" / f"{CHANNEL}-{host}"
        rustlib = toolchain / "lib/rustlib"
        for name in PROGRAMS:
            self.write_program(toolchain / "bin" / name)
        self.write_program(rustlib / host / "bin/llvm-profdata")
        for target in (host, *TARGETS):
            library = rustlib / target / "lib"
            library.mkdir(parents=True)
            (library / "libcore-deadbeef.rlib").write_bytes(b"rlib")
        per_host = ("rustc", "cargo", "rustfmt-preview", "clippy-preview", "llvm-tools-preview")
        lines = [*(f"{name}-{host}" for name in per_host), *(f"rust-std-{t}" for t in (host, *TARGETS)), "rust-src"]
        (rustlib / "components").write_text("\n".join(lines) + "\n", encoding="utf-8")
        return toolchain

    def run_action(self, *, home: str | None = None, rustup_exit: int = 0, **inputs: str) -> dict:
        """Run every step whose condition holds and return what the action exported and printed."""
        given = {name: spec["default"] for name, spec in ACTION["inputs"].items()} | inputs
        context = {"inputs": given, "github": {"workspace": str(self.workspace)}, "steps": {}}
        env = {
            "PATH": f"{self.bin}{os.pathsep}{os.environ['PATH']}",
            "HOME": str(self.dir),
            "RUNNER_TEMP": str(self.runner_temp),
            "RUSTUP_EXIT": str(rustup_exit),
            "RUSTUP_LOG": str(self.rustup_log),
        }
        if home is not None:
            env["FRAKTOR_PREINSTALLED_RUSTUP_HOME"] = home
        exported: dict[str, str] = {}
        ran, log = [], ""
        for step in ACTION["runs"]["steps"]:
            if "if" in step and not gha_expr.truthy(gha_expr.evaluate(step["if"], context)):
                continue
            files = {name: self.dir / name for name in ("GITHUB_ENV", "GITHUB_OUTPUT")}
            for path in files.values():
                path.write_text("", encoding="utf-8")
            script = self.dir / "step.sh"
            script.write_text(step["run"], encoding="utf-8")
            step_env = {name: resolve(value, context) for name, value in step.get("env", {}).items()}
            result = subprocess.run(
                ["bash", "--noprofile", "--norc", "-eo", "pipefail", str(script)],
                cwd=self.workspace,
                env=env | self.job_env | step_env | {name: str(path) for name, path in files.items()},
                capture_output=True,
                text=True,
                check=False,
            )
            ran.append(step["name"])
            log += result.stdout + result.stderr
            exported |= dict(line.split("=", 1) for line in files["GITHUB_ENV"].read_text("utf-8").splitlines())
            self.job_env |= exported
            outputs = dict(line.split("=", 1) for line in files["GITHUB_OUTPUT"].read_text("utf-8").splitlines())
            context["steps"][step.get("id", step["name"])] = {"outputs": outputs}
            if result.returncode != 0:
                return {"code": result.returncode, "env": exported, "log": log, "ran": ran, "hit": None}
        hit = context["steps"]["preinstalled"]["outputs"]["hit"]
        return {"code": 0, "env": exported, "log": log, "ran": ran, "hit": hit}

    def rustup_calls(self) -> list[str]:
        return self.rustup_log.read_text(encoding="utf-8").splitlines() if self.rustup_log.exists() else []

    def run_read_only(self, **inputs: str) -> dict:
        """Run the action on the preinstalled tree, which is read-only and must stay as it is."""
        set_writable(self.home, False)
        try:
            before = snapshot(self.home)
            result = self.run_action(home=str(self.home), **inputs)
            self.assertEqual(snapshot(self.home), before)
        finally:
            set_writable(self.home, True)
        return result

    def assert_reused(self, result: dict, host: str = LINUX[2]) -> None:
        name = f"{CHANNEL}-{host}"
        link = self.private / "toolchains" / name
        self.assertEqual((result["code"], result["hit"]), (0, "true"), result["log"])
        self.assertEqual(result["env"], {"RUSTUP_HOME": str(self.private)})
        settings = self.private / "settings.toml"
        self.assertEqual(
            tomllib.loads(settings.read_text("utf-8")), {"version": "12", "default_toolchain": name}
        )
        self.assertTrue(link.is_symlink())
        self.assertEqual(os.readlink(link), str(self.home / "toolchains" / name))
        self.assertEqual(result["ran"], ["Look for a preinstalled toolchain", "Record the selected compiler"])
        self.assertEqual(self.rustup_calls(), [])
        self.assertEqual([path for path in self.private.rglob("*") if not path.is_dir()], [settings])

    def assert_installed(self, result: dict, reason: str, *calls: str) -> None:
        private = str(self.private)
        self.assertEqual((result["code"], result["hit"]), (0, "false"), result["log"])
        self.assertEqual(result["env"], {"RUSTUP_HOME": private})
        self.assertIn(f"({reason})\n", result["log"])
        self.assertEqual(self.rustup_calls(), [f"{private}|{call}" for call in calls])
        self.assertEqual(result["ran"][-1], "Record the selected compiler")

    def install_call(self, components: str = "rustfmt,clippy", channel: str = CHANNEL) -> str:
        return f"toolchain install {channel} --no-self-update --profile minimal --component {components}"

    def test_a_complete_read_only_tree_is_reused_without_rustup_or_a_write(self):
        self.preinstall()
        result = self.run_read_only(
            components="rustfmt, clippy,,llvm-tools,rust-src", targets=" ".join(TARGETS), rustup_exit=99
        )
        self.assert_reused(result)
        line = f"reusing the preinstalled read-only Rust {CHANNEL} for {LINUX[2]} without a download"
        self.assertIn(line, result["log"])
        self.assertIn("components: rustfmt clippy llvm-tools rust-src", result["log"])
        self.assertIn(f"targets: {' '.join(TARGETS)}", result["log"])

    def test_each_supported_host_reuses_only_its_own_toolchain(self):
        for host in HOSTS:
            for installed in HOSTS:
                with self.subTest(host=host[2], installed=installed[2]):
                    shutil.rmtree(self.home, ignore_errors=True)
                    self.new_job()
                    self.preinstall(installed[2])
                    self.use_host(host)
                    result = self.run_read_only()
                    if host == installed:
                        self.assert_reused(result, host[2])
                    else:
                        missing = self.home / "toolchains" / f"{CHANNEL}-{host[2]}"
                        self.assert_installed(result, f"missing toolchain dir: {missing}", self.install_call())

    def test_a_later_step_can_install_a_second_toolchain_after_a_hit(self):
        self.preinstall()
        set_writable(self.home, False)
        self.addCleanup(set_writable, self.home, True)
        before = snapshot(self.home)
        result = self.run_action(home=str(self.home), rustup_exit=99)
        self.assert_reused(result)
        # What `rustup toolchain install` of a nightly writes to RUSTUP_HOME.
        rustup_home = Path(result["env"]["RUSTUP_HOME"])
        (rustup_home / "tmp").mkdir()
        (rustup_home / "tmp/download").write_bytes(b"archive")
        self.write_program(rustup_home / "toolchains" / f"nightly-2026-11-25-{LINUX[2]}" / "bin/rustc")
        self.assertEqual(snapshot(self.home), before)
        self.assertEqual(len(list((rustup_home / "toolchains").iterdir())), 2)

    def test_a_second_call_in_a_job_replaces_what_the_first_one_left(self):
        self.preinstall()
        entry = self.private / "toolchains" / f"{CHANNEL}-{LINUX[2]}"
        with self.subTest("a hit after an installation"):
            self.write_program(entry / "bin/rustc")
            self.assert_reused(self.run_read_only())
        with self.subTest("a hit after a hit"):
            self.assert_reused(self.run_read_only())
        with self.subTest("an installation after a hit"):
            result = self.run_read_only(components="miri")
            self.assert_installed(result, "missing component: miri", self.install_call("miri"))
            self.assertFalse(entry.is_symlink())
            self.assertFalse((self.private / "settings.toml").exists())

    def test_another_channel_after_a_hit_installs_and_is_selected(self):
        self.preinstall()
        self.assert_reused(self.run_read_only())
        self.pin("1.101.0")
        missing = self.home / "toolchains" / f"1.101.0-{LINUX[2]}"
        self.assert_installed(
            self.run_read_only(targets=TARGETS[0]),
            f"missing toolchain dir: {missing}",
            self.install_call(channel="1.101.0"),
            f"target add {TARGETS[0]}",
        )
        self.assertNotIn("RUSTUP_TOOLCHAIN", self.job_env)
        self.assertEqual([path.name for path in (self.private / "toolchains").iterdir()], ["1.101.0-stand-in"])
        self.assertFalse((self.private / "settings.toml").exists())

    def test_an_installation_keeps_the_settings_of_an_earlier_installation(self):
        self.run_action()
        settings = self.private / "settings.toml"
        settings.write_text('version = "12"\n', encoding="utf-8")
        self.run_action()
        self.assertEqual(settings.read_text("utf-8"), 'version = "12"\n')

    def test_a_relative_home_is_linked_by_its_absolute_path(self):
        self.preinstall()
        relative = os.path.relpath(self.home, self.workspace)
        self.assertFalse(os.path.isabs(relative))
        self.assert_reused(self.run_action(home=relative, rustup_exit=99))

    def test_an_unsupported_host_installs(self):
        self.preinstall()
        self.use_host(("Linux", "riscv64", ""))
        self.assert_installed(self.run_read_only(), "unsupported host: Linux riscv64", self.install_call())

    def test_a_missing_component_installs_and_is_named(self):
        cases = (
            ("rustfmt", "bin/rustfmt"),
            ("rustfmt", "bin/cargo-fmt"),
            ("clippy", "bin/cargo-clippy"),
            ("clippy", "bin/clippy-driver"),
            ("llvm-tools", f"lib/rustlib/{LINUX[2]}/bin/llvm-profdata"),
            ("llvm-tools-preview", f"lib/rustlib/{LINUX[2]}/bin/llvm-profdata"),
            ("miri", None),
        )
        for component, removed in cases:
            with self.subTest(component=component, removed=removed):
                shutil.rmtree(self.home, ignore_errors=True)
                self.new_job()
                toolchain = self.preinstall()
                if removed:
                    (toolchain / removed).unlink()
                result = self.run_read_only(components=component)
                self.assert_installed(result, f"missing component: {component}", self.install_call(component))

    def test_a_missing_target_installs_and_is_named(self):
        self.preinstall()
        targets = f"{TARGETS[0]} armv5te-unknown-linux-gnueabi"
        self.assert_installed(
            self.run_read_only(targets=targets),
            "missing target: armv5te-unknown-linux-gnueabi",
            self.install_call(),
            f"target add {targets}",
        )

    def test_a_target_needs_both_its_core_library_and_its_entry(self):
        target = TARGETS[1]
        for broken in ("library", "entry", "list"):
            with self.subTest(broken=broken):
                shutil.rmtree(self.home, ignore_errors=True)
                self.new_job()
                rustlib = self.preinstall() / "lib/rustlib"
                components = rustlib / "components"
                if broken == "library":
                    (rustlib / target / "lib/libcore-deadbeef.rlib").unlink()
                elif broken == "entry":
                    kept = [line for line in components.read_text("utf-8").splitlines() if target not in line]
                    components.write_text("\n".join(kept) + "\n", encoding="utf-8")
                else:
                    components.unlink()
                result = self.run_read_only(targets=target)
                self.assert_installed(
                    result, f"missing target: {target}", self.install_call(), f"target add {target}"
                )

    def test_another_pinned_channel_installs(self):
        self.preinstall()
        self.pin("1.101.0")
        missing = self.home / "toolchains" / f"1.101.0-{LINUX[2]}"
        self.assert_installed(
            self.run_read_only(), f"missing toolchain dir: {missing}", self.install_call(channel="1.101.0")
        )

    def test_a_toolchain_without_an_executable_compiler_installs(self):
        toolchain = self.preinstall()
        (toolchain / "bin/rustc").chmod(0o644)
        self.assert_installed(
            self.run_read_only(), f"missing program: {toolchain / 'bin/rustc'}", self.install_call()
        )

    def test_without_a_preinstalled_home_it_installs(self):
        absent = str(self.dir / "absent")
        cases = {
            None: "FRAKTOR_PREINSTALLED_RUSTUP_HOME unset",
            "": "FRAKTOR_PREINSTALLED_RUSTUP_HOME unset",
            absent: f"missing preinstalled rustup home: {absent}",
        }
        for home, reason in cases.items():
            with self.subTest(home=home):
                self.new_job()
                self.assert_installed(self.run_action(home=home), reason, self.install_call())

    def test_a_toolchain_file_without_a_channel_fails(self):
        (self.workspace / "rust-toolchain.toml").write_text("[toolchain]\n", encoding="utf-8")
        result = self.run_action()
        self.assertEqual(result["code"], 1)
        self.assertIn("rust-toolchain.toml names no channel", result["log"])
        self.assertEqual(self.rustup_calls(), [])


if __name__ == "__main__":
    unittest.main()
