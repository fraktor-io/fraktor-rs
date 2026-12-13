#!/usr/bin/env python3
# SPDX-License-Identifier: Apache-2.0
"""Check which queue scripts/check_pr.sh waits through (#1601).

check_pr.sh runs in a copy of the scripts directory, with stand-ins on PATH for
cargo, rustup and heavy-queue and in the copy for the pause guard. Each
stand-in writes its arguments to a log, so the test sees which queue the entry
hands itself to, without running any gate.
"""

from __future__ import annotations

import os
import shutil
import signal
import subprocess
import sys
import tempfile
import time
import unittest
from pathlib import Path

SCRIPTS = Path(__file__).resolve().parent
RECORD = '#!/bin/sh\nprintf "%s %s\\n" "$(basename "$0")" "$*" >> "$CHECK_PR_ENTRY_LOG"\n'
RECORD_PY = (
    "import os, sys\n"
    "with open(os.environ['CHECK_PR_ENTRY_LOG'], 'a') as log:\n"
    "    log.write(os.path.basename(sys.argv[0]) + ' ' + ' '.join(sys.argv[1:]) + '\\n')\n"
)


class CheckPrEntryTest(unittest.TestCase):
    def setUp(self) -> None:
        temporary = tempfile.TemporaryDirectory()
        self.addCleanup(temporary.cleanup)
        self.root = Path(temporary.name)
        self.repo = self.root / "repo"
        (self.repo / "scripts").mkdir(parents=True)
        shutil.copy(SCRIPTS / "check_pr.sh", self.repo / "scripts" / "check_pr.sh")
        self.write(self.repo / "scripts" / "local_rust_pause_guard.py", RECORD_PY)
        self.write(
            self.repo / "scripts" / "select_formal_targets.py",
            'import json; print(json.dumps({"kind": "none", "targets": []}))\n',
        )
        self.bin = self.root / "bin"
        self.bin.mkdir()
        self.write(self.bin / "cargo", RECORD)
        self.write(self.bin / "rustup", "#!/bin/sh\necho thumbv7em-none-eabihf\n")
        os.symlink(sys.executable, self.bin / "python3")
        self.log = self.root / "calls.log"

    @staticmethod
    def write(path: Path, text: str) -> None:
        path.write_text(text, encoding="utf-8")
        path.chmod(0o755)

    def run_entry(self, *args: str, code: int = 0, **extra: str) -> list[str]:
        env = {
            "PATH": f"{self.bin}:/usr/bin:/bin",
            "HOME": str(self.root),
            "CHECK_PR_ENTRY_LOG": str(self.log),
            **extra,
        }
        result = subprocess.run(
            ["bash", str(self.repo / "scripts" / "check_pr.sh"), *args],
            cwd=self.root,
            env=env,
            capture_output=True,
            text=True,
            timeout=30,
        )
        self.assertEqual(result.returncode, code, result.stderr)
        self.stderr = result.stderr
        return self.log.read_text(encoding="utf-8").splitlines()

    def test_the_machine_heavy_queue_runs_the_check_when_it_is_on_path(self) -> None:
        self.write(self.bin / "heavy-queue", RECORD)
        calls = self.run_entry()
        self.assertEqual(
            calls[-1],
            f"heavy-queue run -- env FRAKTOR_CHECK_PR_QUEUED=1 bash {self.repo.resolve()}/scripts/check_pr.sh --core-only",
        )

    def test_without_heavy_queue_the_check_stops_and_says_where_to_get_it(self) -> None:
        calls = self.run_entry(code=2)
        self.assertEqual([call.split(" ", 1)[0] for call in calls], ["local_rust_pause_guard.py"])
        self.assertIn("heavy-queue is not on PATH", self.stderr)
        self.assertIn("j5ik2o/heavy-queue", self.stderr)

    def test_the_remote_check_takes_the_run_when_it_is_on_path(self) -> None:
        self.write(self.bin / "heavy-queue", RECORD)
        self.write(self.bin / "heavy-queue-remote-check", RECORD)
        calls = self.run_entry("--all")
        self.assertEqual(calls[-1], f"heavy-queue-remote-check --repo {self.repo.resolve()} --core-only --all")
        self.assertNotIn("heavy-queue run", "\n".join(calls))
        self.assertNotIn("cargo", "\n".join(calls))

    def test_the_remote_check_falls_back_to_the_machine_queue_with_local_set(self) -> None:
        self.write(self.bin / "heavy-queue", RECORD)
        self.write(self.bin / "heavy-queue-remote-check", RECORD)
        calls = self.run_entry(FRAKTOR_CHECK_PR_LOCAL="1")
        self.assertEqual(
            calls[-1],
            f"heavy-queue run -- env FRAKTOR_CHECK_PR_QUEUED=1 bash {self.repo.resolve()}/scripts/check_pr.sh --core-only",
        )
        self.assertNotIn("heavy-queue-remote-check", "\n".join(calls))


class CheckPrKacheTest(unittest.TestCase):
    def setUp(self) -> None:
        temporary = tempfile.TemporaryDirectory()
        self.addCleanup(temporary.cleanup)
        self.root = Path(temporary.name)
        self.repo = self.root / "repo"
        (self.repo / "scripts").mkdir(parents=True)
        shutil.copy(SCRIPTS / "check_pr.sh", self.repo / "scripts" / "check_pr.sh")
        self.write(self.repo / "scripts" / "local_rust_pause_guard.py", "pass\n")
        self.write(self.repo / "scripts" / "select_rust_scope.py", "print('')\n")
        self.write(self.repo / "scripts" / "select_check_pr_jobs.py", "print('')\n")
        self.env_dump = self.root / "fast_gates_env.txt"
        self.write(
            self.repo / "scripts" / "check_fast_gates.sh",
            "#!/usr/bin/env bash\n"
            "printf 'RUSTC_WRAPPER=%s\\nKACHE_CONFIG=%s\\nKACHE_CACHE_DIR=%s\\n"
            "KACHE_SOCKET_PATH=%s\\nKACHE_MAX_SIZE=%s\\nKACHE_DISABLED=%s\\n' "
            '"${RUSTC_WRAPPER:-}" "${KACHE_CONFIG:-}" "${KACHE_CACHE_DIR:-}" '
            '"${KACHE_SOCKET_PATH:-}" "${KACHE_MAX_SIZE:-}" "${KACHE_DISABLED:-}" '
            f'> "{self.env_dump}"\n',
        )
        self.bin = self.root / "bin"
        self.bin.mkdir()
        self.write(self.bin / "git", "#!/bin/sh\necho deadbeef\n")
        os.symlink(sys.executable, self.bin / "python3")

    @staticmethod
    def write(path: Path, text: str) -> None:
        path.parent.mkdir(parents=True, exist_ok=True)
        path.write_text(text, encoding="utf-8")
        path.chmod(0o755)

    def install_fake_kache(self) -> Path:
        kache_dir = self.root / ".local" / "lib" / "fraktor-kache" / "v2.5.1"
        kache_bin = kache_dir / "kache"
        self.write(kache_bin, "#!/bin/sh\nexit 0\n")
        self.write(kache_dir / "kache-engine", "#!/bin/sh\nexit 0\n")
        kache_base = self.root / ".cache" / "fraktor-rs" / "kache"
        kache_base.mkdir(parents=True, exist_ok=True)
        (kache_base / "config.toml").write_text(
            f'[cache]\nlocal_store = "{kache_base / "store"}"\nlocal_max_size = "30GiB"\n', encoding="utf-8"
        )
        return kache_bin

    def run_core(self, **extra: str) -> dict[str, str]:
        env = {
            "PATH": f"{self.bin}:/usr/bin:/bin",
            "HOME": str(self.root),
            "FRAKTOR_CHECK_PR_QUEUED": "1",
            "FRAKTOR_CHECK_PR_LOG_DIR": str(self.root / "logs"),
            **extra,
        }
        result = subprocess.run(
            ["bash", str(self.repo / "scripts" / "check_pr.sh"), "--core-only"],
            cwd=self.repo,
            env=env,
            capture_output=True,
            text=True,
            timeout=30,
        )
        self.assertEqual(result.returncode, 0, result.stdout + result.stderr)
        parsed: dict[str, str] = {}
        for line in self.env_dump.read_text(encoding="utf-8").splitlines():
            key, _, value = line.partition("=")
            parsed[key] = value
        return parsed

    def test_auto_enables_local_kache_when_installed(self) -> None:
        kache_bin = self.install_fake_kache()
        observed = self.run_core()
        kache_base = self.root / ".cache" / "fraktor-rs" / "kache"
        self.assertEqual(observed["RUSTC_WRAPPER"], str(kache_bin))
        self.assertEqual(observed["KACHE_CONFIG"], str(kache_base / "config.toml"))
        self.assertEqual(observed["KACHE_CACHE_DIR"], str(kache_base / "store"))
        self.assertEqual(observed["KACHE_SOCKET_PATH"], str(kache_base / "kache.sock"))
        self.assertEqual(observed["KACHE_MAX_SIZE"], "30GiB")
        self.assertFalse((self.root / ".cargo" / "config.toml").exists())

    def test_noop_when_kache_is_not_installed(self) -> None:
        observed = self.run_core()
        self.assertEqual(observed["RUSTC_WRAPPER"], "")
        self.assertEqual(observed["KACHE_CONFIG"], "")

    def test_kache_disabled_env_unsets_rustc_wrapper(self) -> None:
        self.install_fake_kache()
        observed = self.run_core(KACHE_DISABLED="1", RUSTC_WRAPPER="/tmp/stale-wrapper")
        self.assertEqual(observed["KACHE_DISABLED"], "1")
        self.assertEqual(observed["RUSTC_WRAPPER"], "")

    def test_disable_flag_file_unsets_rustc_wrapper(self) -> None:
        self.install_fake_kache()
        flag = self.root / ".orca" / "bots" / "fraktor-rs" / "state" / "kache-disabled"
        flag.parent.mkdir(parents=True, exist_ok=True)
        flag.write_text("", encoding="utf-8")
        observed = self.run_core(RUSTC_WRAPPER="/tmp/stale-wrapper")
        self.assertEqual(observed["KACHE_DISABLED"], "1")
        self.assertEqual(observed["RUSTC_WRAPPER"], "")

    def test_ci_environment_skips_local_kache_auto_enable(self) -> None:
        self.install_fake_kache()
        observed = self.run_core(CI="true")
        self.assertEqual(observed["RUSTC_WRAPPER"], "")
        observed_gha = self.run_core(GITHUB_ACTIONS="true")
        self.assertEqual(observed_gha["RUSTC_WRAPPER"], "")

    def test_preserves_existing_rustc_wrapper(self) -> None:
        self.install_fake_kache()
        observed = self.run_core(RUSTC_WRAPPER="/usr/local/bin/custom-wrapper")
        self.assertEqual(observed["RUSTC_WRAPPER"], "/usr/local/bin/custom-wrapper")

    def test_coverage_build_bypasses_kache_while_other_steps_keep_it(self) -> None:
        kache_bin = self.install_fake_kache()
        self.write(self.repo / "scripts" / "select_check_pr_jobs.py", "print('condition-one-coverage')\n")
        self.write(self.repo / "scripts" / "condition_one_coverage.py", "pass\n")
        fake_binary = self.root / "fake_kernel_source_tests"
        self.write(fake_binary, "#!/bin/sh\nexit 0\n")
        coverage_env = self.root / "coverage_cargo_env.txt"
        self.write(self.bin / "rustup", "#!/bin/sh\nexit 0\n")
        self.write(self.bin / "jq", f"#!/bin/sh\nprintf '%s\\n' '{fake_binary}'\n")
        self.write(
            self.bin / "cargo",
            "#!/usr/bin/env bash\n"
            "printf 'RUSTFLAGS=%s\\nRUSTC_WRAPPER=%s\\nCARGO_BUILD_RUSTC_WRAPPER=%s\\nKACHE_DISABLED=%s\\n' "
            '"${RUSTFLAGS:-}" "${RUSTC_WRAPPER:-}" "${CARGO_BUILD_RUSTC_WRAPPER:-}" "${KACHE_DISABLED:-}" '
            f'> "{coverage_env}"\n',
        )
        observed_fast_gates = self.run_core(CARGO_BUILD_RUSTC_WRAPPER=str(kache_bin))
        self.assertEqual(observed_fast_gates["RUSTC_WRAPPER"], str(kache_bin))
        self.assertEqual(observed_fast_gates["KACHE_DISABLED"], "")
        observed_coverage: dict[str, str] = {}
        for line in coverage_env.read_text(encoding="utf-8").splitlines():
            key, _, value = line.partition("=")
            observed_coverage[key] = value
        self.assertEqual(observed_coverage["RUSTFLAGS"], "-C instrument-coverage")
        self.assertEqual(observed_coverage["RUSTC_WRAPPER"], "")
        self.assertEqual(observed_coverage["CARGO_BUILD_RUSTC_WRAPPER"], "")
        self.assertEqual(observed_coverage["KACHE_DISABLED"], "1")


class CheckPrBuildOutputCleanupTest(unittest.TestCase):
    """A Mac run removes target/, tools/*/target and tools/*/*/target on the way out (#2270)."""

    REMOVED = ("target/debug/build/x", "tools/a/target/debug/x", "tools/a/b/target/debug/x")
    KEPT = ("tools/a/src/lib.rs", "tools/a/b/c/target/engine.rs", "crates/x/src/lib.rs")

    def setUp(self) -> None:
        temporary = tempfile.TemporaryDirectory()
        self.addCleanup(temporary.cleanup)
        self.root = Path(temporary.name)
        self.repo = self.root / "repo"
        (self.repo / "scripts").mkdir(parents=True)
        shutil.copy(SCRIPTS / "check_pr.sh", self.repo / "scripts" / "check_pr.sh")
        self.write(self.repo / "scripts" / "local_rust_pause_guard.py", "pass\n")
        self.write(self.repo / "scripts" / "select_rust_scope.py", "print('')\n")
        self.write(self.repo / "scripts" / "select_check_pr_jobs.py", "print('')\n")
        self.write(
            self.repo / "scripts" / "select_formal_targets.py",
            'import json; print(json.dumps({"kind": "none", "targets": []}))\n',
        )
        self.env_dump = self.root / "fast_gates_env.txt"
        self.fast_gates(0)
        self.bin = self.root / "bin"
        self.bin.mkdir()
        self.write(self.bin / "git", "#!/bin/sh\necho deadbeef\n")
        self.write(self.bin / "uname", "#!/bin/sh\necho Darwin\n")
        os.symlink(sys.executable, self.bin / "python3")
        for path in self.REMOVED + self.KEPT:
            (self.repo / path).parent.mkdir(parents=True, exist_ok=True)
            (self.repo / path).write_text("x", encoding="utf-8")

    @staticmethod
    def write(path: Path, text: str) -> None:
        path.parent.mkdir(parents=True, exist_ok=True)
        path.write_text(text, encoding="utf-8")
        path.chmod(0o755)

    def fast_gates(self, code: int, then: str = "") -> None:
        self.write(
            self.repo / "scripts" / "check_fast_gates.sh",
            "#!/usr/bin/env bash\n"
            "printf 'CARGO_PROFILE_DEV_DEBUG=%s\\n' \"${CARGO_PROFILE_DEV_DEBUG-unset}\" "
            f'> "{self.env_dump}"\n{then}exit {code}\n',
        )

    def env(self, **extra: str) -> dict[str, str]:
        return {
            "PATH": f"{self.bin}:/usr/bin:/bin",
            "HOME": str(self.root),
            "FRAKTOR_CHECK_PR_QUEUED": "1",
            "FRAKTOR_CHECK_PR_LOG_DIR": str(self.root / "logs"),
            **extra,
        }

    def run_core(self, code: int = 0, **extra: str) -> str:
        result = subprocess.run(
            ["bash", str(self.repo / "scripts" / "check_pr.sh"), "--core-only"],
            cwd=self.repo,
            env=self.env(**extra),
            capture_output=True,
            text=True,
            timeout=30,
        )
        self.assertEqual(result.returncode, code, result.stdout + result.stderr)
        return result.stdout

    def present(self) -> list[str]:
        return [path for path in self.REMOVED + self.KEPT if (self.repo / path).exists()]

    def assert_removed(self) -> None:
        self.assertEqual(self.present(), list(self.KEPT))
        for path in ("target", "tools/a/target", "tools/a/b/target"):
            self.assertFalse((self.repo / path).exists(), path)

    def assert_kept(self) -> None:
        self.assertEqual(self.present(), list(self.REMOVED + self.KEPT))

    def runs_dir(self) -> Path:
        return self.root / ".cache" / "fraktor-rs" / "check-pr-runs"

    def test_a_passing_run_removes_the_build_outputs(self) -> None:
        out = self.run_core()
        self.assert_removed()
        self.assertIn("check_pr: removed target/", out)
        self.assertEqual([path for path in self.runs_dir().rglob("*") if path.is_file()], [])

    def test_a_failing_run_removes_the_build_outputs(self) -> None:
        self.fast_gates(1)
        self.run_core(code=1)
        self.assert_removed()

    @staticmethod
    def bash_binaries() -> list[str]:
        seen: set[str] = set()
        result: list[str] = []
        for candidate in ("/bin/bash", shutil.which("bash")):
            if not candidate or not os.path.exists(candidate):
                continue
            real = os.path.realpath(candidate)
            if real not in seen:
                seen.add(real)
                result.append(candidate)
        return result or ["bash"]

    def _run_interrupted(
        self, bash_bin: str, signal_number: signal.Signals, code: int, *, close_pipes: bool = False
    ) -> None:
        self.setUp()
        started = self.root / "started"
        # The stub becomes the sleep, so the signal ends a child, not a stub between commands.
        self.fast_gates(0, then=f'touch "{started}"\nexec sleep 20\n')
        stream = subprocess.PIPE if close_pipes else subprocess.DEVNULL
        process = subprocess.Popen(
            [bash_bin, str(self.repo / "scripts" / "check_pr.sh"), "--core-only"],
            cwd=self.repo,
            env=self.env(),
            stdout=stream,
            stderr=stream,
            start_new_session=True,
            # A shell started as a background job ignores SIGINT, and bash cannot trap what it inherits ignored.
            preexec_fn=lambda: [signal.signal(n, signal.SIG_DFL) for n in (signal.SIGINT, signal.SIGTERM)],
        )
        deadline = time.monotonic() + 20
        while not started.exists() and time.monotonic() < deadline:
            time.sleep(0.05)
        if close_pipes:
            assert process.stdout is not None and process.stderr is not None
            process.stdout.close()
            process.stderr.close()
        time.sleep(0.2)
        os.killpg(process.pid, signal_number)
        self.assertEqual(process.wait(timeout=20), code)
        self.assert_removed()
        self.assertEqual([path for path in self.runs_dir().rglob("*") if path.is_file()], [])
        if not close_pipes:
            log_deadline = time.monotonic() + 5
            logs: list[Path] = []
            log_text = ""
            while time.monotonic() < log_deadline:
                logs = list((self.root / "logs").glob("*.log"))
                if len(logs) == 1:
                    log_text = logs[0].read_text(encoding="utf-8")
                    if "check_pr: removed target/" in log_text:
                        break
                time.sleep(0.05)
            self.assertEqual(len(logs), 1)
            self.assertIn("check_pr: removed target/", log_text)

    def test_an_interrupted_run_removes_the_build_outputs(self) -> None:
        for bash_bin in self.bash_binaries():
            for signal_number, code in ((signal.SIGINT, 130), (signal.SIGTERM, 143)):
                with self.subTest(bash=bash_bin, signal=signal_number.name):
                    self._run_interrupted(bash_bin, signal_number, code)

    def test_an_interrupted_run_with_closed_pipes_still_cleans_up_without_sigpipe(self) -> None:
        for bash_bin in self.bash_binaries():
            for signal_number, code in ((signal.SIGINT, 130), (signal.SIGTERM, 143)):
                with self.subTest(bash=bash_bin, signal=signal_number.name):
                    self._run_interrupted(bash_bin, signal_number, code, close_pipes=True)

    def test_a_run_that_fails_before_its_first_stage_removes_the_build_outputs(self) -> None:
        # With --all, the job selection fails before any stage is timed; macOS's
        # /bin/bash 3.2 must still reach the cleanup with no stage time to report.
        self.write(self.repo / "scripts" / "select_check_pr_jobs.py", "raise SystemExit(1)\n")
        result = subprocess.run(
            ["/bin/bash", str(self.repo / "scripts" / "check_pr.sh"), "--core-only", "--all"],
            cwd=self.repo,
            env=self.env(),
            capture_output=True,
            text=True,
            timeout=30,
        )
        self.assertEqual(result.returncode, 1, result.stdout + result.stderr)
        self.assert_removed()

    def test_keep_target_keeps_the_build_outputs(self) -> None:
        out = self.run_core(FRAKTOR_CHECK_PR_KEEP_TARGET="1")
        self.assert_kept()
        self.assertIn("FRAKTOR_CHECK_PR_KEEP_TARGET=1", out)
        self.fast_gates(1)
        self.run_core(code=1, FRAKTOR_CHECK_PR_KEEP_TARGET="1")
        self.assert_kept()

    def test_ci_and_the_spark_container_keep_the_build_outputs(self) -> None:
        for extra in ({"CI": "true"}, {"GITHUB_ACTIONS": "true"}, {"HQRC_IN_CONTAINER": "1"}):
            with self.subTest(**extra):
                self.run_core(**extra)
                self.assert_kept()
                self.assertEqual(self.env_dump.read_text(encoding="utf-8"), "CARGO_PROFILE_DEV_DEBUG=unset\n")
        self.write(self.bin / "uname", "#!/bin/sh\necho Linux\n")
        self.run_core()
        self.assert_kept()
        self.assertEqual(self.env_dump.read_text(encoding="utf-8"), "CARGO_PROFILE_DEV_DEBUG=unset\n")

    def test_a_mac_run_builds_without_debug_info_unless_asked(self) -> None:
        self.run_core()
        self.assertEqual(self.env_dump.read_text(encoding="utf-8"), "CARGO_PROFILE_DEV_DEBUG=0\n")
        self.run_core(CARGO_PROFILE_DEV_DEBUG="2")
        self.assertEqual(self.env_dump.read_text(encoding="utf-8"), "CARGO_PROFILE_DEV_DEBUG=2\n")

    def test_a_live_run_of_the_same_worktree_keeps_the_build_outputs(self) -> None:
        self.run_core()
        (marker_dir,) = list(self.runs_dir().iterdir())
        for path in self.REMOVED:
            (self.repo / path).parent.mkdir(parents=True, exist_ok=True)
            (self.repo / path).write_text("x", encoding="utf-8")
        (marker_dir / "live").write_text(f"{os.getpid()}\n", encoding="utf-8")
        out = self.run_core()
        self.assert_kept()
        self.assertIn(f"another run (pid {os.getpid()})", out)
        dead = subprocess.Popen(["true"])
        dead.wait()
        (marker_dir / "live").write_text(f"{dead.pid}\n", encoding="utf-8")
        self.run_core()
        self.assert_removed()
        self.assertFalse((marker_dir / "live").exists())

    def worktree_runs(self) -> Path:
        digest = subprocess.run(
            ["cksum"], input=str(self.repo.resolve()), capture_output=True, text=True, check=True
        ).stdout.split()[0]
        return self.runs_dir() / digest

    def lock(self, pid: int) -> Path:
        lock = self.worktree_runs().with_suffix(".lk")
        lock.parent.mkdir(parents=True, exist_ok=True)
        os.symlink(str(pid), lock)
        return lock

    def start_core(self, **extra: str) -> subprocess.Popen[bytes]:
        return subprocess.Popen(
            ["bash", str(self.repo / "scripts" / "check_pr.sh"), "--core-only"],
            cwd=self.repo,
            env=self.env(**extra),
            stdout=subprocess.DEVNULL,
            stderr=subprocess.DEVNULL,
            start_new_session=True,
            preexec_fn=lambda: [signal.signal(n, signal.SIG_DFL) for n in (signal.SIGINT, signal.SIGTERM)],
        )

    def test_a_run_waits_for_the_worktree_lock_before_it_registers(self) -> None:
        lock = self.lock(os.getpid())
        process = self.start_core()
        time.sleep(2)
        self.assertIsNone(process.poll())
        self.assertFalse(self.env_dump.exists())
        lock.unlink()
        self.assertEqual(process.wait(timeout=20), 0)
        self.assert_removed()

    def test_a_run_that_fails_while_it_holds_the_lock_lets_it_go(self) -> None:
        # The marker cannot be written, so the registration fails under errexit
        # with the lock held; the exit must not wait on its own lock.
        runs = self.worktree_runs()
        runs.mkdir(parents=True)
        runs.chmod(0o555)
        self.addCleanup(runs.chmod, 0o755)
        result = subprocess.run(
            ["bash", str(self.repo / "scripts" / "check_pr.sh"), "--core-only"],
            cwd=self.repo,
            env=self.env(),
            capture_output=True,
            text=True,
            timeout=30,
        )
        self.assertNotEqual(result.returncode, 0, result.stdout + result.stderr)
        self.assertFalse(os.path.lexists(runs.with_suffix(".lk")))
        self.assert_removed()

    def test_a_lock_left_by_a_dead_run_is_broken(self) -> None:
        dead = subprocess.Popen(["true"])
        dead.wait()
        self.lock(dead.pid)
        self.run_core()
        self.assert_removed()

    def test_a_signal_during_the_removal_does_not_cut_it_short(self) -> None:
        lock = self.lock(os.getpid())
        process = self.start_core(FRAKTOR_CHECK_PR_RUN_ID="outer")
        deadline = time.monotonic() + 20
        while not self.env_dump.exists() and time.monotonic() < deadline:
            time.sleep(0.05)
        time.sleep(1)
        os.killpg(process.pid, signal.SIGTERM)
        time.sleep(1)
        self.assertIsNone(process.poll())
        lock.unlink()
        self.assertEqual(process.wait(timeout=20), 0)
        self.assert_removed()

    def test_the_host_entry_removes_the_build_outputs_after_the_remote_check(self) -> None:
        log = self.root / "calls.log"
        record = f'#!/bin/sh\nprintf "%s %s\\n" "$(basename "$0")" "$FRAKTOR_CHECK_PR_RUN_ID" >> "{log}"\n'
        self.write(self.bin / "heavy-queue-remote-check", record)
        result = subprocess.run(
            ["bash", str(self.repo / "scripts" / "check_pr.sh")],
            cwd=self.repo,
            env={k: v for k, v in self.env().items() if k != "FRAKTOR_CHECK_PR_QUEUED"},
            capture_output=True,
            text=True,
            timeout=30,
        )
        self.assertEqual(result.returncode, 0, result.stdout + result.stderr)
        self.assert_removed()
        (call,) = log.read_text(encoding="utf-8").splitlines()
        self.assertRegex(call, r"^heavy-queue-remote-check [0-9]+$")
        self.assertEqual([path for path in self.runs_dir().rglob("*") if path.is_file()], [])

    def test_the_host_entry_keeps_the_build_outputs_when_a_tool_is_missing(self) -> None:
        result = subprocess.run(
            ["bash", str(self.repo / "scripts" / "check_pr.sh")],
            cwd=self.repo,
            env={k: v for k, v in self.env().items() if k != "FRAKTOR_CHECK_PR_QUEUED"},
            capture_output=True,
            text=True,
            timeout=30,
        )
        self.assertEqual(result.returncode, 2, result.stdout + result.stderr)
        self.assertIn("'cargo' is required", result.stderr)
        self.assert_kept()

    def test_the_cleanup_globs_reach_no_tracked_file(self) -> None:
        tracked = subprocess.run(
            ["git", "ls-files", "--", "target", ":(glob)tools/*/target/**", ":(glob)tools/*/*/target/**"],
            cwd=SCRIPTS.parent,
            capture_output=True,
            text=True,
            check=True,
        ).stdout
        self.assertEqual(tracked, "")


if __name__ == "__main__":
    unittest.main()
