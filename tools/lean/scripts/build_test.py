"""Tests of tools/lean/scripts/build.sh (#1697, #632).

build.sh runs from a copy in a scratch tools/lean, with fake `lake`, `charon` and `aeneas`,
and a lock file of its own, so no test builds Lean or waits on another worktree's run.
"""

import fcntl
import os
import re
import shutil
import signal
import subprocess
import tempfile
import time
import unittest
from pathlib import Path

SCRIPTS = Path(__file__).resolve().parent
REPO = SCRIPTS.parent.parent.parent

RECORDER = """#!/bin/sh
echo "{name} $*" >> "{log}"
"""


def kill_group(group):
    try:
        os.killpg(group, signal.SIGKILL)
    except ProcessLookupError:
        pass


def alive(pid):
    try:
        os.kill(pid, 0)
    except ProcessLookupError:
        return False
    return (
        subprocess.run(
            ["ps", "-p", str(pid), "-o", "stat="], capture_output=True, text=True, check=False
        ).stdout.strip()[:1]
        != "Z"
    )


HOLD_LOCK = """
import fcntl, sys
f = open(sys.argv[1], "w")
fcntl.flock(f, fcntl.LOCK_EX)
print("held", flush=True)
sys.stdin.read()
"""


class BuildScriptTest(unittest.TestCase):
    def setUp(self):
        self.root = Path(tempfile.mkdtemp())
        self.addCleanup(shutil.rmtree, self.root)
        self.lean = self.root / "lean"
        (self.lean / "scripts").mkdir(parents=True)
        shutil.copy(SCRIPTS / "build.sh", self.lean / "scripts" / "build.sh")
        (self.lean / "Proof.lean").write_text("theorem t : True := trivial\n")
        self.bin = self.root / "bin"
        self.bin.mkdir()
        self.log = self.root / "calls.log"
        self.fake("lake", RECORDER.format(name="lake", log=self.log))
        self.lock = self.root / "lean.lock"
        (self.lean / "targets").mkdir()
        (self.lean / "targets" / "RoundUp.json").write_text("{}\n")
        self.build("lake", "build", env={"GITHUB_ACTIONS": "true"})
        self.log.unlink()

    def spawn(self, command, **kwargs):
        process = subprocess.Popen(command, text=True, **kwargs)
        self.addCleanup(self.stop, process)
        return process

    @staticmethod
    def stop(process):
        if process.poll() is None:
            process.terminate()
            try:
                process.wait(timeout=60)
            except subprocess.TimeoutExpired:
                process.kill()
        process.communicate()

    def until(self, condition, message):
        deadline = time.monotonic() + 30
        while not condition():
            self.assertLess(time.monotonic(), deadline, message)
            time.sleep(0.05)

    def fake(self, name, body):
        path = self.bin / name
        path.write_text(body)
        path.chmod(0o755)

    def build(self, *args, env=None):
        return subprocess.run(
            self.command(*args), check=False, env=self.environ(env), capture_output=True, text=True, timeout=60
        )

    def command(self, *args):
        return ["bash", str(self.lean / "scripts" / "build.sh"), *args]

    def environ(self, env=None):
        drop = ("GITHUB_ACTIONS", "AENEAS_DIR", "FRAKTOR_LEAN_LOCK_HELD")
        environ = {k: v for k, v in os.environ.items() if k not in drop}
        environ["PATH"] = f"{self.bin}:{environ['PATH']}"
        environ["FRAKTOR_LEAN_LOCK_FILE"] = str(self.lock)
        environ.update(env or {})
        return environ

    def calls(self):
        return self.log.read_text().splitlines() if self.log.exists() else []

    def test_lake_runs_directly_without_heavy_queue(self):
        result = self.build("lake", "build", "RoundUp")
        self.assertEqual(result.returncode, 0, result.stderr)
        self.assertEqual(self.calls(), ["lake build RoundUp"])

    def test_one_file_runs_directly_too(self):
        self.assertEqual(self.build("lake", "env", "lean", "Proof.lean").returncode, 0)
        self.assertEqual(self.calls(), ["lake env lean Proof.lean"])

    def test_charon_aeneas_and_run_run_directly(self):
        aeneas = self.lean / ".aeneas"
        aeneas.mkdir()
        for name in ("charon", "aeneas"):
            path = aeneas / name
            path.write_text(RECORDER.format(name=name, log=self.log))
            path.chmod(0o755)
        self.fake("recorded", RECORDER.format(name="recorded", log=self.log))
        for args in (("charon", "version"), ("aeneas", "-backend", "lean"), ("run", "recorded", "x")):
            self.assertEqual(self.build(*args).returncode, 0)
        self.assertEqual(self.calls(), ["charon version", "aeneas -backend lean", "recorded x"])

    def test_a_second_run_waits_for_the_first(self):
        release = self.root / "release"
        self.fake(
            "blocking",
            f'#!/bin/sh\necho "start $1" >> "{self.log}"\n'
            f'while [ ! -e "{release}" ]; do sleep 0.05; done\necho "end $1" >> "{self.log}"\n',
        )
        first = self.spawn(self.command("run", "blocking", "1"), env=self.environ())
        self.addCleanup(release.touch)
        self.until(lambda: self.calls() == ["start 1"], "the first run never started its command")
        waiting = self.root / "second.err"
        with waiting.open("w") as err:
            second = self.spawn(self.command("run", "blocking", "2"), env=self.environ(), stderr=err)
        self.until(lambda: "waiting" in waiting.read_text() or "start 2" in self.calls(), "the second run did nothing")
        self.assertEqual(self.calls(), ["start 1"], "the second run started while the first held the lock")
        self.assertIn("waiting for it to finish", waiting.read_text())
        release.touch()
        self.assertEqual(first.wait(timeout=30), 0)
        self.assertEqual(second.wait(timeout=30), 0)
        self.assertEqual(self.calls(), ["start 1", "end 1", "start 2", "end 2"])

    def test_a_process_the_run_leaves_behind_does_not_keep_the_lock(self):
        pid = self.root / "left.pid"
        self.assertEqual(self.build("run", "sh", "-c", f'sleep 300 >/dev/null 2>&1 & echo $! > "{pid}"').returncode, 0)
        self.addCleanup(lambda: os.kill(int(pid.read_text()), signal.SIGKILL))
        with self.lock.open("w") as probe:
            fcntl.flock(probe, fcntl.LOCK_EX | fcntl.LOCK_NB)

    def test_a_signal_to_the_run_reaches_every_process_it_started(self):
        pid = self.root / "inner.pid"
        run = self.spawn(
            self.command("run", "sh", "-c", f'sleep 300 >/dev/null 2>&1 & echo $! > "{pid}"; wait'), env=self.environ()
        )
        self.until(lambda: pid.exists() and pid.read_text().strip(), "the run never started its inner process")
        inner = int(pid.read_text())
        self.addCleanup(lambda: subprocess.run(["kill", "-9", str(inner)], capture_output=True, check=False))
        run.send_signal(signal.SIGTERM)
        run.wait(timeout=30)
        self.until(lambda: not alive(inner), "the inner process outlived the run")

    def test_a_cancelled_run_keeps_the_lock_until_its_workers_stop(self):
        started = self.root / "worker.started"
        self.fake(
            "slow-worker",
            f"#!/bin/sh\ntrap 'sleep 1; echo stopped >> \"{self.log}\"; exit 0' TERM\n"
            f'touch "{started}"\nwhile :; do sleep 0.1; done\n',
        )
        run = self.spawn(self.command("run", "sh", "-c", "slow-worker & wait"), env=self.environ())
        self.until(started.exists, "the worker never started")
        run.send_signal(signal.SIGTERM)
        run.wait(timeout=30)
        self.assertEqual(self.calls(), ["stopped"], "the run released the lock before its worker stopped")

    def test_a_leader_that_ignores_the_signal_is_killed_after_the_grace_period(self):
        pid = self.root / "leader.pid"
        run = self.spawn(
            self.command("run", "sh", "-c", f'trap "" TERM; echo $$ > "{pid}"; while :; do sleep 0.1; done'),
            env=self.environ({"FRAKTOR_LEAN_CANCEL_SECONDS": "1"}),
        )
        self.until(lambda: pid.exists() and pid.read_text().strip(), "the leader never started")
        leader = int(pid.read_text())
        self.addCleanup(kill_group, leader)
        run.send_signal(signal.SIGTERM)
        self.assertEqual(run.wait(timeout=30), 128 + signal.SIGKILL)
        self.assertFalse(alive(leader), "the run released the lock while its leader still ran")

    def test_a_zombie_left_in_the_group_does_not_keep_the_lock(self):
        pid = self.root / "leader.pid"
        run = self.spawn(
            self.command("run", "sh", "-c", f'echo $$ > "{pid}"; while :; do sleep 0.1; done'), env=self.environ()
        )
        self.until(lambda: pid.exists() and pid.read_text().strip(), "the leader never started")
        group = int(pid.read_text())
        self.addCleanup(kill_group, group)
        zombie = subprocess.Popen(["true"], process_group=group)
        self.addCleanup(zombie.wait)
        self.until(lambda: not alive(zombie.pid), "the zombie never exited")
        run.send_signal(signal.SIGTERM)
        self.assertEqual(run.wait(timeout=20), 128 + signal.SIGTERM)

    def test_an_invalid_grace_period_starts_nothing(self):
        result = self.build("lake", "build", env={"FRAKTOR_LEAN_CANCEL_SECONDS": "30s"})
        self.assertEqual(result.returncode, 2)
        self.assertIn("FRAKTOR_LEAN_CANCEL_SECONDS", result.stderr)
        self.assertEqual(self.calls(), [])

    def test_a_failed_process_listing_keeps_the_lock(self):
        self.fake("ps", "#!/bin/sh\nexit 1\n")
        self.test_a_cancelled_run_keeps_the_lock_until_its_workers_stop()

    def test_a_group_that_outlives_sigkill_releases_the_lock_with_a_warning(self):
        pid = self.root / "leader.pid"
        self.fake("ps", f'#!/bin/sh\necho "$(cat "{pid}") S"\n')
        run = self.spawn(
            self.command("run", "sh", "-c", f'echo $$ > "{pid}"; while :; do sleep 0.1; done'),
            env=self.environ({"FRAKTOR_LEAN_CANCEL_SECONDS": "1"}),
            stderr=subprocess.PIPE,
        )
        self.until(lambda: pid.exists() and pid.read_text().strip(), "the leader never started")
        self.addCleanup(kill_group, int(pid.read_text()))
        run.send_signal(signal.SIGTERM)
        self.assertEqual(run.wait(timeout=40), 128 + signal.SIGTERM)
        self.assertIn("still shows after SIGKILL", run.stderr.read())

    def test_a_nested_entry_does_not_wait_for_itself(self):
        script = f"bash {self.lean / 'scripts' / 'build.sh'} holds-lock && bash {self.lean / 'scripts' / 'build.sh'} lake build"
        result = self.build("run", "sh", "-c", script)
        self.assertEqual(result.returncode, 0, result.stderr)
        self.assertEqual(self.calls(), ["lake build"])

    def test_the_lock_is_released_when_the_holder_fails(self):
        self.fake("failing", "#!/bin/sh\nexit 3\n")
        self.assertEqual(self.build("run", "failing").returncode, 3)
        result = self.build("lake", "build")
        self.assertEqual(result.returncode, 0)
        self.assertNotIn("waiting", result.stderr)

    def test_github_actions_takes_no_lock(self):
        holder = self.spawn(["python3", "-c", HOLD_LOCK, str(self.lock)], stdin=subprocess.PIPE, stdout=subprocess.PIPE)
        self.assertEqual(holder.stdout.readline().strip(), "held")
        result = self.build("lake", "build", env={"GITHUB_ACTIONS": "true"})
        self.assertEqual(result.returncode, 0, result.stderr)
        self.assertEqual(self.calls(), ["lake build"])

    def test_the_default_lock_is_shared_across_repositories(self):
        home = self.root / "home"
        environ = self.environ({"HOME": str(home)})
        del environ["FRAKTOR_LEAN_LOCK_FILE"]
        result = subprocess.run(
            self.command("lake", "build"), env=environ, capture_output=True, text=True, timeout=60, check=False
        )
        self.assertEqual(result.returncode, 0, result.stderr)
        self.assertTrue((home / ".cache" / "lean" / "lean.lock").is_file())

    def test_holds_lock(self):
        self.assertEqual(self.build("holds-lock").returncode, 1)
        self.assertEqual(self.build("holds-lock", env={"GITHUB_ACTIONS": "true"}).returncode, 0)
        self.assertEqual(self.build("run", "bash", str(self.lean / "scripts" / "build.sh"), "holds-lock").returncode, 0)

    def test_lake_reconfigures_once_after_the_target_files_change(self):
        github = {"GITHUB_ACTIONS": "true"}
        (self.lean / "targets" / "TokenBucket.json").write_text("{}\n")
        self.build("lake", "build", "TokenBucket", env=github)
        self.build("lake", "build", "TokenBucket", env=github)
        (self.lean / "targets" / "TokenBucket.json").write_text('{"default_target": false}\n')
        self.build("lake", "build", env=github)
        self.assertEqual(
            self.calls(),
            ["lake -R env true", "lake build TokenBucket", "lake build TokenBucket", "lake -R env true", "lake build"],
        )

    def test_a_failed_reconfigure_keeps_reconfiguring(self):
        github = {"GITHUB_ACTIONS": "true"}
        (self.lean / "targets" / "TokenBucket.json").write_text("{}\n")
        self.fake("lake", RECORDER.format(name="lake", log=self.log) + "exit 1\n")
        self.assertEqual(self.build("lake", "build", env=github).returncode, 1)
        self.fake("lake", RECORDER.format(name="lake", log=self.log))
        self.build("lake", "build", env=github)
        self.build("lake", "build", env=github)
        self.assertEqual(self.calls(), ["lake -R env true", "lake -R env true", "lake build", "lake build"])

    def test_the_reconfigure_is_of_tools_lean_whatever_the_command(self):
        github = {"GITHUB_ACTIONS": "true"}
        self.fake("lake", f'#!/bin/sh\necho "lake $* @$(pwd -P)" >> "{self.log}"\n')
        here = self.lean.resolve()
        cases = (("--help",), ("build", "--help=true"), ("build", "--dir", str(self.root)), ("--version",))
        for args in cases:
            (self.lean / "targets" / "TokenBucket.json").write_text(f'{{"case": "{args}"}}\n')
            self.build("lake", *args, env=github)
        self.assertEqual(
            self.calls(),
            [line for args in cases for line in (f"lake -R env true @{here}", f"lake {' '.join(args)} @{here}")],
        )

    def test_there_is_no_single_file_exception(self):
        result = self.build("single-file", str(self.lean / "Proof.lean"))
        self.assertEqual(result.returncode, 2)
        self.assertEqual(self.calls(), [])


class NoHeavyQueueGuardTest(unittest.TestCase):
    def tracked_lean(self):
        names = subprocess.run(
            ["git", "ls-files", "--", "tools/lean", "tools/doc-semantic-verify/lean"],
            cwd=REPO,
            check=True,
            capture_output=True,
            text=True,
        ).stdout.split()
        return {name: (REPO / name).read_text(encoding="utf-8") for name in names if name.endswith(".lean")}

    def test_no_lean_file_or_lakefile_checks_a_heavy_queue_ticket(self):
        checking = [
            name
            for name, text in self.tracked_lean().items()
            if any(mark in text for mark in ("heavyQueueGuard", "HEAVY_QUEUE_HELD"))
        ]
        self.assertEqual(checking, [])

    def test_the_kept_module_has_no_code(self):
        text = self.tracked_lean()["tools/lean/HeavyQueueGuard.lean"]
        code = re.sub(r"/-.*?-/", "", text, flags=re.DOTALL)
        self.assertEqual([line for line in code.splitlines() if line.strip()], ["module"])


if __name__ == "__main__":
    unittest.main()
