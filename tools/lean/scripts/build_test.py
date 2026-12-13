"""Tests of tools/lean/scripts/build.sh and check_guard_imports.py (#1697).

build.sh runs from a copy in a scratch tools/lean, with fake `lake` and `heavy-queue`
first on PATH, so no test builds Lean.
"""

import json
import os
import re
import shutil
import subprocess
import sys
import tempfile
import unittest
from pathlib import Path

SCRIPTS = Path(__file__).resolve().parent
sys.path.insert(0, str(SCRIPTS))
import check_guard_imports  # noqa: E402

RECORDER = """#!/bin/sh
echo "{name} $*" >> "{log}"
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
        for name in ("lake", "heavy-queue"):
            self.fake(name, RECORDER.format(name=name, log=self.log))
        (self.lean / "targets").mkdir()
        (self.lean / "targets" / "RoundUp.json").write_text("{}\n")
        self.build("lake", "build", env={"GITHUB_ACTIONS": "true"})
        self.log.unlink()

    def fake(self, name, body):
        path = self.bin / name
        path.write_text(body)
        path.chmod(0o755)

    def build(self, *args, env=None):
        environ = {k: v for k, v in os.environ.items() if k not in ("HEAVY_QUEUE_HELD", "GITHUB_ACTIONS", "AENEAS_DIR")}
        environ["PATH"] = f"{self.bin}:{environ['PATH']}"
        environ.update(env or {})
        return subprocess.run(
            ["bash", str(self.lean / "scripts" / "build.sh"), *args], env=environ, capture_output=True, text=True
        )

    def self_path(self):
        return f"{self.lean.resolve()}/scripts/build.sh"

    def calls(self):
        return self.log.read_text().splitlines() if self.log.exists() else []

    def ticket(self, started=True, exclusive=False, kind="lean"):
        record = {"pid": 1, "exclusive": exclusive}
        if kind is not None:
            record["kind"] = kind
        ticket = self.root / "1-1.ticket"
        ticket.write_text(json.dumps(record))
        if started:
            Path(f"{ticket}.started").write_text("")
        return str(ticket)

    def test_lake_outside_a_ticket_goes_through_heavy_queue_kind_lean(self):
        self.assertEqual(self.build("lake", "build", "RoundUp").returncode, 0)
        self.assertEqual(self.calls()[0], f"heavy-queue run --kind lean -- {self.self_path()} lake build RoundUp")

    def test_one_file_goes_through_heavy_queue_kind_lean_too(self):
        self.build("lake", "env", "lean", "Proof.lean")
        self.assertEqual(self.calls()[0], f"heavy-queue run --kind lean -- {self.self_path()} lake env lean Proof.lean")

    def test_charon_and_run_go_through_heavy_queue_kind_lean(self):
        self.build("charon", "version")
        self.build("run", "python3", "mutants.py")
        self.assertEqual(
            self.calls()[0], f"heavy-queue run --kind lean -- {self.lean.resolve()}/.aeneas/charon version"
        )
        self.assertEqual(self.calls()[1], "heavy-queue run --kind lean -- python3 mutants.py")

    def test_lake_inside_a_lean_ticket_runs_as_it_is(self):
        self.assertEqual(self.build("lake", "build", env={"HEAVY_QUEUE_HELD": self.ticket()}).returncode, 0)
        self.assertEqual(self.calls()[0], "lake build")

    def test_lake_inside_an_exclusive_ticket_runs_as_it_is(self):
        held = self.ticket(exclusive=True, kind=None)
        self.assertEqual(self.build("lake", "build", env={"HEAVY_QUEUE_HELD": held}).returncode, 0)
        self.assertEqual(self.calls()[0], "lake build")

    def test_a_shared_ticket_does_not_count(self):
        self.build("lake", "build", env={"HEAVY_QUEUE_HELD": self.ticket(kind=None)})
        self.assertEqual(self.calls()[0], f"heavy-queue run --kind lean -- {self.self_path()} lake build")

    def test_an_apalache_ticket_does_not_count(self):
        self.build("lake", "build", env={"HEAVY_QUEUE_HELD": self.ticket(kind="apalache")})
        self.assertEqual(self.calls()[0], f"heavy-queue run --kind lean -- {self.self_path()} lake build")

    def test_a_ticket_not_started_does_not_count(self):
        self.build("lake", "build", env={"HEAVY_QUEUE_HELD": self.ticket(started=False)})
        self.assertTrue(self.calls()[0].startswith("heavy-queue run --kind lean --"))

    def test_a_named_ticket_that_does_not_exist_does_not_count(self):
        self.build("lake", "build", env={"HEAVY_QUEUE_HELD": str(self.root / "gone.ticket")})
        self.assertTrue(self.calls()[0].startswith("heavy-queue run --kind lean --"))

    def test_github_actions_runs_as_it_is(self):
        self.build("lake", "build", env={"GITHUB_ACTIONS": "true"})
        self.assertEqual(self.calls()[0], "lake build")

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

    def test_a_run_the_queue_refuses_leaves_the_checksum(self):
        (self.lean / "targets" / "TokenBucket.json").write_text("{}\n")
        self.fake("heavy-queue", RECORDER.format(name="heavy-queue", log=self.log) + "exit 2\n")
        self.assertEqual(self.build("lake", "build").returncode, 2)
        self.build("lake", "build", env={"GITHUB_ACTIONS": "true"})
        self.assertEqual(self.calls()[1:], ["lake -R env true", "lake build"])

    def test_there_is_no_single_file_exception(self):
        result = self.build("single-file", str(self.lean / "Proof.lean"))
        self.assertEqual(result.returncode, 2)
        self.assertEqual(self.calls(), [])

    def test_in_ticket(self):
        self.assertEqual(self.build("in-ticket").returncode, 1)
        self.assertEqual(self.build("in-ticket", env={"HEAVY_QUEUE_HELD": self.ticket(kind=None)}).returncode, 1)
        self.assertEqual(self.build("in-ticket", env={"HEAVY_QUEUE_HELD": self.ticket(kind="apalache")}).returncode, 1)
        self.assertEqual(self.build("in-ticket", env={"HEAVY_QUEUE_HELD": self.ticket()}).returncode, 0)
        held = self.ticket(exclusive=True, kind=None)
        self.assertEqual(self.build("in-ticket", env={"HEAVY_QUEUE_HELD": held}).returncode, 0)


class GuardMarkersTest(unittest.TestCase):
    """The two Lean guards let Lean run in the same tickets as build.sh's in_ticket.

    Lean is not run here; build.sh's behaviour is tested above, and these tests hold the guards to
    the markers it accepts: a ticket of `run --kind lean` or of `run --exclusive`."""

    MARKERS = {'"kind": "lean"', '"exclusive": true'}

    def lean_markers(self, name):
        text = (SCRIPTS.parent / name).read_text()
        found = set(re.findall(r'"(\\"[a-z]+\\": [a-z\\"]+)"', text))
        return {marker.replace('\\"', '"') for marker in found}

    def test_build_sh_accepts_the_lean_and_the_exclusive_ticket(self):
        text = (SCRIPTS / "build.sh").read_text()
        self.assertEqual(set(re.findall(r"""grep -q '([^']+)'""", text)), self.MARKERS)

    def test_the_initializer_accepts_the_same_tickets(self):
        self.assertEqual(self.lean_markers("HeavyQueueGuard.lean"), self.MARKERS)

    def test_the_lakefile_accepts_the_same_tickets(self):
        self.assertEqual(self.lean_markers("lakefile.lean"), self.MARKERS)


class GuardImportsTest(unittest.TestCase):
    def test_required_import(self):
        self.assertEqual(
            check_guard_imports.required_import("module\npublic import Aeneas\n"), "public meta import HeavyQueueGuard"
        )
        self.assertEqual(check_guard_imports.required_import("import Aeneas\n"), "import HeavyQueueGuard")
        self.assertIsNone(check_guard_imports.required_import(check_guard_imports.GENERATED + "\nmodule\n"))

    def check(self, text):
        with tempfile.TemporaryDirectory() as directory:
            path = Path(directory) / "Proofs.lean"
            path.write_text(text)
            return check_guard_imports.missing(path)

    def test_a_public_import_of_the_guard_is_not_enough_in_a_module(self):
        self.assertEqual(self.check("module\npublic import HeavyQueueGuard\n"), "public meta import HeavyQueueGuard")

    def test_comments_are_not_code(self):
        self.assertIsNone(self.check("import HeavyQueueGuard -- guard\n"))
        self.assertIsNone(self.check("module -- x\npublic meta import HeavyQueueGuard -- x\n"))
        self.assertEqual(self.check("/- import HeavyQueueGuard -/\nimport Aeneas\n"), "import HeavyQueueGuard")
        self.assertEqual(self.check("/-\nmodule\n-/\nimport Aeneas\n"), "import HeavyQueueGuard")
        self.assertIsNone(self.check("/- a /- b -/ c -/\nimport HeavyQueueGuard\n"))
        self.assertEqual(self.check("/- a /- b -/\nimport HeavyQueueGuard\n-/\n"), "import HeavyQueueGuard")

    def test_every_hand_written_file_imports_the_guard(self):
        self.assertEqual(check_guard_imports.main(), 0)


if __name__ == "__main__":
    unittest.main()
