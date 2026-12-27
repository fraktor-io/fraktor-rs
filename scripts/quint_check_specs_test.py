#!/usr/bin/env python3
# SPDX-License-Identifier: Apache-2.0
"""Exercise the Quint check script with a deterministic stand-in for Quint."""

import fcntl
import json
import os
import re
import resource
import signal
import stat
import subprocess
import sys
import tempfile
import time
import unittest
from pathlib import Path

SCRIPT = Path(__file__).with_name("quint-check-specs.sh").resolve()
REPOSITORY = SCRIPT.parent.parent
PROOF_PART = "Proof part module {}: run-free per proof_part_of; skipping quint test."
RUN_OPTIONS = ["--invariant=invariant", "--max-steps=20", "--max-samples=10000", "--verbosity=2", "--n-threads=1"]
SAMPLES = re.compile(r"--max-samples=([1-9][0-9]*)")
PHASES = ("typecheck", "test", "run")
SECONDS_LINE = re.compile(r"quint check \(10000 samples\) took ([0-9]+)s")
PHASE_LINE = re.compile(r"quint check phases:(?: [a-z]+=[0-9]+ms)+")
PHASE = re.compile(r" ([a-z]+)=([0-9]+)ms")
# More than a second, which is the least a bash without EPOCHREALTIME can time.
SLOW_SECONDS = 1.1
# For the control whose laps never restart the clock. Its phases count this sleep three times and
# its check once. The two extra sleeps have to cover the rounding to whole seconds and any stall
# between the start of the check and its first lap, which adds to the total but to no lap.
LONG_SECONDS = 3
MODEL = """module shared {
  var value: int
  action init = value' = 0
  action step = value' = value + 1
  val invariant = value >= 0
  run initialTest = init.expect(value == 0)
}
"""
LOG_LIMIT = 64 * 1024
MUTANTS = {
    "type error": MODEL.replace("value' = 0", "value' = true"),
    "broken invariant": MODEL.replace("value >= 0", "value == 0"),
    "bad name": MODEL.replace("initialTest", "initial"),
    "no step": MODEL.replace("value' = value + 1", "all { false, value' = value }"),
}


def fake_quint(command, *args):
    *options, spec = args
    marker = Path(spec).read_text().splitlines()[0]
    if command == "test" and marker == "module evaluator { run readyTest = true }":
        return 0
    # uutils tee splice(2)s into a non-append file at a stale offset, over a line quint wrote.
    if stat.S_ISREG(os.fstat(2).st_mode) and not fcntl.fcntl(2, fcntl.F_GETFL) & os.O_APPEND:
        sys.exit("the log that quint's stderr shares with its stdout is not opened for append")
    mode = marker.removeprefix("// ")
    print(f"stdout {command} {spec}", flush=True)
    # Node writes to a pipe without blocking, and quint's process.exit drops what the pipe has not taken yet.
    if stat.S_ISFIFO(os.fstat(1).st_mode):
        sys.stdout = open(os.devnull, "w")
    print(f"stderr {command} {spec}", file=sys.stderr, flush=True)
    time.sleep({f"slow {command}": SLOW_SECONDS, f"long {command}": LONG_SECONDS}.get(mode, 0))
    if command == "typecheck":
        if mode == "barrier":
            Path(f"{Path(spec).parent.parent.name}.ready").touch()
            deadline = time.monotonic() + 10
            while len(list(Path.cwd().glob("*.ready"))) < 4:
                if time.monotonic() >= deadline:
                    sys.exit("four typechecks did not overlap")
                time.sleep(0.01)
        if mode == "wait for signal":
            signal.signal(signal.SIGTERM, finish_on_term)
            Path("ready").write_text(str(os.getpid()))
            signal.pause()
        if mode == "type error":
            sys.stderr.write("type error without a trailing newline")
            return 1
        return 0
    if command == "parse":
        name = "example" if mode == "bad name" else "exampleTest"
        if mode.startswith("multi:"):
            mod_names = mode.removeprefix("multi:").split(",")
            modules = [{"name": m, "declarations": [{"qualifier": "run", "name": name}]} for m in mod_names]
        elif mode.startswith("declarations:"):
            modules = [{"name": Path(spec).stem, "declarations": json.loads(mode.removeprefix("declarations:"))}]
        elif mode.startswith("induction:"):
            sim_mod, ind_mod = mode.removeprefix("induction:").split(",", 1)
            modules = [
                {"name": sim_mod, "declarations": [{"qualifier": "run", "name": name}]},
                {"name": ind_mod, "declarations": []},
            ]
        else:
            modules = [{"name": Path(spec).stem, "declarations": [{"qualifier": "run", "name": name}]}]
        # A second parse writing the same path is a collision even if it wins the race.
        with Path(options[0].removeprefix("--out=")).open("x") as ir:
            json.dump({"modules": modules}, ir)
        return 0
    if command == "test":
        if mode.startswith("multi:"):
            main_opts = [o for o in options if o.startswith("--main=")]
            if not main_opts:
                sys.exit("multi-module spec requires --main on quint test")
            print(f"test {main_opts[0]}", flush=True)
        elif mode.startswith("induction:"):
            main_opts = [o for o in options if o.startswith("--main=")]
            if main_opts:
                print(f"test {main_opts[0]}", flush=True)
        print("  1 passing")
        return 0
    samples = next((SAMPLES.fullmatch(o) for o in options if SAMPLES.fullmatch(o)), None)
    main_opts = [o for o in options if o.startswith("--main=")]
    filtered_run_opts = [o for o in options if o != (samples.group(0) if samples else None) and not o.startswith("--main=")]
    if (
        command == "run"
        and samples
        and filtered_run_opts == [o for o in RUN_OPTIONS if not SAMPLES.fullmatch(o)]
    ):
        if mode.startswith("multi:"):
            if not main_opts:
                sys.exit("multi-module spec requires --main on quint run")
            print(f"run {main_opts[0]}", flush=True)
        elif mode.startswith("induction:") and main_opts:
            print(f"run {main_opts[0]}", flush=True)
        print(f"samples {samples.group(1)}")
        if mode == "broken invariant":
            sys.exit("Invariant violated")
        if mode == "full log":
            # Only quint may grow the log past the limit, so the copy of its stdout is what fails.
            resource.setrlimit(resource.RLIMIT_FSIZE, (resource.RLIM_INFINITY, resource.RLIM_INFINITY))
            sys.stderr.write("x" * (2 * LOG_LIMIT))
        if mode == "truncated":
            print("[State 17]\n{\n  mode: 0,\n}", end="")
            return 0
        print(f"Trace length statistics: max={1 if mode == 'no step' else 21}, min=21")
        return 0
    sys.exit(f"unexpected Quint invocation: {command} {options}")


def shard_coverage(checked: list[list[str]], specs: list[str]) -> tuple[list[str], list[str]]:
    """The specs no shard checked, and the specs more than one shard checked (#2541)."""
    counts = {spec: 0 for spec in specs}
    for shard in checked:
        for spec in shard:
            counts[spec] = counts.get(spec, 0) + 1
    return sorted(s for s, n in counts.items() if n == 0), sorted(s for s, n in counts.items() if n > 1)


def simulation_gaps(simulated: list[dict[str, int]], specs: list[str]) -> list[str]:
    """The specs not simulated with 10000 samples by exactly one shard."""
    return sorted(
        spec
        for spec in specs
        if [counts[spec] for counts in simulated if spec in counts] != [10000]
    )


def phase_times(lines: list[str]) -> list[tuple[str, int]]:
    """The phases a spec's group lists after the seconds of its check, with the milliseconds of each."""
    if len(lines) < 2 or not SECONDS_LINE.fullmatch(lines[0]) or not PHASE_LINE.fullmatch(lines[1]):
        return []
    return [(name, int(ms)) for name, ms in PHASE.findall(lines[1])]


def phase_gaps(lines: list[str], slow: str = "") -> list[str]:
    """How the group of a spec that passed departs from timing its three phases.

    The line after the seconds of the check lists typecheck, test and run, in
    that order. Together they fit in those seconds, and `slow`, if named, took a second.
    """
    times = phase_times(lines)
    if not times:
        return ["no phase line after the seconds line"]
    if tuple(name for name, _ in times) != PHASES:
        return ["phases " + " ".join(name for name, _ in times)]
    gaps = []
    if sum(ms for _, ms in times) >= (int(SECONDS_LINE.fullmatch(lines[0]).group(1)) + 1) * 1000:
        gaps.append("phases outlast the check")
    if slow and dict(times)[slow] < 1000:
        gaps.append(f"{slow} under a second")
    return gaps


def full_log():
    # Writes past the limit fail with EFBIG, as on a full disk, instead of killing the writer.
    signal.signal(signal.SIGXFSZ, signal.SIG_IGN)
    resource.setrlimit(resource.RLIMIT_FSIZE, (LOG_LIMIT, resource.RLIM_INFINITY))


def finish_on_term(_signum, _frame):
    Path("terminated").touch()
    sys.exit(143)


class QuintCheckSpecsTest(unittest.TestCase):
    def setUp(self):
        temp = tempfile.TemporaryDirectory()
        self.addCleanup(temp.cleanup)
        self.root = Path(temp.name)
        self.scratch = self.root / "tmp"
        self.scratch.mkdir()
        quint = self.root / "node_modules" / ".bin" / "quint"
        quint.parent.mkdir(parents=True)
        quint.write_text(f"#!{sys.executable}\n" + Path(__file__).read_text())
        quint.chmod(0o755)
        nproc = quint.with_name("nproc")
        nproc.write_text("#!/bin/sh\necho 8\n")
        nproc.chmod(0o755)
        self.env = {
            **os.environ,
            "PATH": f"{quint.parent}{os.pathsep}{os.environ['PATH']}",
            "TMPDIR": str(self.scratch),
        }
        self.workspace_members: list[str] = []

    def add_crate(self, rel_dir, pkg_name=None, register=True):
        pkg = pkg_name or rel_dir.replace("/", "-")
        crate_root = self.root / rel_dir
        (crate_root / "src").mkdir(parents=True, exist_ok=True)
        (crate_root / "Cargo.toml").write_text(
            f'[package]\nname = "{pkg}"\nversion = "0.1.0"\nedition = "2021"\n'
        )
        (crate_root / "src" / "lib.rs").write_text("")
        if register and rel_dir not in self.workspace_members:
            self.workspace_members.append(rel_dir)
        members = ", ".join(f'"{m}"' for m in sorted(self.workspace_members))
        (self.root / "Cargo.toml").write_text(f'[workspace]\nmembers = [{members}]\nresolver = "2"\n')

    def spec(self, crate, mode="ok", name="shared", padding=0):
        rel_dir = f"crates/{crate}"
        self.add_crate(rel_dir)
        path = Path(rel_dir, "specs", f"{name}.qnt")
        fixture = self.root / path
        fixture.parent.mkdir(parents=True, exist_ok=True)
        fixture.write_text(f"// {mode}\n{MUTANTS.get(mode, MODEL)}" + "// pad\n" * padding)
        return str(path)

    def check(self, *specs, jobs="4", preexec_fn=None, script=SCRIPT, **env):
        result = subprocess.run(
            ["bash", str(script), *specs],
            cwd=self.root,
            capture_output=True,
            text=True,
            timeout=45,
            env={**self.env, "QUINT_CHECK_JOBS": jobs, **env},
            preexec_fn=preexec_fn,
        )
        self.assertEqual(list(self.scratch.iterdir()), [])
        return result

    def groups(self, output):
        groups = {}
        current = None
        for line in output.splitlines():
            if line.startswith("::group::"):
                self.assertIsNone(current, line)
                current = line.removeprefix("::group::")
                self.assertNotIn(current, groups)
                groups[current] = []
            elif line == "::endgroup::":
                self.assertIsNotNone(current)
                current = None
            elif current is not None:
                groups[current].append(line)
            else:
                self.assertTrue(line.startswith(("::error file=", "::notice::Shard ")), line)
        self.assertIsNone(current)
        return groups

    def test_four_same_basename_specs_run_concurrently_with_separate_logs(self):
        specs = [self.spec(f"crate-{i}", "barrier") for i in range(4)]
        result = self.check()
        self.assertEqual(result.returncode, 0, result.stdout + result.stderr)
        self.assertEqual(result.stderr, "")
        groups = self.groups(result.stdout)
        self.assertEqual(list(groups), specs)
        for spec in specs:
            messages = [line for line in groups[spec] if line.startswith(("stdout ", "stderr "))]
            self.assertCountEqual(
                messages,
                [
                    f"stdout typecheck {spec}",
                    f"stderr typecheck {spec}",
                    f"stderr parse {spec}",
                    f"stdout test {spec}",
                    f"stderr test {spec}",
                    f"stdout run {spec}",
                    f"stderr run {spec}",
                ],
            )

    def test_every_failure_is_reported_and_the_remaining_spec_finishes(self):
        failures = [
            self.spec("a", "type error", "bad_type"),
            self.spec("b", "broken invariant", "bad_invariant"),
            self.spec("c", "bad name", "bad_run"),
            self.spec("d", "no step", "disabled_step"),
            self.spec("e", "truncated", "truncated_run"),
        ]
        good = self.spec("z")
        result = self.check()
        self.assertEqual(result.returncode, 1, result.stdout)
        self.assertEqual(result.stderr, "")
        groups = self.groups(result.stdout)
        self.assertEqual(list(groups), [*failures, good])
        self.assertIn("type error without a trailing newline", groups[failures[0]])
        self.assertIn("Invariant violated", groups[failures[1]])
        self.assertTrue(any("names do not end in Test" in line for line in groups[failures[2]]))
        self.assertTrue(any("no trace took a step" in line for line in groups[failures[3]]))
        self.assertTrue(
            groups[failures[4]][-2].endswith(
                f"}}::error file={failures[4]}::quint run printed no trace length statistics"
            ),
            groups[failures[4]],
        )
        self.assertIn("Trace length statistics: max=21, min=21", groups[good])
        # A spec lists the phases it finished: none when the typecheck phase fails, no run when the run does.
        self.assertEqual(
            [[name for name, _ in phase_times(groups[spec])] for spec in failures],
            [[], ["typecheck", "test"], [], ["typecheck", "test"], ["typecheck", "test"]],
        )
        self.assertEqual(phase_gaps(groups[good]), [])
        self.assertEqual(
            result.stdout.split("::endgroup::\n")[-1].splitlines(),
            [f"::error file={spec}::quint check failed (see the group for {spec} above)" for spec in failures],
        )

    def test_a_spec_reports_the_time_of_each_phase(self):
        # Each spec has one slow quint command. The parse of the run names belongs to the typecheck phase.
        phase_of = {"typecheck": "typecheck", "parse": "typecheck", "test": "test", "run": "run"}
        specs = {self.spec(f"slow-{command}", f"slow {command}"): phase for command, phase in phase_of.items()}
        result = self.check()
        self.assertEqual(result.returncode, 0, result.stdout + result.stderr)
        groups = self.groups(result.stdout)
        for spec, phase in specs.items():
            with self.subTest(spec=spec):
                self.assertEqual(phase_gaps(groups[spec], slow=phase), [], groups[spec][:2])

    def test_a_script_that_hides_drops_or_accumulates_a_phase_is_caught(self):
        # Negative controls: copies of the script that print no phase line, skip the lap of the
        # test phase, or never restart the clock, so that each lap also counts the phases before it.
        source = SCRIPT.read_text()
        phase_line = """  [ -s "$dir/phases" ] && printf 'quint check phases:%s\\n' "$(cat "$dir/phases")"\n"""
        broken = {
            "hides": (phase_line, "", "ok", ["no phase line after the seconds line"]),
            "drops": ('  lap "$dir" test\n', "", "ok", ["phases typecheck run"]),
            "accumulates": ("  lap_at=$now\n", "", "long typecheck", ["phases outlast the check"]),
        }
        for mistake, (old, new, mode, gaps) in broken.items():
            with self.subTest(mistake=mistake):
                self.assertEqual(source.count(old), 1)
                spec = self.spec(mistake, mode)
                copy = self.root / f"{mistake}.sh"
                copy.write_text(source.replace(old, new))
                result = self.check(script=copy)
                self.assertEqual(result.returncode, 0, result.stdout + result.stderr)
                self.assertEqual(phase_gaps(self.groups(result.stdout)[spec]), gaps)

    def test_a_log_that_cannot_take_the_copy_of_quint_output_fails_the_spec(self):
        spec = self.spec("a", "full log")
        result = self.check(preexec_fn=full_log)
        self.assertEqual(result.returncode, 1, result.stdout[-2000:] + result.stderr)
        groups = self.groups(result.stdout)
        self.assertNotIn(f"stdout run {spec}", groups[spec])
        self.assertEqual(
            result.stdout.split("::endgroup::\n")[-1].splitlines(),
            [f"::error file={spec}::quint check failed (see the group for {spec} above)"],
        )

    def test_term_stops_the_running_check_and_removes_its_work_directory(self):
        self.spec("a", "wait for signal")
        with subprocess.Popen(["bash", str(SCRIPT)], cwd=self.root, env=self.env) as script:
            worker = self.root / "ready"
            try:
                self.wait_for(worker)
                script.terminate()
                self.assertEqual(script.wait(timeout=10), 143)
                self.wait_for(self.root / "terminated")
                self.assertEqual(list(self.scratch.iterdir()), [])
            finally:
                if script.poll() is None:
                    script.kill()
                if worker.is_file() and not (self.root / "terminated").exists():
                    try:
                        os.kill(int(worker.read_text()), signal.SIGKILL)
                    except ProcessLookupError:
                        pass

    def shard_runs(self, shards, script=SCRIPT, failed=None):
        """Per shard of `shards`: the specs it typechecked, and the samples it simulated of each spec.

        Each run must pass, unless `failed` is a list, which then collects the failed shards.
        """
        typechecked, simulated = [], []
        for shard in range(1, shards + 1):
            result = self.check(script=script, QUINT_SHARD=str(shard), QUINT_SHARDS=str(shards))
            if failed is not None and result.returncode != 0:
                failed.append(shard)
            else:
                self.assertEqual(result.returncode, 0, result.stdout + result.stderr)
            groups = self.groups(result.stdout)
            typechecked.append([spec for spec, lines in groups.items() if f"stdout typecheck {spec}" in lines])
            simulated.append(
                {
                    spec: sum(int(line.split()[1]) for line in lines if line.startswith("samples "))
                    for spec, lines in groups.items()
                }
            )
        return typechecked, simulated

    def checked_by_shards(self, shards, script=SCRIPT):
        return self.shard_runs(shards, script)[0]

    def ranked_specs(self, count):
        """`count` specs of distinct sizes, returned largest first."""
        return [self.spec(f"crate-{i}", padding=10 * (count - i)) for i in range(count)]

    def test_the_shards_check_every_spec_once(self):
        specs = self.ranked_specs(7)
        whole = self.check()
        self.assertEqual(whole.returncode, 0, whole.stdout + whole.stderr)
        self.assertEqual(sorted(self.groups(whole.stdout)), sorted(specs))
        for shards in (1, 2, 3, 4):
            with self.subTest(shards=shards):
                checked, simulated = self.shard_runs(shards)
                self.assertEqual(shard_coverage(checked, specs), ([], []))
                self.assertTrue(all(checked), checked)
                self.assertEqual(simulation_gaps(simulated, specs), [])
                for shard_checked, shard_simulated in zip(checked, simulated, strict=True):
                    self.assertEqual(sorted(shard_simulated), sorted(shard_checked))

    def test_the_largest_specs_go_to_different_shards(self):
        specs = self.ranked_specs(5)
        first, second = self.checked_by_shards(2)
        self.assertEqual(first, sorted([specs[0], specs[2], specs[4]]))
        self.assertEqual(second, sorted([specs[1], specs[3]]))

    def test_a_shard_that_drops_or_repeats_a_spec_is_caught(self):
        # Negative controls: copies of the script whose shards drop the largest spec, or all take it.
        specs = self.ranked_specs(4)
        source = SCRIPT.read_text()
        condition = "if [ $((rank % shards)) -eq $((shard - 1)) ]; then"
        self.assertEqual(source.count(condition), 1)
        broken = {
            "drops": condition.replace("; then", " && [ $rank -ne 0 ]; then"),
            "repeats": condition.replace("; then", " || [ $rank -eq 0 ]; then"),
        }
        for mistake, replacement in broken.items():
            with self.subTest(mistake=mistake):
                copy = self.root / f"{mistake}.sh"
                copy.write_text(source.replace(condition, replacement))
                missing, repeated = shard_coverage(self.checked_by_shards(2, script=copy), specs)
                self.assertEqual((missing, repeated), ([specs[0]], []) if mistake == "drops" else ([], [specs[0]]))

    def test_a_shard_that_changes_or_duplicates_samples_is_caught(self):
        specs = self.ranked_specs(4)
        source = SCRIPT.read_text()
        allocation = "samples=10000"
        broken = {
            "short": (allocation, "samples=9999"),
            "over": (allocation, "samples=10001"),
        }
        for mistake, (old, new) in broken.items():
            with self.subTest(mistake=mistake):
                self.assertEqual(source.count(old), 1)
                copy = self.root / f"{mistake}.sh"
                copy.write_text(source.replace(old, new))
                _, simulated = self.shard_runs(4, script=copy)
                self.assertEqual(simulation_gaps(simulated, specs), sorted(specs))

    def test_a_shard_outside_the_count_or_a_lone_setting_fails(self):
        self.spec("a")
        for env in (
            {"QUINT_SHARD": "3", "QUINT_SHARDS": "2"},
            {"QUINT_SHARD": "0", "QUINT_SHARDS": "2"},
            {"QUINT_SHARD": "1"},
            {"QUINT_SHARDS": "2"},
            {"QUINT_SHARD": "x", "QUINT_SHARDS": "2"},
        ):
            with self.subTest(env=env):
                result = self.check(**env)
                self.assertEqual(result.returncode, 1, result.stdout)
                self.assertIn("QUINT_SHARD and QUINT_SHARDS must be set together", result.stdout)

    def test_a_shard_without_a_spec_fails(self):
        self.spec("a")
        result = self.check(QUINT_SHARD="2", QUINT_SHARDS="2")
        self.assertEqual(result.returncode, 1, result.stdout)
        self.assertIn("Shard 2 of 2 has no spec", result.stdout)

    def test_grouped_layout_discovers_all_specs(self):
        specs = sorted([
            self.spec("actor/kernel", name="actor"),
            self.spec("stream/kernel", name="stream"),
        ])
        result = self.check()
        self.assertEqual(result.returncode, 0, result.stdout + result.stderr)
        self.assertEqual(sorted(self.groups(result.stdout)), specs)

    def test_hidden_crate_zero_crates_and_zero_specs_fail(self):
        # Hidden (unregistered) crate under crates/
        self.spec("actor/kernel", name="actor")
        self.add_crate("crates/actor/rogue", pkg_name="fraktor-actor-rogue", register=False)
        hidden = self.check()
        self.assertEqual(hidden.returncode, 1, hidden.stdout)
        self.assertIn("crates/actor/rogue/Cargo.toml", hidden.stdout)

        # Zero specs across registered crates
        for spec_file in self.root.rglob("*.qnt"):
            spec_file.unlink()
        (self.root / "crates" / "actor" / "rogue" / "Cargo.toml").unlink()
        no_specs = self.check()
        self.assertEqual(no_specs.returncode, 1, no_specs.stdout)
        self.assertIn("No Quint spec found", no_specs.stdout)

        # Zero crates under crates/
        self.workspace_members = []
        self.add_crate("examples", pkg_name="demo-examples", register=True)
        no_crates = self.check()
        self.assertEqual(no_crates.returncode, 1, no_crates.stdout)
        self.assertIn("No workspace crate found under crates/", no_crates.stdout)

    def test_hidden_dotdir_symlink_and_symlink_loop_handling(self):
        self.spec("actor/kernel", name="actor")
        # target/Cargo.toml is pruned and ignored.
        target_manifest = self.root / "crates" / "actor" / "kernel" / "target" / "Cargo.toml"
        target_manifest.parent.mkdir(parents=True, exist_ok=True)
        target_manifest.write_text('[package]\nname = "ignored-target"\nversion = "0.1.0"\n')
        ok = self.check()
        self.assertEqual(ok.returncode, 0, ok.stdout + ok.stderr)

        # Dot-prefixed directory under crates/ is scanned (not skipped).
        self.add_crate("crates/.hidden", pkg_name="fraktor-hidden", register=False)
        hidden = self.check()
        self.assertEqual(hidden.returncode, 1, hidden.stdout)
        self.assertIn("crates/.hidden/Cargo.toml", hidden.stdout)
        (self.root / "crates" / ".hidden" / "Cargo.toml").unlink()

        # Symlinked directory under crates/ is followed.
        external = self.root / "external-crate"
        external.mkdir()
        (external / "Cargo.toml").write_text('[package]\nname = "ext"\nversion = "0.1.0"\n')
        link = self.root / "crates" / "actor" / "linked"
        link.symlink_to(external)
        linked = self.check()
        self.assertEqual(linked.returncode, 1, linked.stdout)
        self.assertIn("crates/actor/linked/Cargo.toml", linked.stdout)
        link.unlink()

        # Symlink loop under crates/ fails closed instead of silently succeeding.
        loop_link = self.root / "crates" / "actor" / "loop"
        loop_link.symlink_to("..")
        looped = self.check()
        self.assertEqual(looped.returncode, 1, looped.stdout + looped.stderr)
        self.assertIn("Failed to scan crates/ for Cargo.toml manifests", looped.stdout)

    def test_discovers_nested_spec_kind_subdirectories_and_skips_hidden(self):
        self.add_crate("crates/demo", pkg_name="fraktor-demo")
        nested_dir = self.root / "crates" / "demo" / "specs" / "interface"
        nested_dir.mkdir(parents=True, exist_ok=True)
        (nested_dir / "nested_contract.qnt").write_text("// ok\n", encoding="utf-8")
        hidden_dir = self.root / "crates" / "demo" / "specs" / ".hidden"
        hidden_dir.mkdir(parents=True, exist_ok=True)
        (hidden_dir / "ignored.qnt").write_text("// type error\n", encoding="utf-8")
        result = self.check()
        self.assertEqual(result.returncode, 0, result.stdout + result.stderr)
        self.assertIn("crates/demo/specs/interface/nested_contract.qnt", result.stdout)
        self.assertNotIn("ignored.qnt", result.stdout)

    def test_renamed_multi_module_spec_resolves_main_and_rejects_ambiguous(self):
        self.add_crate("crates/demo", pkg_name="fraktor-demo")
        iface = self.root / "crates" / "demo" / "specs" / "interface"
        iface.mkdir(parents=True, exist_ok=True)

        # 1. Suffix-stripped match (`foo_contract.qnt` -> module `foo` alongside imported `shared`).
        (iface / "foo_contract.qnt").write_text("// multi:shared,foo\n", encoding="utf-8")
        ok_suffix = self.check()
        self.assertEqual(ok_suffix.returncode, 0, ok_suffix.stdout + ok_suffix.stderr)
        self.assertIn("test --main=foo", ok_suffix.stdout)
        self.assertIn("run --main=foo", ok_suffix.stdout)

        # 2. Registered `quint-verify/<stem>.json` `main` match (`custom_contract.qnt` -> `bar_main`).
        (iface / "custom_contract.qnt").write_text("// multi:shared,bar_main\n", encoding="utf-8")
        reg_dir = self.root / "quint-verify"
        reg_dir.mkdir(parents=True, exist_ok=True)
        (reg_dir / "custom_contract.json").write_text(
            json.dumps({"spec": "crates/demo/specs/interface/custom_contract.qnt", "main": "bar_main"}),
            encoding="utf-8",
        )
        ok_reg = self.check()
        self.assertEqual(ok_reg.returncode, 0, ok_reg.stdout + ok_reg.stderr)
        self.assertIn("test --main=bar_main", ok_reg.stdout)
        self.assertIn("run --main=bar_main", ok_reg.stdout)

        # 3. Negative control: ambiguous renamed multi-module spec with no matching registration fails.
        (iface / "ambiguous_contract.qnt").write_text("// multi:shared,unrelated_mod\n", encoding="utf-8")
        bad = self.check()
        self.assertEqual(bad.returncode, 1, bad.stdout + bad.stderr)
        self.assertIn("cannot tell the main module", bad.stdout)

    def test_a_rules_module_with_a_sum_type_is_only_typechecked(self):
        """The shape that `quint parse` 0.35.0 gives a module of types and pure definitions."""
        labels = [{"fieldName": "Running"}, {"fieldName": "Stopped"}]
        state = {"kind": "typedef", "name": "PoolState", "type": {"kind": "sum", "fields": {"fields": labels}}}
        alias = {"kind": "typedef", "name": "Count", "type": {"kind": "int"}}
        opaque = {"kind": "typedef", "name": "Opaque"}

        def variant(label):
            return {"kind": "app", "opcode": "variant", "args": [{"kind": "str", "value": label}, {"kind": "app"}]}

        running = {"kind": "def", "name": "Running", "qualifier": "val", "expr": variant("Running")}
        stopped = {"kind": "lambda", "qualifier": "def", "expr": variant("Stopped")}
        rules = [
            state,
            alias,
            opaque,
            running,
            {"kind": "def", "name": "Stopped", "qualifier": "def", "expr": stopped},
            {"kind": "def", "name": "accepts", "qualifier": "puredef", "expr": {"kind": "lambda"}},
        ]
        pure = self.spec("pure", "declarations:" + json.dumps(rules), name="pure_rules")
        impure = {
            "a variable": {"kind": "var", "name": "now"},
            "a value that is no constructor": {"kind": "def", "name": "now", "qualifier": "val", "expr": variant("Running")},
            "another variant under the name of a label": {**running, "expr": variant("Stopped")},
            "a value under the name of a label": {**running, "expr": {"kind": "name", "name": "now"}},
            "an action": {"kind": "def", "name": "step", "qualifier": "action", "expr": {"kind": "bool"}},
        }
        others = {
            self.spec(f"impure{i}", "declarations:" + json.dumps([state, extra]), name=f"rules{i}"): what
            for i, (what, extra) in enumerate(impure.items())
        }
        result = self.check()
        groups = self.groups(result.stdout)
        self.assertEqual(result.returncode, 1, result.stdout + result.stderr)
        self.assertIn(
            "Pure library module pure_rules: typechecked only (exercised by importing specs).", groups[pure]
        )
        for spec, what in others.items():
            with self.subTest(what):
                self.assertIn("defines no run; every spec needs at least one", "\n".join(groups[spec]))

    def test_filename_matching_module_takes_precedence_over_induction_registration(self):
        self.add_crate("crates/demo", pkg_name="fraktor-demo")
        specs_dir = self.root / "crates" / "demo" / "specs"
        specs_dir.mkdir(parents=True, exist_ok=True)
        reg_dir = self.root / "quint-verify"
        reg_dir.mkdir(parents=True, exist_ok=True)

        # Flat spec whose Apalache registration points at a run-less induction module:
        # filename-matching `system_message_list` must win over `system_message_list_induction`.
        (specs_dir / "system_message_list.qnt").write_text(
            "// induction:system_message_list,system_message_list_induction\n", encoding="utf-8"
        )
        (reg_dir / "system_message_list.json").write_text(
            json.dumps({
                "spec": "crates/demo/specs/system_message_list.qnt",
                "main": "system_message_list_induction",
            }),
            encoding="utf-8",
        )
        ok_flat = self.check()
        self.assertEqual(ok_flat.returncode, 0, ok_flat.stdout + ok_flat.stderr)
        self.assertNotIn("--main=system_message_list_induction", ok_flat.stdout)

        # Suffix-renamed spec with the same induction registration:
        # suffix-stripped `system_message_list` must also win over `system_message_list_induction`.
        (specs_dir / "system_message_list.qnt").unlink()
        (reg_dir / "system_message_list.json").unlink()
        impl_dir = specs_dir / "impl"
        impl_dir.mkdir(parents=True, exist_ok=True)
        (impl_dir / "system_message_list_impl.qnt").write_text(
            "// induction:system_message_list,system_message_list_induction\n", encoding="utf-8"
        )
        (reg_dir / "system_message_list_impl.json").write_text(
            json.dumps({
                "spec": "crates/demo/specs/impl/system_message_list_impl.qnt",
                "main": "system_message_list_induction",
            }),
            encoding="utf-8",
        )
        ok_renamed = self.check()
        self.assertEqual(ok_renamed.returncode, 0, ok_renamed.stdout + ok_renamed.stderr)
        self.assertIn("test --main=system_message_list", ok_renamed.stdout)
        self.assertIn("run --main=system_message_list", ok_renamed.stdout)
        self.assertNotIn("--main=system_message_list_induction", ok_renamed.stdout)

    def build_xtask(self):
        """Builds what the script asks for the verdict on a proof part, outside the time limit of `check`."""
        command = ["cargo", "build", "--quiet", "--locked", "--manifest-path", "tools/xtask/Cargo.toml", "-p", "xtask"]
        built = subprocess.run(command, cwd=REPOSITORY, capture_output=True, text=True, check=False)
        self.assertEqual(built.returncode, 0, built.stderr)

    def impl_spec(self, name, body="", mode=None, **registration):
        """An `impl` spec without a `run` as quint parses it, unless `mode` says otherwise, and its registration."""
        action = {"kind": "def", "name": "step", "qualifier": "action", "expr": {"kind": "bool"}}
        path = f"crates/demo/specs/impl/{name}.qnt"
        text = f"// {mode or 'declarations:' + json.dumps([action])}\n// spec-kind: impl\nmodule {name} {{\n{body}}}\n"
        (self.root / path).parent.mkdir(parents=True, exist_ok=True)
        (self.root / path).write_text(text, encoding="utf-8")
        if registration:
            entry = self.root / "quint-verify" / f"{name}.json"
            entry.parent.mkdir(exist_ok=True)
            entry.write_text(json.dumps({"spec": path, "main": name, "max_steps": 1, **registration}), encoding="utf-8")
        return path

    def test_only_an_eligible_proof_part_may_have_no_run(self):
        self.build_xtask()
        self.add_crate("crates/demo", pkg_name="fraktor-demo")
        state = "  var x: int\n"
        import_parent = '  import parent_impl as model from "./parent_impl"\n'
        parent = self.impl_spec("parent_impl", state, mode="ok", max_steps=5)
        part = self.impl_spec("part_impl", import_parent, proof_part_of=parent, full_max_steps=1)
        ok = self.check()
        self.assertEqual(ok.returncode, 0, ok.stdout + ok.stderr)
        groups = self.groups(ok.stdout)
        self.assertIn(PROOF_PART.format("part_impl"), groups[part])
        self.assertNotIn(f"stdout test {part}", groups[part])
        self.assertIn(f"stdout run {part}", groups[part])
        self.assertEqual([name for name, _ in phase_times(groups[part])], ["typecheck", "run"])
        self.assertIn(f"stdout test {parent}", groups[parent])

        # No verdict is no exemption.
        no_verdict = self.check(part, CARGO="false")
        self.assertEqual(no_verdict.returncode, 1, no_verdict.stdout + no_verdict.stderr)
        self.assertIn("no valid proof part: ", no_verdict.stdout)

        null_parent = self.impl_spec("null_parent_impl", state, mode="ok", proof_part_of=None)
        foreign = self.impl_spec("foreign_impl", state, mode="ok")
        gone = "crates/demo/specs/impl/gone_impl.qnt"
        import_foreign = '  import foreign_impl as other from "./foreign_impl"\n'
        import_null_parent = '  import null_parent_impl as model from "./null_parent_impl"\n'
        only_the_parent = "and only its parent may have a `var` or a `run`"
        rejected = {
            self.impl_spec("of_null_parent_impl", import_null_parent, proof_part_of=null_parent): (
                f"its parent `{null_parent}` is a proof part itself"
            ),
            self.impl_spec("no_import_impl", proof_part_of=parent): f"it does not import its parent `{parent}`",
            self.impl_spec("own_state_impl", import_parent + "  var own: int\n", proof_part_of=parent): (
                f"it declares `var own`, {only_the_parent}"
            ),
            self.impl_spec("foreign_state_impl", import_parent + import_foreign, proof_part_of=parent): (
                f"it imports `var x` of `{foreign}`, which its parent does not import"
            ),
            self.impl_spec("own_run_impl", import_parent + "  run aTest = init\n", mode="ok", proof_part_of=parent): (
                f"it declares `run aTest`, {only_the_parent}"
            ),
            self.impl_spec("no_parent_impl", import_parent, proof_part_of=gone): f"its parent `{gone}` does not exist",
            self.impl_spec("two_steps_impl", import_parent, proof_part_of=parent, max_steps=2): (
                "`max_steps` has to be 1, not 2"
            ),
            self.impl_spec("chained_impl", import_parent, proof_part_of=part): (
                f"its parent `{part}` is a proof part itself"
            ),
        }
        # An ordinary spec needs a `run`, registered or not.
        ordinary = [self.impl_spec("registered_impl", max_steps=1), self.impl_spec("unregistered_impl")]
        result = self.check()
        self.assertEqual(result.returncode, 1, result.stdout + result.stderr)
        groups = self.groups(result.stdout)
        for spec, broken in rejected.items():
            with self.subTest(spec=spec):
                self.assertIn(f"[PROOF_PART] {spec}: {broken}", "\n".join(groups[spec]))
                self.assertNotIn(PROOF_PART.format(Path(spec).stem), groups[spec])
        for spec in ordinary:
            with self.subTest(spec=spec):
                self.assertIn("defines no run; every spec needs at least one", "\n".join(groups[spec]))
        errors = [line for line in result.stdout.splitlines() if line.endswith(f"(see the group for {part} above)")]
        self.assertEqual(errors, [])

    def test_every_registered_proof_part_and_its_parent_pass(self):
        """The verdict on the specs of this repository. Quint itself is the stand-in here as well."""
        self.build_xtask()
        for directory in ("crates", "quint-verify"):
            (self.root / directory).symlink_to(REPOSITORY / directory)
        entries = [json.loads(path.read_text()) for path in sorted((REPOSITORY / "quint-verify").glob("*.json"))]
        parents = {entry["spec"]: entry["proof_part_of"] for entry in entries if "proof_part_of" in entry}
        self.assertTrue(parents)
        result = self.check(*parents, *sorted(set(parents.values())))
        self.assertEqual(result.returncode, 0, result.stdout + result.stderr)
        groups = self.groups(result.stdout)
        for part, parent in parents.items():
            with self.subTest(part=part):
                self.assertIn(PROOF_PART.format(Path(part).stem), groups[part])
                self.assertIn(f"stdout test {parent}", groups[parent])

    def wait_for(self, path):
        deadline = time.monotonic() + 10
        while not path.exists():
            if time.monotonic() >= deadline:
                self.fail(f"timed out waiting for {path.name}")
            time.sleep(0.01)


if __name__ == "__main__":
    if Path(sys.argv[0]).name == "quint":
        sys.exit(fake_quint(*sys.argv[1:]))
    unittest.main()
