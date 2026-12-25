#!/usr/bin/env python3
"""Rechecks crates/actor/bundle/specs/interface/fsm_timing_contract.qnt the way #341-#344 ask.

Run from the repository root after `npm ci` (it uses the quint pinned in
package-lock.json):

    python3 scripts/quint_fsm_timing_mutants.py            # (a) and (b)
    python3 scripts/quint_fsm_timing_mutants.py --full     # every invariant on every mutant
    python3 scripts/quint_fsm_timing_mutants.py --only M05,G1M05

What it checks (design docs/design/issue-198-fsm-timing-actor-ref.md, section 6):

- baseline: the spec typechecks, every run passes, and `invariant` holds in a
  fixed-seed simulation.
- (a) every mutant below is a one-place text change of a real action. Each is
  applied to a copy in a temporary directory (nothing is written under
  crates/*/specs/, which CI globs), and must be killed by every checker it
  names: an invariant that a fixed-seed `quint run` violates, or a run that
  `quint test` fails. A mutant marked equivalent must not violate an
  invariant or fail a positive run; failing a negative control (a run named
  bug*Test) is reported, since it means the mutant hides that defect.
  Every invariant of the spec must be the expected killer of some mutant.
- (b) witnesses: every action and branch of `step` is taken in some trace.

The exit status is non-zero when any of this does not hold, and also when a
quint process ends in a way that gives no result (a crash, a kill, a `quint
test` report that does not name every run). quint runs with colour turned off
(FORCE_COLOR is dropped and NO_COLOR set), and its output is read with any
escape sequences removed. The simulation uses quint's default (Rust) backend
with a fixed seed, which repeats exactly.
"""

from __future__ import annotations

import argparse
import concurrent.futures
import os
import re
import shutil
import subprocess
import sys
import tempfile
import time
from collections.abc import Callable
from dataclasses import dataclass
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parent))
from quint_fsm_timing_cases import INVARIANTS, MUTANTS, Mutant
from quint_fsm_timing_witnesses import WITNESSES
from retry_backoff import BackoffPolicy, BackoffSchedule

SPEC = Path("crates/actor/bundle/specs/interface/fsm_timing_contract.qnt")
QUINT = Path("node_modules/.bin/quint")
SEED = "0x1"
LOAD_LIMIT = 50.0


@dataclass(frozen=True)
class Checks:
    # What every mutant is checked against: the pristine spec, the names of
    # its runs, the temporary directory its copy goes in, and the search
    # budget of the simulation.
    base: str
    runs: list[str]
    work: Path
    steps: int
    samples: int
    full: bool


ANSI = re.compile(r"\x1b\[[0-9;]*[A-Za-z]")
# Colour codes break the patterns below, so quint never gets FORCE_COLOR.
QUINT_ENV = {k: v for k, v in os.environ.items() if k != "FORCE_COLOR"} | {"NO_COLOR": "1"}

TOP_LEVEL = re.compile(r"^  (?:action|val|pure def|pure val|def|run|var|type) (\w+)", re.M)


def definition_span(text: str, name: str) -> tuple[int, int]:
    starts = [(m.start(), m.group(1)) for m in TOP_LEVEL.finditer(text)]
    for index, (start, found) in enumerate(starts):
        if found == name:
            end = starts[index + 1][0] if index + 1 < len(starts) else len(text)
            return start, end
    raise SystemExit(f"no top-level definition named {name}")


def apply_edits(text: str, edits: list[tuple[str, str, str]]) -> str:
    for anchor, old, new in edits:
        start, end = definition_span(text, anchor)
        body = text[start:end]
        if body.count(old) != 1:
            raise SystemExit(f"{anchor}: expected exactly one {old!r}, found {body.count(old)}")
        text = text[:start] + body.replace(old, new) + text[end:]
    return text


LOAD_BACKOFF_POLICY = BackoffPolicy(initial_delay=2.0, max_delay=16.0, multiplier=2.0)


def wait_for_load(*, sleep: Callable[[float], None] = time.sleep) -> None:
    schedule = BackoffSchedule(LOAD_BACKOFF_POLICY)
    while os.getloadavg()[0] > LOAD_LIMIT:
        delay = schedule.next_delay()
        if delay is not None:
            sleep(delay)


def quint(*args: str) -> subprocess.CompletedProcess[str]:
    wait_for_load()
    out = subprocess.run([str(QUINT), *args], capture_output=True, text=True, env=QUINT_ENV)
    out.stdout = ANSI.sub("", out.stdout)
    out.stderr = ANSI.sub("", out.stderr)
    return out


def run_names(text: str) -> list[str]:
    return re.findall(r"^  run (\w+)", text, re.M)


def failing_runs(path: Path, runs: list[str]) -> set[str]:
    out = quint("test", str(path))
    failed = set(re.findall(r"^\s+\d+\) (\w+) failed", out.stdout, re.M))
    passed = set(re.findall(r"^\s+ok (\w+) passed", out.stdout, re.M))
    # `quint test` exits 0 when every run passes and 1 when some fail. Any
    # other exit (a crash, a kill), or a report that does not name each run
    # exactly once as passed or failed, is no result: an empty set read from
    # it would let the baseline and the equivalent mutant pass unchecked.
    if (
        out.returncode not in (0, 1)
        or (out.returncode == 1) != bool(failed)
        or passed & failed
        or passed | failed != set(runs)
    ):
        raise SystemExit(f"quint test gave no result on {path} (exit {out.returncode}):\n{out.stdout}\n{out.stderr}")
    return failed


def violates(path: Path, invariant: str, steps: int, samples: int) -> bool:
    out = quint(
        "run",
        f"--invariant={invariant}",
        f"--max-steps={steps}",
        f"--max-samples={samples}",
        f"--seed={SEED}",
        "--verbosity=1",
        str(path),
    )
    if "[violation]" in out.stdout or "[violation]" in out.stderr:
        return True
    if out.returncode != 0 or "[ok]" not in out.stdout + out.stderr:
        raise SystemExit(f"quint run failed on {path} ({invariant}):\n{out.stdout}\n{out.stderr}")
    return False


def check_mutant(mutant: Mutant, checks: Checks) -> tuple[Mutant, set[str], list[str]]:
    path = checks.work / f"{mutant.ident}.qnt"
    path.write_text(apply_edits(checks.base, mutant.edits))
    typed = quint("typecheck", str(path))
    if typed.returncode != 0:
        return mutant, set(), [f"does not typecheck:\n{typed.stdout}{typed.stderr}"]
    killed = failing_runs(path, checks.runs)
    # An equivalent mutant is simulated once against the conjunction
    # `invariant`; --full checks every invariant separately.
    if checks.full:
        wanted = INVARIANTS
    elif mutant.equivalent:
        wanted = ["invariant"]
    else:
        wanted = sorted(k for k in mutant.killers if k in INVARIANTS)
    for invariant in wanted:
        if violates(path, invariant, checks.steps, checks.samples):
            killed.add(invariant)
    problems = []
    # A negative control (a run named bug*Test) shows a defect; a mutant that
    # makes one fail hides that defect, which is reported but is not a change
    # of the model's behaviour.
    behaviour = {k for k in killed if not k.startswith("bug")}
    if mutant.equivalent and behaviour:
        problems.append(f"marked equivalent but killed by {sorted(behaviour)}")
    missing = mutant.killers - killed
    if missing:
        problems.append(f"not killed by {sorted(missing)}")
    return mutant, killed, problems


def _run_witnesses(base: str, work: Path, failures: list[str]) -> None:
    witnessed = work / "witnesses.qnt"
    body = base.rstrip()
    assert body.endswith("}")
    extra = "".join(f"  val {name} = {expr}\n" for name, expr in WITNESSES.items())
    witnessed.write_text(body[:-1] + extra + "}\n")
    # `--witnesses` takes every following word, so the file goes first.
    out = quint(
        "run",
        str(witnessed),
        "--max-steps=20",
        "--max-samples=10000",
        f"--seed={SEED}",
        "--verbosity=2",
        "--witnesses",
        *WITNESSES,
    )
    text = out.stdout + out.stderr
    counts = dict(re.findall(r"^(\w+) was (?:witnessed|observed) in (\d+) trace", text, re.M))
    stats = re.search(r"Trace length statistics: (.*)", text)
    if out.returncode != 0 or set(counts) != set(WITNESSES):
        failures.append(f"witness run gave no count for every witness (exit {out.returncode}):\n{text}")
    print()
    print(f"witnesses (20 steps x 10000 traces, seed {SEED}; {stats.group(1) if stats else 'no stats'}):")
    for name in WITNESSES:
        count = int(counts.get(name, 0))
        print(f"  {name}: {count}")
        if count == 0:
            failures.append(f"witness {name} never reached")


def main() -> int:
    parser = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    parser.add_argument("--full", action="store_true", help="check every invariant on every mutant")
    parser.add_argument("--only", help="comma-separated mutant ids")
    parser.add_argument("--jobs", type=int, default=2, help="parallel quint processes (at most 4)")
    parser.add_argument("--steps", type=int, default=20)
    parser.add_argument("--samples", type=int, default=10000)
    parser.add_argument("--no-witnesses", action="store_true")
    args = parser.parse_args()
    jobs = max(1, min(args.jobs, 4))

    if not QUINT.exists():
        print(f"{QUINT} is missing: run `npm ci` first", file=sys.stderr)
        return 2
    base = SPEC.read_text()
    failures: list[str] = []

    work = Path(tempfile.mkdtemp(prefix="fsm_timing_mutants_"))
    try:
        # Baseline.
        baseline = work / "baseline.qnt"
        shutil.copy(SPEC, baseline)
        if quint("typecheck", str(baseline)).returncode != 0:
            print("baseline does not typecheck", file=sys.stderr)
            return 1
        runs = run_names(base)
        broken = failing_runs(baseline, runs)
        print(f"baseline: {len(runs)} runs, failing: {sorted(broken) or 'none'}", flush=True)
        if broken:
            failures.append(f"baseline runs fail: {sorted(broken)}")
        if violates(baseline, "invariant", args.steps, args.samples):
            failures.append("baseline violates invariant")
        print(
            f"baseline invariant ({args.steps} steps x {args.samples} traces, seed {SEED}): "
            f"{'violated' if 'baseline violates invariant' in failures else 'holds'}"
        )

        # (a) Mutants.
        selected = MUTANTS
        if args.only:
            wanted = set(args.only.split(","))
            selected = [m for m in MUTANTS if m.ident in wanted]
        for mutant in selected:
            unknown = {k for k in mutant.killers if k not in INVARIANTS and k not in runs}
            if unknown:
                failures.append(f"{mutant.ident}: unknown killers {sorted(unknown)}")
        if not args.only:
            uncovered = set(INVARIANTS) - set().union(*(m.killers for m in MUTANTS))
            if uncovered:
                failures.append(f"invariants no mutant expects to kill: {sorted(uncovered)}")
        print()
        print(f"mutants: {len(selected)} of {len(MUTANTS)}")
        print("| mutant | change | expected killers | killed by | result |")
        print("|:---|:---|:---|:---|:---|")
        checks = Checks(base, runs, work, args.steps, args.samples, args.full)
        with concurrent.futures.ThreadPoolExecutor(max_workers=jobs) as pool:
            results = pool.map(lambda m: check_mutant(m, checks), selected)
            for mutant, killed, problems in results:
                expected = "(equivalent)" if mutant.equivalent else ", ".join(sorted(mutant.killers))
                print(
                    f"| {mutant.ident} | {mutant.summary} | {expected} | {', '.join(sorted(killed)) or '-'} | "
                    f"{'; '.join(problems) or 'ok'} |",
                    flush=True,
                )
                failures.extend(f"{mutant.ident}: {p}" for p in problems)

        # (b) Witnesses.
        if not args.no_witnesses:
            _run_witnesses(base, work, failures)
    finally:
        shutil.rmtree(work, ignore_errors=True)

    print()
    if failures:
        print("FAILED:")
        for failure in failures:
            print(f"  {failure}")
        return 1
    print("all checks passed")
    return 0


if __name__ == "__main__":
    sys.exit(main())
