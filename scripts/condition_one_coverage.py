#!/usr/bin/env python3
# SPDX-License-Identifier: Apache-2.0
"""Counts the handle clones of condition 1 from an instrumented test run.

Condition 1 of the ownership model (docs/design/issue-234-multithread-executor.md
section 11.11.7) bounds the `Arc` clones and the walks back per message. The
kernel's `Arc` cannot count its own clones, and a clone made and dropped inside
one call is gone before a test can read a strong count. This script reads them
from source-based coverage instead (rustc `-C instrument-coverage`): it runs one
test of a test binary built with that flag twice, with two message counts, and
divides the difference of each clone site's execution count by the difference
of the message counts. The setup and the teardown of the test run the same
number of times in both runs, so they cancel out.

Usage:
    python3 scripts/condition_one_coverage.py --binary <test binary> --out <dir> \
        [--test <name> ...]

Each test runs with FRAKTOR_CONDITION_ONE_MESSAGES set to 1000 and to 2000. The
llvm tools come from the active toolchain's `llvm-tools` component.

The bounds come from crates/actor/kernel/specs/impl/condition_one_clones_impl.qnt
(#1158): crates/actor/bundle/tests/condition_one_clones_sections.json, written
by scripts/condition_one_clones_sections.py from the spec's sections, holds the
clones and walks back of one message of each path (Queued, Wins, Refused). A
test of a path must measure the spec's clones (`arc_clones`), walks back
(`upgrades`) and both together (`atomic_ops`). The fixture also holds each
mutant of scripts/quint_condition_one_mutants.py; with every test measured,
each mutant must differ from the measurement on a path it changes, which the
run names.
"""

from __future__ import annotations

import argparse
import json
import os
import subprocess
import sys
from dataclasses import dataclass
from fractions import Fraction
from pathlib import Path

REPO = Path(__file__).resolve().parent.parent
KERNEL = REPO / "crates/actor/kernel/src/kernel"
LOW, HIGH = 1000, 2000


@dataclass(frozen=True)
class Site:
    """A line that runs once for each clone (or walk back) of one kind."""

    kind: str
    file: Path
    anchor: str
    text: str


SITES = [
    Site("paths", KERNEL / "actor/actor_ref/actor_ref_impl.rs", "impl Clone for ActorRef", "path: self.path.clone()"),
    Site(
        "mailbox_endpoints",
        KERNEL / "actor/actor_ref/endpoint.rs",
        "impl Clone for Endpoint",
        "Self::Mailbox(Arc::clone(mailbox))",
    ),
    Site(
        "boundary_endpoints",
        KERNEL / "actor/actor_ref/endpoint.rs",
        "impl Clone for Endpoint",
        "Self::Boundary(Arc::clone(boundary))",
    ),
    Site(
        "boundary_endpoints",
        KERNEL / "actor/actor_ref/endpoint.rs",
        "impl Clone for Endpoint",
        "Self::GatedBoundary(Arc::clone(gated))",
    ),
    Site(
        "boundary_endpoints",
        KERNEL / "actor/actor_ref/endpoint.rs",
        "impl Clone for Endpoint",
        "Self::RoutedBoundary(Arc::clone(routed))",
    ),
    Site(
        "boundary_endpoints",
        KERNEL / "actor/actor_ref/endpoint.rs",
        "impl Clone for Endpoint",
        "Self::DeadLetters(Arc::clone(dead_letters))",
    ),
    Site(
        "routed_endpoints",
        KERNEL / "actor/actor_ref/endpoint.rs",
        "impl Clone for Endpoint",
        "Self::Routed(Arc::clone(routed))",
    ),
    Site("runs", KERNEL / "dispatch/mailbox.rs", "fn try_schedule", "MailboxRun::new(Arc::clone(mailbox))"),
    Site(
        "runs",
        KERNEL / "dispatch/mailbox/run.rs",
        "pub(crate) fn take_waiting_run",
        "MailboxRun::numbered(Arc::clone(mailbox), number)",
    ),
    Site(
        "tickets",
        KERNEL / "dispatch/mailbox/run_ref.rs",
        "impl<C> Clone for RunRef<C>",
        "Self { mailbox: Arc::clone(&self.mailbox), number: self.number }",
    ),
    Site(
        "tickets",
        KERNEL / "dispatch/mailbox/run.rs",
        "pub(crate) fn name(&mut self)",
        "RunRef::new(Arc::clone(&self.mailbox), number)",
    ),
    Site("upgrades", KERNEL / "dispatch/mailbox/run.rs", "pub(crate) fn executor(&self)", "self.executor.upgrade()"),
    Site("locks", KERNEL / "sync/lock_cell.rs", "pub(crate) fn with<R>", "let mut f = Some(f);"),
]

KINDS = ["paths", "mailbox_endpoints", "boundary_endpoints", "routed_endpoints", "runs", "tickets", "upgrades", "locks"]
CLONES = ["paths", "mailbox_endpoints", "boundary_endpoints", "routed_endpoints", "runs", "tickets"]

SECTIONS = REPO / "crates/actor/bundle/tests/condition_one_clones_sections.json"

# The path of the spec that each test takes. `arc_clones` counts the clones of
# every kind and `atomic_ops` adds the walks back. Locks are reported only, as
# the design says.
PREFIX = "kernel_crate::kernel::tests::ownership::"
PATH_OF = {
    PREFIX + "s1_queued_messages_hold_only_their_sender": "Queued",
    PREFIX + "s3_a_send_to_itself_under_run_one_releases_its_handles": "Queued",
    PREFIX + "testkit_a_send_that_wins_the_reservation_releases_its_run": "Wins",
    PREFIX + "s4_two_actors_that_answer_each_other_release_their_handles": "Wins",
    PREFIX + "refused_a_send_to_a_stopped_actor_releases_its_handles": "Refused",
}
# What the spec does not model: the kinds of the clones of S1, the ticket of a
# pool, and the default listener, which queues the refused message's dead
# letter as another message.
#
# Every ticket of a pool is a clone of the mailbox's handle, because the thread
# that hands it over keeps its own to take a refused run back. A send that wins
# the reservation therefore makes one clone more than `Wins`. The owner accepted
# that until #2480 hands the mailbox itself over. In a batch, only a run that
# leaves messages makes one, for the five messages of its throughput.
#
# The event stream hands the listener the dead letter from no sender, the
# system's dead letters, as Pekko's `EventStream.publish` does (#1810).
KIND_COUNTS = {
    PREFIX + "s1_queued_messages_hold_only_their_sender": {"paths": 1, "boundary_endpoints": 1},
    PREFIX + "pooled_a_send_that_wins_the_reservation_releases_its_run_and_its_ticket": {
        "runs": 1,
        "tickets": 1,
        "arc_clones": 4,
        "upgrades": 1,
        "atomic_ops": 5,
    },
    PREFIX + "pooled_a_run_that_leaves_messages_releases_its_next_ticket": {
        "runs": 0,
        "tickets": Fraction(1, 5),
        "arc_clones": 2 + Fraction(1, 5),
        "upgrades": 0,
        "atomic_ops": 2 + Fraction(1, 5),
    },
    PREFIX + "refused_with_the_default_listener_queues_its_dead_letters": {
        "paths": 4,
        "mailbox_endpoints": 2,
        "boundary_endpoints": 2,
        "arc_clones": 8,
    },
}
TESTS = list(dict.fromkeys([*PATH_OF, *KIND_COUNTS]))


def section_counts(section: dict[str, int]) -> dict[str, int]:
    """The counts one message of a section of the spec makes."""
    clones, upgrades = section["clones"], section["upgrades"]
    return {"arc_clones": clones, "upgrades": upgrades, "atomic_ops": clones + upgrades}


def expected_counts(sections: dict, test: str) -> dict[str, int | Fraction]:
    path = PATH_OF.get(test)
    spec = section_counts(sections["spec"][path]) if path else {}
    return {**spec, **KIND_COUNTS.get(test, {})}


def mutant_differences(sections: dict, measured: dict[str, dict[str, Fraction]]) -> dict[str, list[str]]:
    """For each mutant, the tests whose measurement differs from it, on the counts that differ."""
    differences = {}
    for name, mutant in sections["mutants"].items():
        found = []
        for test, path in PATH_OF.items():
            if test not in measured:
                continue
            counts = section_counts(mutant["paths"][path])
            differ = [
                f"{kind} measured {float(measured[test][kind]):g}, mutant {value}"
                for kind, value in counts.items()
                if measured[test][kind] != value
            ]
            if differ:
                found.append(f"{test.rsplit('::', 1)[-1]} ({path}): {'; '.join(differ)}")
        differences[name] = found
    return differences


def site_line(site: Site) -> int:
    lines = site.file.read_text().splitlines()
    anchor = next((i for i, line in enumerate(lines) if site.anchor in line), None)
    if anchor is None:
        sys.exit(f"{site.file}: no line with {site.anchor!r}")
    found = [i for i, line in enumerate(lines) if i > anchor and site.text in line]
    if not found:
        sys.exit(f"{site.file}: no line with {site.text!r} after {site.anchor!r}")
    return found[0] + 1


def line_count(segments: list[list], line: int) -> int:
    """The execution count of `line`, as `llvm-cov show` reports it."""
    wrapped = None
    best = None
    for segment in segments:
        seg_line, _column, count, has_count, is_entry, is_gap = segment[:6]
        if seg_line < line:
            wrapped = count if has_count else None
        elif seg_line == line:
            if has_count and is_entry and not is_gap:
                best = count if best is None else max(best, count)
        else:
            break
    if best is not None:
        return best
    if wrapped is None:
        sys.exit(f"line {line} has no coverage count")
    return wrapped


def tool(name: str) -> str:
    sysroot = subprocess.run(["rustc", "--print", "sysroot"], check=True, capture_output=True, text=True).stdout.strip()
    host = next(
        line.split(": ", 1)[1]
        for line in subprocess.run(["rustc", "-vV"], check=True, capture_output=True, text=True).stdout.splitlines()
        if line.startswith("host: ")
    )
    path = Path(sysroot) / "lib/rustlib" / host / "bin" / name
    if not path.exists():
        sys.exit(f"{path} is missing: rustup component add llvm-tools")
    return str(path)


def measure(binary: str, test: str, messages: int, out: Path) -> tuple[dict[str, int], bool]:
    tag = f"{test.rsplit('::', 1)[-1]}-{messages}"
    raw = out / f"{tag}.profraw"
    data = out / f"{tag}.profdata"
    env = dict(os.environ, FRAKTOR_CONDITION_ONE_MESSAGES=str(messages), LLVM_PROFILE_FILE=str(raw))
    run = subprocess.run(
        [binary, test, "--exact", "--test-threads=1", "--nocapture"], env=env, capture_output=True, text=True
    )
    if "running 1 test\n" not in run.stdout:
        sys.exit(f"{test}: the filter must select exactly one test\n{run.stdout}{run.stderr}")
    passed = run.returncode == 0
    if not passed:
        print(f"{test} with {messages} messages failed:\n{run.stdout}{run.stderr}", file=sys.stderr)
    subprocess.run([tool("llvm-profdata"), "merge", "-sparse", str(raw), "-o", str(data)], check=True)
    export = subprocess.run(
        [tool("llvm-cov"), "export", "-format=text", "-skip-functions", f"-instr-profile={data}", binary],
        check=True,
        capture_output=True,
        text=True,
    ).stdout
    files = {Path(entry["filename"]).resolve(): entry["segments"] for entry in json.loads(export)["data"][0]["files"]}
    counts = dict.fromkeys(KINDS, 0)
    for site in SITES:
        segments = files.get(site.file.resolve())
        if segments is None:
            sys.exit(f"{site.file} is not in the coverage of {binary}")
        counts[site.kind] += line_count(segments, site_line(site))
    return counts, passed


def main() -> int:
    parser = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    parser.add_argument("--binary", required=True)
    parser.add_argument("--out", required=True, type=Path)
    parser.add_argument("--test", action="append", help="defaults to every test with expected counts")
    args = parser.parse_args()
    args.out.mkdir(parents=True, exist_ok=True)

    sections = json.loads(SECTIONS.read_text())
    failed = []
    measured = {}
    for test in args.test or TESTS:
        low, low_passed = measure(args.binary, test, LOW, args.out)
        high, high_passed = measure(args.binary, test, HIGH, args.out)
        if not (low_passed and high_passed):
            failed.append(f"{test}: the test failed in the instrumented run")
        per_message = {kind: Fraction(high[kind] - low[kind], HIGH - LOW) for kind in KINDS}
        per_message["arc_clones"] = sum(per_message[kind] for kind in CLONES)
        per_message["atomic_ops"] = per_message["arc_clones"] + per_message["upgrades"]
        print(f"{test}: per message " + ", ".join(f"{kind} {float(value):g}" for kind, value in per_message.items()))
        print(f"{test}: {LOW} messages {low}; {HIGH} messages {high}")
        measured[test] = per_message
        for kind, expected in expected_counts(sections, test).items():
            if per_message[kind] != expected:
                failed.append(f"{test}: {kind} per message is {float(per_message[kind]):g}, expected {expected}")
    # The negative control needs every test of a path.
    if not args.test:
        for name, found in mutant_differences(sections, measured).items():
            if found:
                print(f"mutant {name} ({sections['mutants'][name]['breaks']}) rejected at " + ", ".join(found))
            else:
                failed.append(f"mutant {name}: no measured path differs from it")
    for failure in failed:
        print(f"::error::{failure}")
    return 1 if failed else 0


if __name__ == "__main__":
    sys.exit(main())
