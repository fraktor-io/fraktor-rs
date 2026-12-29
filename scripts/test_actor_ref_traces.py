"""Regenerates the fixtures of crates/actor/bundle/tests/test_actor_ref_mbt_test.rs (#898, #1101).

Spec: crates/actor-testkit/bundle/specs/interface/test_actor_ref_contract.qnt, written the way
scripts/quint_run_fixtures.py writes its fixtures, in two files:

- callers_traces.json: the runs that read a TestActorRef from its callers and
  follow its receive timeout. The mutants are the check of the end that
  borrows the system (#384) and the read of a started actor that moves the
  receive timeout (#515).
- handle_traces.json: the runs that follow the handle step by step (the
  probes, the mailbox, the stop, the restart, the watchers), and the runs
  that take one of the spec's bug actions, which the replay must reject at
  that action. Its mutant loses the stop that a direct receive queues
  elsewhere than on the calling-thread dispatcher.

    python3 scripts/test_actor_ref_traces.py          # rewrite the fixtures
    python3 scripts/test_actor_ref_traces.py --check  # fail if one differs
"""

from __future__ import annotations

import sys

from quint_fixtures import ROOT, Fixture, Mutant
from quint_run_fixtures import generate

FIXTURE = Fixture(
    spec="crates/actor-testkit/bundle/specs/interface/test_actor_ref_contract.qnt",
    out="crates/actor/bundle/tests/fixtures/test_actor_ref/callers_traces.json",
    runs=("endCheckFromEveryCallerTest", "startedReadKeepsTheDeadlineTest"),
    fields=("answer", "timeouts"),
    mutants=(
        Mutant(
            "end_check_borrows",
            (
                (
                    "action checkFrom(c: str): bool = checkFromWith(c, false)",
                    "action checkFrom(c: str): bool = checkFromWith(c, true)",
                ),
                (
                    "action snapshotFrom(c: str): bool = snapshotFromWith(c, false)",
                    "action snapshotFrom(c: str): bool = snapshotFromWith(c, true)",
                ),
            ),
            ("endCheckFromEveryCallerTest",),
        ),
        Mutant(
            "started_read_rearms",
            (("action startRead = startReadWith(false)", "action startRead = startReadWith(true)"),),
            ("startedReadKeepsTheDeadlineTest",),
        ),
    ),
)

HANDLE = Fixture(
    spec="crates/actor-testkit/bundle/specs/interface/test_actor_ref_contract.qnt",
    out="crates/actor/bundle/tests/fixtures/test_actor_ref/handle_traces.json",
    runs=(
        "readSeesProcessedMessagesTest",
        "probeWaitsForStartTest",
        "restartReadSeesNewInstanceTest",
        "stopWithProbeInFlightTest",
        "restartFailureStopsTest",
        "startFailureStopsTest",
        "directReceiveKeepsTheQueueTest",
        "directReceiveStopWaitsForTheMailboxTest",
        "directReceiveStopsOnCallingThreadTest",
        "callingThreadReadSeesSyncMessagesTest",
        "bugDirectSkipsSystemRunTest",
        "bugProbeToDeadLettersTest",
        "bugStopWithoutMarkTest",
        "bugReadWithoutProbeTest",
        "bugSequenceRewindTest",
        "bugProbeOvertakesTest",
        "bugNotifyBeforeHandleTest",
    ),
    fields=(
        "ctd",
        "timeout",
        "phase",
        "generation",
        "instState",
        "mailbox",
        "processedSeq",
        "lastSeq",
        "snapState",
        "snapGen",
        "terminated",
        "notified",
        "probeLeak",
        "timeouts",
        "userSent",
        "userDone",
    ),
    mutants=(
        # On the hand-driven dispatcher, the stop that
        # `receive` queued is lost; the system's next run (a tick, which the
        # model now allows) stops the actor, and the model keeps it running.
        Mutant(
            "direct_stop_lost",
            (
                ("stopPending' = if (stopsNow) false else selfStop,", "stopPending' = false,"),
                (
                    '      .then(processStop)\n      .expect(terminated and phase == "stopped" and invariant)',
                    '      .then(tick)\n      .expect(terminated and phase == "stopped" and invariant)',
                ),
            ),
            ("directReceiveStopWaitsForTheMailboxTest",),
        ),
    ),
)


def main(argv: list[str]) -> int:
    if argv not in ([], ["--check"]):
        print("usage: python3 scripts/test_actor_ref_traces.py [--check]", file=sys.stderr)
        return 2
    failed = False
    for fixture in (FIXTURE, HANDLE):
        for path, source, runs, mutant in fixture.outputs():
            text = generate(fixture, source, runs, mutant)
            if argv:
                if not path.exists() or path.read_text() != text:
                    print(
                        f"{path.relative_to(ROOT)} differs from {fixture.spec}; rerun scripts/test_actor_ref_traces.py",
                        file=sys.stderr,
                    )
                    failed = True
            else:
                path.write_text(text)
    return 1 if failed else 0


if __name__ == "__main__":
    sys.exit(main(sys.argv[1:]))
