# SPDX-License-Identifier: Apache-2.0
"""Witness instrumentation constants for scripts/quint_actor_termination_evidence.py."""

from pathlib import Path

LABELS = Path(__file__).with_name("quint_actor_termination_labels.qnt.txt").read_text(encoding="utf-8")

LABELLED_STEP = """    if (w.unwinding != "") all { unwindMode(mode, w.unwinding, rd), last' = "unwind" }
    else any {
      all { spawn(n), last' = labelSpawn(n) },
      all { send(n), last' = labelSend(n) },
      all { stop(n), last' = "stop" },
      all { runSysMode(mode, n, ok, d, rd, stopKids, d != Decides(DEscalate)), last' = labelRunSys(n, ok, d, stopKids) },
      all { runSysPostStopFail(n), last' = "runSysPostStopFail" },
      all { receiveMode(mode, n, fails, rd), last' = labelReceive(n, fails, rd) },
      all { tellRest(n), last' = "tellRest" },
      all { w.b.messages == 0, w.b.stops == 0, w.b.fails == 0, killGuardian, last' = "killGuardian" },
    }"""

DEEP_STATES = {
    "deep_waitsInCreation": "ACTORS.exists(n => act(w, n).wait == WCreation)",
    "deep_waitsInRecreation": "ACTORS.exists(n => act(w, n).wait == WRecreation)",
    "deep_waitsInTermination": "ACTORS.exists(n => act(w, n).wait == WTermination)",
    "deep_keepsARecreateWhileWaitingInRecreation": "ACTORS.exists(n => act(w, n).wait == WRecreation and act(w, n).stash.select(m => m == Recreate).length() > 0)",
    "deep_secondRestartOfOneIncarnation": "ACTORS.exists(n => act(w, n).restarts >= 2)",
    "deep_postRestartFailed": "ACTORS.exists(n => act(w, n).fatal)",
    "deep_escalationPerpetrator": 'ACTORS.exists(n => act(w, n).failed != "" and act(w, n).failed != n)',
    "deep_suspendedTwice": "ACTORS.exists(n => isOpen(w, n) and act(w, n).suspend >= 2)",
    "deep_guardianDownWithAnOpenActor": "w.guardianDown and ACTORS.exists(n => isOpen(w, n))",
    "deep_guardianDownUnderAFailedStart": "w.guardianDown and ACTORS.exists(n => phaseOf(n) == StartFailed)",
    "deep_functionRefRoot": "w.fnRoot",
    "deep_marksAChildWithoutWaiting": "ACTORS.exists(n => act(w, n).toDie.size() > 0 and act(w, n).wait == WNone)",
    "deep_aStoppingActorKeepsMoreThanFailed": "ACTORS.exists(n => act(w, n).wait == WTermination and act(w, n).stash.select(m => not(isFailed(m))).length() > 0)",
    "deep_anUndoneStop": "ACTORS.exists(n => act(w, n).undone > 0)",
    "deep_createdAgainAfterAnUndoneStop": "ACTORS.exists(n => act(w, n).undone > 0 and act(w, n).inst)",
    "deep_waitsForAnUndoneStop": "ACTORS.exists(n => act(w, n).wait != WNone and act(w, n).toDie.exists(c => act(w, c).undone > 0))",
    "deep_stoppedAfterAnUndoneStop": "ACTORS.exists(n => act(w, n).undone > 0 and act(w, n).stoppedSinceUndo)",
    "deep_staleFailedSkippedChild": "w.g.staleFailedSkipped.size() > 0",
    "deep_recreatedUnsuspendedByStaleFailed": "w.g.flags.contains(F_RECREATED_UNSUSPENDED)",
    "deep_unwinding": 'w.unwinding != ""',
    "deep_terminatingWithSelfFailed": "ACTORS.exists(n => isOpen(w, n) and act(w, n).wait == WTermination and act(w, n).failed == n)",
    "deep_resumedWhileTerminating": "ACTORS.exists(n => isOpen(w, n) and act(w, n).wait == WTermination and act(w, n).resumedWhileTerminating)",
}
