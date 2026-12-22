// SPDX-License-Identifier: Apache-2.0
// spec-kind: interface
// Clean-room Quint specification of UniqueKillSwitch / SharedKillSwitch
// (Pekko v2.0.0, commit 9fbd2283b1cf701c90a1223bf621942c191db61f).
//
// Sources:
//   - stream/src/main/scala/org/apache/pekko/stream/KillSwitch.scala:65-81   (KillableGraphStageLogic)
//   - stream/src/main/scala/org/apache/pekko/stream/KillSwitch.scala:167-198 (TerminationSignal)
//   - stream/src/main/scala/org/apache/pekko/stream/KillSwitch.scala:216-233 (UniqueKillSwitch)
//   - stream/src/main/scala/org/apache/pekko/stream/KillSwitch.scala:257-321 (SharedKillSwitch)
//
// Two flows (0 and 1) materialized from one switch. A UniqueKillSwitch is the
// one-flow case of the same promise semantics.
//
// Rust-specific abnormal transitions (owner approval 2026-12-10):
//   (1) deferred: shutdown/abort takes the listener list out under the lock and
//       delivers outside it; `pendN` tracks the pending delivery to a running flow.
//   (2) Drop: a flow that stops (postStop unregister) while its notification is
//       still queued drops it; the dropped notification must have no effect.
//       Rust can also drop a registered stage's logic before preStart. This
//       abandonment path has no Pekko counterpart and removes the listener.
//   (3) re-entry: a listener callback calling shutdown/abort again sees the
//       signal already set and is ignored; callbacks never run under the lock.
//
// TerminationState maps Open to signal 0 and Signaled(Shutdown) or Signaled(Abort) to 1 or 2.
// TerminationState::signal is observed per step via queriedSignal.
module kill_switch {
  // signal: 0 = none, 1 = shutdown (Success), 2 = abort (Failure)
  // flow:   0 = not materialized, 1 = running, 2 = completed by switch,
  //         3 = failed by switch, 4 = finished normally, 5 = unstarted logic
  type State = {
    signal: int,
    queriedSignal: int,
    signalSets: int,
    ignoredSignals: int,
    lockHeld: bool,
    inCallback: bool,
    f0: int, f1: int,
    reg0: bool, reg1: bool,
    pend0: bool, pend1: bool,
    term0: int, term1: int,
    passed: int,
  }

  var st: State

  pure def signalQuery(signal: int): int = signal

  pure val initial: State = {
    signal: 0, queriedSignal: signalQuery(0), signalSets: 0, ignoredSignals: 0,
    lockHeld: false, inCallback: false,
    f0: 0, f1: 0, reg0: false, reg1: false,
    pend0: false, pend1: false, term0: 0, term1: 0, passed: 0,
  }

  pure def terminalFor(signal: int): int = if (signal == 1) 2 else 3

  action init: bool = st' = initial

  // KillSwitch.scala:183-193 + :67-70 — createListener registers only while no
  // result is set; a flow materialized after the signal terminates at preStart.
  action materialize0: bool = all {
    st.f0 == 0, not(st.lockHeld),
    st' = if (st.signal == 0) { ...st, f0: 1, reg0: true }
          else { ...st, f0: terminalFor(st.signal), term0: st.term0 + 1 },
  }

  action materialize1: bool = all {
    st.f1 == 0, not(st.lockHeld),
    st' = if (st.signal == 0) { ...st, f1: 1, reg1: true }
          else { ...st, f1: terminalFor(st.signal), term1: st.term1 + 1 },
  }

  action createUnstarted0: bool = all {
    st.f0 == 0, st.signal == 0, not(st.lockHeld),
    st' = { ...st, f0: 5, reg0: false },
  }

  action dropUnstarted0: bool = all {
    st.f0 == 5, not(st.lockHeld),
    st' = { ...st, f0: 0, reg0: false },
  }

  // KillSwitch.scala:67-70 — starting a previously created unstarted logic
  // registers at preStart, or terminates immediately if signaled before start.
  action startUnstarted0: bool = all {
    st.f0 == 5, not(st.lockHeld),
    st' = if (st.signal == 0) { ...st, f0: 1, reg0: true }
          else { ...st, f0: terminalFor(st.signal), term0: st.term0 + 1 },
  }

  // KillSwitch.scala:94-95 — elements pass through unmodified while running.
  action passElement: bool = all {
    st.f0 == 1 or st.f1 == 1,
    st.passed < 2,
    st' = { ...st, passed: st.passed + 1 },
  }

  // KillSwitch.scala:177-181, :223, :231 — the first shutdown/abort wins (CAS on
  // None); the registered listeners are taken out under the lock.
  action applySignal(kind: int): bool =
    st' = { ...st,
      signal: kind, queriedSignal: signalQuery(kind), signalSets: st.signalSets + 1, lockHeld: true,
      pend0: st.reg0 and st.f0 == 1, pend1: st.reg1, reg0: false, reg1: false,
    }

  action triggerShutdown: bool = all {
    st.signal == 0, not(st.lockHeld), not(st.inCallback),
    applySignal(1),
  }

  action triggerAbort: bool = all {
    st.signal == 0, not(st.lockHeld), not(st.inCallback),
    applySignal(2),
  }

  action releaseLock: bool = all {
    st.lockHeld,
    st' = { ...st, lockHeld: false },
  }

  // KillSwitch.scala:77-80 — onSwitch completes or fails the stage.
  action deliver0: bool = all {
    st.pend0, st.f0 == 1, not(st.lockHeld), not(st.inCallback),
    st' = { ...st, pend0: false, inCallback: true, f0: terminalFor(st.signal), term0: st.term0 + 1 },
  }

  action deliver1: bool = all {
    st.pend1, st.f1 == 1, not(st.lockHeld), not(st.inCallback),
    st' = { ...st, pend1: false, inCallback: true, f1: terminalFor(st.signal), term1: st.term1 + 1 },
  }

  action exitCallback: bool = all {
    st.inCallback,
    st' = { ...st, inCallback: false },
  }

  // KillSwitch.scala:178, :223, :231 — a later shutdown/abort (also one called
  // from inside a listener callback) loses the CAS and changes nothing.
  action ignoredSignal: bool = all {
    st.signal != 0, not(st.lockHeld),
    st.ignoredSignals < 2,
    st' = { ...st, ignoredSignals: st.ignoredSignals + 1, queriedSignal: signalQuery(st.signal) },
  }

  // KillSwitch.scala:311-314 — postStop unregisters; a notification still
  // queued for the stopped flow is dropped.
  action finishNormally0: bool = all {
    st.f0 == 1, not(st.lockHeld),
    st' = { ...st, f0: 4, reg0: false, pend0: false, term0: st.term0 + 1 },
  }

  action finishNormally1: bool = all {
    st.f1 == 1, not(st.lockHeld),
    st' = { ...st, f1: 4, reg1: false, pend1: false, term1: st.term1 + 1 },
  }

  action idle: bool = st' = st

  action step: bool = any {
    materialize0,
    materialize1,
    createUnstarted0,
    dropUnstarted0,
    startUnstarted0,
    passElement,
    triggerShutdown,
    triggerAbort,
    releaseLock,
    deliver0,
    deliver1,
    exitCallback,
    ignoredSignal,
    finishNormally0,
    finishNormally1,
    idle,
  }

  // --- Invariants ---
  val signalFirstWins = st.signalSets <= 1 and (st.signal == 0 iff st.signalSets == 0)
  val terminationMatchesSignal = and {
    (st.f0 == 2 or st.f1 == 2) implies st.signal == 1,
    (st.f0 == 3 or st.f1 == 3) implies st.signal == 2,
  }
  val signaledRunningFlowIsNotified = and {
    (st.signal != 0 and st.f0 == 1) implies st.pend0,
    (st.signal != 0 and st.f1 == 1) implies st.pend1,
  }
  val terminalTransitionAtMostOnce = st.term0 <= 1 and st.term1 <= 1
  val noCallbackUnderLock = not(st.lockHeld and st.inCallback)
  val queriedSignalMatchesSignal = st.queriedSignal == st.signal
  val registeredListenerHasStage = and {
    st.reg0 implies st.f0 == 1,
    st.reg1 implies st.f1 == 1,
  }

  val invariant = and {
    signalFirstWins,
    queriedSignalMatchesSignal,
    terminationMatchesSignal,
    signaledRunningFlowIsNotified,
    terminalTransitionAtMostOnce,
    noCallbackUnderLock,
    registeredListenerHasStage,
  }

  // --- Negative-control bug actions ---
  // A second shutdown/abort overwrites the first result.
  action bugSecondSignalOverrides: bool = all {
    st.signal != 0, not(st.lockHeld), not(st.inCallback),
    applySignal(3 - st.signal),
  }

  // The listener of an aborted flow completes instead of failing.
  action bugAbortCompletes: bool = all {
    st.pend0, st.f0 == 1, not(st.lockHeld),
    st' = { ...st, pend0: false, f0: 2, term0: st.term0 + 1 },
  }

  // The listener of a shut-down flow fails instead of completing.
  action bugShutdownFails: bool = all {
    st.pend0, st.f0 == 1, not(st.lockHeld), st.signal == 1,
    st' = { ...st, pend0: false, f0: 3, term0: st.term0 + 1 },
  }

  // A flow materialized after the signal registers and keeps running.
  action bugLateMaterializeRuns: bool = all {
    st.f0 == 0, st.signal != 0,
    st' = { ...st, f0: 1, reg0: true },
  }

  // shutdown takes out only the first listener and forgets the second.
  action bugSnapshotMissesListener: bool = all {
    st.signal == 0, not(st.lockHeld), not(st.inCallback),
    st' = { ...st, signal: 1, signalSets: st.signalSets + 1, lockHeld: true,
            pend0: st.reg0 and st.f0 == 1, pend1: false, reg0: false, reg1: false },
  }

  // A dropped notification still terminates a flow that already finished.
  action bugDeliverToStoppedFlow: bool = all {
    st.f0 == 4, st.signal != 0,
    st' = { ...st, f0: terminalFor(st.signal), term0: st.term0 + 1 },
  }

  // The listener is called while the lock is still held.
  action bugDeliverUnderLock: bool = all {
    st.pend0, st.f0 == 1, st.lockHeld,
    st' = { ...st, pend0: false, inCallback: true, f0: terminalFor(st.signal), term0: st.term0 + 1 },
  }

  action bugDropUnstartedKeepsListener: bool = all {
    st.f0 == 5, not(st.lockHeld),
    st' = { ...st, f0: 0, reg0: true },
  }

  // TerminationState::signal returns a wrong signal kind.
  action bugWrongSignalQuery: bool = all {
    not(st.lockHeld),
    st' = { ...st, queriedSignal: if (st.signal == 0) 1 else 0 },
  }

  action mutantStep: bool = any { step, bugLateMaterializeRuns, bugDropUnstartedKeepsListener }

  // --- Positive witness runs ---
  run uniqueShutdownCompletesFlowTest =
    init
      .then(materialize0)
      .then(passElement)
      .then(triggerShutdown)
      .then(releaseLock)
      .then(deliver0)
      .then(exitCallback)
      .then(ignoredSignal)
      .expect(and { invariant, st.f0 == 2, st.passed == 1, st.ignoredSignals == 1 })

  run uniqueAbortFailsFlowTest =
    init
      .then(materialize0)
      .then(triggerAbort)
      .then(releaseLock)
      .then(deliver0)
      .then(exitCallback)
      .expect(and { invariant, st.f0 == 3 })

  run sharedShutdownStopsAllFlowsTest =
    init
      .then(materialize0)
      .then(materialize1)
      .then(triggerShutdown)
      .then(releaseLock)
      .then(deliver0)
      .then(exitCallback)
      .then(deliver1)
      .then(exitCallback)
      .expect(and { invariant, st.f0 == 2, st.f1 == 2 })

  run sharedAbortFailsAllFlowsTest =
    init
      .then(materialize0)
      .then(materialize1)
      .then(triggerAbort)
      .then(releaseLock)
      .then(deliver1)
      .then(exitCallback)
      .then(deliver0)
      .then(exitCallback)
      .expect(and { invariant, st.f0 == 3, st.f1 == 3 })

  run lateMaterializationTerminatesImmediatelyTest =
    init
      .then(triggerAbort)
      .then(releaseLock)
      .then(materialize0)
      .expect(and { invariant, st.f0 == 3, not(st.reg0) })

  run finishedFlowIgnoresSignalTest =
    init
      .then(materialize0)
      .then(materialize1)
      .then(finishNormally0)
      .then(triggerShutdown)
      .then(releaseLock)
      .then(deliver1)
      .then(exitCallback)
      .expect(and { invariant, st.f0 == 4, st.f1 == 2, st.term0 == 1 })

  run queuedNotificationDroppedOnStopTest =
    init
      .then(materialize0)
      .then(triggerShutdown)
      .then(releaseLock)
      .then(finishNormally0)
      .expect(and { invariant, st.f0 == 4, not(st.pend0), st.term0 == 1 })

  run unstartedFlowUnregistersOnDropTest =
    init
      .then(createUnstarted0)
      .then(dropUnstarted0)
      .expect(and { invariant, st.signal == 0, st.f0 == 0, not(st.reg0) })

  run reentrantSignalInCallbackIgnoredTest =
    init
      .then(materialize0)
      .then(materialize1)
      .then(triggerShutdown)
      .then(releaseLock)
      .then(deliver0)
      .then(ignoredSignal)
      .then(exitCallback)
      .then(deliver1)
      .then(exitCallback)
      .expect(and { invariant, st.signal == 1, st.f0 == 2, st.f1 == 2, st.ignoredSignals == 1 })

  // --- Negative-control runs ---
  run bugSecondSignalOverridesTest =
    init
      .then(materialize0)
      .then(triggerShutdown)
      .then(releaseLock)
      .then(bugSecondSignalOverrides)
      .expect(not(signalFirstWins) and not(invariant))

  run bugAbortCompletesTest =
    init
      .then(materialize0)
      .then(triggerAbort)
      .then(releaseLock)
      .then(bugAbortCompletes)
      .expect(not(terminationMatchesSignal) and not(invariant))

  run bugShutdownFailsTest =
    init
      .then(materialize0)
      .then(triggerShutdown)
      .then(releaseLock)
      .then(bugShutdownFails)
      .expect(not(terminationMatchesSignal) and not(invariant))

  run bugLateMaterializeRunsTest =
    init
      .then(triggerShutdown)
      .then(releaseLock)
      .then(bugLateMaterializeRuns)
      .expect(not(signaledRunningFlowIsNotified) and not(invariant))

  run bugSnapshotMissesListenerTest =
    init
      .then(materialize0)
      .then(materialize1)
      .then(bugSnapshotMissesListener)
      .expect(not(signaledRunningFlowIsNotified) and not(invariant))

  run bugDeliverToStoppedFlowTest =
    init
      .then(materialize0)
      .then(triggerShutdown)
      .then(releaseLock)
      .then(finishNormally0)
      .then(bugDeliverToStoppedFlow)
      .expect(not(terminalTransitionAtMostOnce) and not(invariant))

  run bugDeliverUnderLockTest =
    init
      .then(materialize0)
      .then(triggerShutdown)
      .then(bugDeliverUnderLock)
      .expect(not(noCallbackUnderLock) and not(invariant))

  run bugDropUnstartedKeepsListenerTest =
    init
      .then(createUnstarted0)
      .then(bugDropUnstartedKeepsListener)
      .expect(not(registeredListenerHasStage) and not(invariant))

  run bugWrongSignalQueryTest =
    init
      .then(materialize0)
      .then(triggerShutdown)
      .then(releaseLock)
      .then(bugWrongSignalQuery)
      .expect(not(queriedSignalMatchesSignal) and not(invariant))

  run unstartedFlowStartedAfterShutdownTerminatesTest =
    init
      .then(createUnstarted0)
      .then(triggerShutdown)
      .then(releaseLock)
      .then(startUnstarted0)
      .expect(invariant and st.f0 == 2 and not(st.reg0) and st.term0 == 1)
}
