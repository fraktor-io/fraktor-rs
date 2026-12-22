// SPDX-License-Identifier: Apache-2.0
// spec-kind: interface
// Clean-room Quint specification of Flow.monitor (FlowMonitor) and
// Flow.watchTermination (TerminationWatcher)
// (Pekko v2.0.0, commit 9fbd2283b1cf701c90a1223bf621942c191db61f).
//
// Sources:
//   - stream/src/main/scala/org/apache/pekko/stream/impl/fusing/GraphStages.scala:134-180 (TerminationWatcher)
//   - stream/src/main/scala/org/apache/pekko/stream/impl/fusing/GraphStages.scala:182-242 (MonitorFlow)
//   - stream/src/main/scala/org/apache/pekko/stream/FlowMonitor.scala:25-77
//
// One stage carrying both a monitor and a termination future.
//
// Rust-specific abnormal transitions (owner approval 2026-12-10):
//   (1) deferred: the terminal signal sets the results before the stage's
//       postStop runs; postStop must not overwrite them.
//   (2) Drop: a stage stopped without any terminal signal (abrupt termination,
//       materializer shutdown) still fails the future and the monitor.
//   (3) re-entry: a callback attached to the termination future runs only after
//       the future holds its result, so reading it from the callback is safe.
module monitor_watch_termination {
  // phase:   0 = running, 1 = upstream finished,
  //          2 = downstream cancelled with a NonFailureCancellation cause,
  //          3 = downstream cancelled with any other cause, 4 = upstream failed,
  //          5 = stopped abruptly
  // monitor: 0 = Initialized, 1 = Received, 2 = Finished, 3 = Failed
  // watch:   0 = pending, 1 = Success(Done), 2 = Failure
  type State = {
    phase: int, stopped: bool, monitor: int, watch: int, watchSets: int,
    elems: int, inCallback: bool, callbackRuns: int,
  }

  var st: State

  pure val initial: State = {
    phase: 0, stopped: false, monitor: 0, watch: 0, watchSets: 0,
    elems: 0, inCallback: false, callbackRuns: 0,
  }

  action init: bool = st' = initial

  // GraphStages.scala:199-203 — every element (a StreamState message too) is
  // recorded as Received.
  action receive: bool = all {
    st.phase == 0, st.elems < 2,
    st' = { ...st, elems: st.elems + 1, monitor: 1 },
  }

  action terminate(phase: int, monitor: int, watch: int): bool =
    st' = { ...st, phase: phase, monitor: monitor, watch: watch, watchSets: st.watchSets + 1 }

  // GraphStages.scala:146-149, :205-208
  action upstreamFinish: bool = all { st.phase == 0, terminate(1, 2, 1) }

  // GraphStages.scala:158-166, :217-220 — NonFailureCancellation succeeds.
  action downstreamCancel: bool = all { st.phase == 0, terminate(2, 2, 1) }

  // GraphStages.scala:158-166, :217-220 — a cause other than NonFailureCancellation fails the future
  // while the monitor still reports Finished.
  action downstreamCancelWithCause: bool = all { st.phase == 0, terminate(3, 2, 2) }

  // GraphStages.scala:151-154, :210-213
  action upstreamFail: bool = all { st.phase == 0, terminate(4, 3, 2) }

  // GraphStages.scala:168-170, :222-227 — postStop after a terminal signal
  // leaves the results as they are.
  action postStop: bool = all {
    st.phase != 0, st.phase != 5, not(st.stopped),
    st' = { ...st, stopped: true },
  }

  // GraphStages.scala:168-170, :222-227 — postStop without a terminal signal
  // fails the future and the monitor with AbruptStageTerminationException.
  action abruptTermination: bool = all {
    st.phase == 0,
    st' = { ...st, phase: 5, stopped: true, monitor: 3, watch: 2, watchSets: st.watchSets + 1 },
  }

  // A callback attached to the termination future runs once it is completed.
  action invokeWatchCallback: bool = all {
    st.watch != 0, not(st.inCallback), st.callbackRuns == 0,
    st' = { ...st, inCallback: true, callbackRuns: 1 },
  }

  action exitWatchCallback: bool = all {
    st.inCallback,
    st' = { ...st, inCallback: false },
  }

  action idle: bool = st' = st

  action step: bool = any {
    receive,
    upstreamFinish,
    downstreamCancel,
    downstreamCancelWithCause,
    upstreamFail,
    postStop,
    abruptTermination,
    invokeWatchCallback,
    exitWatchCallback,
    idle,
  }

  // --- Invariants ---
  val monitorMatchesPhase = and {
    st.phase == 0 implies (st.monitor == (if (st.elems == 0) 0 else 1)),
    (st.phase == 1 or st.phase == 2 or st.phase == 3) implies st.monitor == 2,
    (st.phase == 4 or st.phase == 5) implies st.monitor == 3,
  }
  val watchMatchesPhase = and {
    st.phase == 0 implies st.watch == 0,
    (st.phase == 1 or st.phase == 2) implies st.watch == 1,
    (st.phase == 3 or st.phase == 4 or st.phase == 5) implies st.watch == 2,
  }
  val watchCompletedOnce = st.watchSets <= 1
  val callbackSeesCompletedFuture = st.inCallback implies st.watch != 0

  val invariant = and {
    monitorMatchesPhase,
    watchMatchesPhase,
    watchCompletedOnce,
    callbackSeesCompletedFuture,
  }

  // --- Negative-control bug actions ---
  // postStop reports Failed although the stream already finished.
  action bugPostStopOverwritesMonitor: bool = all {
    st.phase == 1, not(st.stopped),
    st' = { ...st, stopped: true, monitor: 3 },
  }

  // An element leaves the monitor at Initialized.
  action bugReceiveKeepsInitialized: bool = all {
    st.phase == 0, st.elems < 2,
    st' = { ...st, elems: st.elems + 1 },
  }

  // Upstream failure reports Finished instead of Failed.
  action bugFailureReportsFinished: bool = all { st.phase == 0, terminate(4, 2, 2) }

  // Upstream finish fails the termination future.
  action bugFinishFailsWatch: bool = all { st.phase == 0, terminate(1, 2, 2) }

  // A cancellation whose cause is not NonFailureCancellation completes the future successfully.
  action bugCancelCauseCompletesSuccess: bool = all { st.phase == 0, terminate(3, 2, 1) }

  // An abrupt stop leaves the future pending forever.
  action bugAbruptLeavesWatchPending: bool = all {
    st.phase == 0,
    st' = { ...st, phase: 5, stopped: true, monitor: 3 },
  }

  // postStop completes the future a second time.
  action bugPostStopRecompletesWatch: bool = all {
    st.phase != 0, not(st.stopped),
    st' = { ...st, stopped: true, watch: 2, watchSets: st.watchSets + 1 },
  }

  // The callback is notified before the result is stored.
  action bugNotifyBeforeComplete: bool = all {
    st.phase == 0, st.watch == 0, not(st.inCallback),
    st' = { ...st, inCallback: true, callbackRuns: 1 },
  }

  action mutantStep: bool = any { step, bugAbruptLeavesWatchPending }

  // --- Positive witness runs ---
  run emptyStreamInitializedTest =
    init
      .then(idle)
      .expect(and { invariant, st.monitor == 0, st.watch == 0 })

  run receiveThenFinishTest =
    init
      .then(receive)
      .then(receive)
      .then(upstreamFinish)
      .then(invokeWatchCallback)
      .then(exitWatchCallback)
      .then(postStop)
      .expect(and { invariant, st.monitor == 2, st.watch == 1, st.stopped })

  run downstreamCancelTest =
    init
      .then(receive)
      .then(downstreamCancel)
      .then(postStop)
      .expect(and { invariant, st.monitor == 2, st.watch == 1 })

  run downstreamCancelWithCauseTest =
    init
      .then(downstreamCancelWithCause)
      .then(postStop)
      .expect(and { invariant, st.monitor == 2, st.watch == 2 })

  run upstreamFailureTest =
    init
      .then(receive)
      .then(upstreamFail)
      .then(invokeWatchCallback)
      .then(postStop)
      .then(exitWatchCallback)
      .expect(and { invariant, st.monitor == 3, st.watch == 2 })

  run abruptTerminationTest =
    init
      .then(receive)
      .then(abruptTermination)
      .then(invokeWatchCallback)
      .then(exitWatchCallback)
      .expect(and { invariant, st.monitor == 3, st.watch == 2, st.watchSets == 1 })

  // --- Negative-control runs ---
  run bugPostStopOverwritesMonitorTest =
    init
      .then(upstreamFinish)
      .then(bugPostStopOverwritesMonitor)
      .expect(not(monitorMatchesPhase) and not(invariant))

  run bugReceiveKeepsInitializedTest =
    init
      .then(bugReceiveKeepsInitialized)
      .expect(not(monitorMatchesPhase) and not(invariant))

  run bugFailureReportsFinishedTest =
    init
      .then(bugFailureReportsFinished)
      .expect(not(monitorMatchesPhase) and not(invariant))

  run bugFinishFailsWatchTest =
    init
      .then(bugFinishFailsWatch)
      .expect(not(watchMatchesPhase) and not(invariant))

  run bugCancelCauseCompletesSuccessTest =
    init
      .then(bugCancelCauseCompletesSuccess)
      .expect(not(watchMatchesPhase) and not(invariant))

  run bugAbruptLeavesWatchPendingTest =
    init
      .then(bugAbruptLeavesWatchPending)
      .expect(not(watchMatchesPhase) and not(invariant))

  run bugPostStopRecompletesWatchTest =
    init
      .then(upstreamFail)
      .then(bugPostStopRecompletesWatch)
      .expect(not(watchCompletedOnce) and not(invariant))

  run bugNotifyBeforeCompleteTest =
    init
      .then(bugNotifyBeforeComplete)
      .expect(not(callbackSeesCompletedFuture) and not(invariant))
}
