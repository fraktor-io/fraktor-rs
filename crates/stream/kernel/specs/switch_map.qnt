// SPDX-License-Identifier: Apache-2.0
// spec-kind: interface
// Clean-room Quint specification of Flow.switchMap (impl.fusing.Switch)
// (Pekko v2.0.0, commit 9fbd2283b1cf701c90a1223bf621942c191db61f).
//
// Sources:
//   - stream/src/main/scala/org/apache/pekko/stream/impl/fusing/Switch.scala:40-135
//   - stream/src/main/scala/org/apache/pekko/stream/scaladsl/Flow.scala:2898
//   - stream/src/main/scala/org/apache/pekko/stream/stage/GraphStage.scala:1713 (SubSinkInlet)
//
// Rust-specific abnormal transitions (owner approval 2026-12-10):
//   (1) deferred: an element pushed by the current substream waits in the
//       sub-inlet until downstream pulls; a cancelled substream may still have
//       an element or a completion in flight.
//   (2) Drop: events of a cancelled substream that arrive after the switch are
//       dropped and never reach downstream.
//   (3) re-entry: a completion of the cancelled substream that arrives while the
//       stage switches must not remove the new current substream.
module switch_map {
  pure val MAX_GEN = 3
  pure val BOUND = 3

  // stage: 0 = running, 1 = completed, 2 = failed, 3 = cancelled by downstream
  type State = {
    stage: int, upClosed: bool, inPulled: bool,
    gen: int, curActive: bool, subAvail: bool, subClosed: bool, liveSubs: int,
    demand: bool, emitted: int, staleEvents: int, emittedStale: int,
  }

  var st: State

  // Switch.scala:54-57 — preStart pulls the main upstream.
  pure val initial: State = {
    stage: 0, upClosed: false, inPulled: true,
    gen: 0, curActive: false, subAvail: false, subClosed: false, liveSubs: 0,
    demand: false, emitted: 0, staleEvents: 0, emittedStale: 0,
  }

  action init: bool = st' = initial

  // Switch.scala:59-63, :86-95, :122-129 — a new source cancels the current
  // substream, switches to the new one and pulls main again.
  action mainPush: bool = all {
    st.stage == 0, not(st.upClosed), st.inPulled, st.gen < MAX_GEN,
    st' = { ...st, gen: st.gen + 1, curActive: true, subAvail: false, subClosed: false, liveSubs: 1,
            staleEvents: if (st.curActive and st.staleEvents < 2) st.staleEvents + 1 else st.staleEvents },
  }

  // Switch.scala:89-91 — an empty source cancels the current one and switches to nothing.
  action mainPushEmpty: bool = all {
    st.stage == 0, not(st.upClosed), st.inPulled,
    st' = { ...st, curActive: false, subAvail: false, subClosed: false, liveSubs: 0,
            staleEvents: if (st.curActive and st.staleEvents < 2) st.staleEvents + 1 else st.staleEvents },
  }

  // Switch.scala:99-105 — a sub element goes downstream at once if pulled, else waits.
  action subPush: bool = all {
    st.stage == 0, st.curActive, not(st.subAvail), not(st.subClosed), st.emitted < BOUND,
    st' = if (st.demand) { ...st, emitted: st.emitted + 1, demand: false }
          else { ...st, subAvail: true },
  }

  pure def removeCurrent(s: State): State =
    { ...s, curActive: false, subAvail: false, subClosed: false, liveSubs: 0,
      stage: if (s.upClosed) 1 else s.stage }

  // Switch.scala:67-84 — onPull emits the waiting element; a closed sub is then removed.
  action downstreamPull: bool = all {
    st.stage == 0, not(st.demand), st.emitted < BOUND,
    st' = if (st.subAvail and st.subClosed) removeCurrent({ ...st, emitted: st.emitted + 1 })
          else if (st.subAvail) { ...st, emitted: st.emitted + 1, subAvail: false }
          else { ...st, demand: true },
  }

  // Switch.scala:107-109, :117-120 — the current sub finishing is removed once
  // its last element is out; the stage completes if main is closed.
  action subFinish: bool = all {
    st.stage == 0, st.curActive, not(st.subClosed),
    st' = if (st.subAvail) { ...st, subClosed: true } else removeCurrent(st),
  }

  // Switch.scala:65 — main finishing completes only without a current sub.
  action mainFinish: bool = all {
    st.stage == 0, not(st.upClosed),
    st' = if (st.curActive) { ...st, upClosed: true, inPulled: false }
          else { ...st, upClosed: true, inPulled: false, stage: 1 },
  }

  // Switch.scala:131 — failure of main or of the sub, or downstream cancel,
  // stops the stage; postStop cancels the current substream.
  action stopStage(kind: int): bool =
    st' = { ...st, stage: kind, curActive: false, subAvail: false, liveSubs: 0, inPulled: false }

  action mainFail: bool = all { st.stage == 0, stopStage(2) }

  // GraphStage.scala:1713 — SubSinkInlet ignores a failure that arrives after completion.
  action subFail: bool = all { st.stage == 0, st.curActive, not(st.subClosed), stopStage(2) }

  action downstreamCancel: bool = all { st.stage == 0, stopStage(3) }

  // An element or completion of a cancelled substream arrives late and is dropped.
  action staleEventDropped: bool = all {
    st.staleEvents > 0,
    st' = { ...st, staleEvents: st.staleEvents - 1 },
  }

  action idle: bool = st' = st

  action step: bool = any {
    mainPush,
    mainPushEmpty,
    subPush,
    downstreamPull,
    subFinish,
    mainFinish,
    mainFail,
    subFail,
    downstreamCancel,
    staleEventDropped,
    idle,
  }

  // --- Invariants ---
  val singleLiveSubstream = st.liveSubs <= 1 and (st.liveSubs == (if (st.curActive) 1 else 0))
  val noStaleEmission = st.emittedStale == 0
  val completesOnlyAfterLastSubstream = st.stage == 1 implies (st.upClosed and not(st.curActive))
  val stoppedCancelsSubstream = st.stage != 0 implies st.liveSubs == 0
  val neverBackpressuresUpstream = (st.stage == 0 and not(st.upClosed)) implies st.inPulled

  val invariant = and {
    singleLiveSubstream,
    noStaleEmission,
    completesOnlyAfterLastSubstream,
    stoppedCancelsSubstream,
    neverBackpressuresUpstream,
  }

  // --- Negative-control bug actions ---
  // Switching keeps the previous substream running.
  action bugSwitchKeepsPrevious: bool = all {
    st.stage == 0, not(st.upClosed), st.curActive, st.gen < MAX_GEN,
    st' = { ...st, gen: st.gen + 1, liveSubs: st.liveSubs + 1 },
  }

  // A late element of a cancelled substream is emitted downstream.
  action bugEmitStaleElement: bool = all {
    st.staleEvents > 0, st.demand,
    st' = { ...st, staleEvents: st.staleEvents - 1, demand: false,
            emitted: st.emitted + 1, emittedStale: st.emittedStale + 1 },
  }

  // Main finishing completes the stage while the last substream is active.
  action bugCompleteWithActiveSubstream: bool = all {
    st.stage == 0, st.curActive,
    st' = { ...st, upClosed: true, inPulled: false, stage: 1 },
  }

  // A failure stops the stage without cancelling the current substream.
  action bugFailWithoutCancel: bool = all {
    st.stage == 0, st.curActive,
    st' = { ...st, stage: 2, inPulled: false },
  }

  // Switching forgets to pull main again.
  action bugNoRepullAfterSwitch: bool = all {
    st.stage == 0, not(st.upClosed), st.inPulled, st.gen < MAX_GEN,
    st' = { ...st, gen: st.gen + 1, curActive: true, liveSubs: 1, inPulled: false },
  }

  // A late completion of the cancelled substream drops the current one from
  // tracking while it keeps running.
  action bugStaleFinishRemovesCurrent: bool = all {
    st.staleEvents > 0, st.curActive,
    st' = { ...st, staleEvents: st.staleEvents - 1, curActive: false },
  }

  action mutantStep: bool = any { step, bugSwitchKeepsPrevious }

  // --- Positive witness runs ---
  run lastSubstreamCompletesStageTest =
    init
      .then(mainPush)
      .then(downstreamPull)
      .then(subPush)
      .then(mainFinish)
      .then(subPush)
      .then(subFinish)
      .then(downstreamPull)
      .expect(and { invariant, st.stage == 1, st.emitted == 2 })

  run switchCancelsPreviousTest =
    init
      .then(mainPush)
      .then(subPush)
      .then(mainPush)
      .then(staleEventDropped)
      .then(downstreamPull)
      .then(subPush)
      .expect(and { invariant, st.gen == 2, st.emitted == 1, st.liveSubs == 1, st.staleEvents == 0 })

  run emptySourceSwitchTest =
    init
      .then(mainPush)
      .then(mainPushEmpty)
      .then(mainFinish)
      .expect(and { invariant, st.stage == 1, st.liveSubs == 0 })

  run mainFailureCancelsSubstreamTest =
    init
      .then(mainPush)
      .then(subPush)
      .then(mainFail)
      .expect(and { invariant, st.stage == 2, st.liveSubs == 0 })

  run substreamFailureBubblesUpTest =
    init
      .then(mainPush)
      .then(subFail)
      .expect(and { invariant, st.stage == 2, st.liveSubs == 0 })

  run downstreamCancelCancelsSubstreamTest =
    init
      .then(mainPush)
      .then(downstreamCancel)
      .expect(and { invariant, st.stage == 3, st.liveSubs == 0 })

  run staleCompletionKeepsCurrentTest =
    init
      .then(mainPush)
      .then(mainPush)
      .then(staleEventDropped)
      .then(mainFinish)
      .then(subFinish)
      .expect(and { invariant, st.stage == 1, st.gen == 2 })

  // --- Negative-control runs ---
  run bugSwitchKeepsPreviousTest =
    init
      .then(mainPush)
      .then(bugSwitchKeepsPrevious)
      .expect(not(singleLiveSubstream) and not(invariant))

  run bugEmitStaleElementTest =
    init
      .then(mainPush)
      .then(mainPush)
      .then(downstreamPull)
      .then(bugEmitStaleElement)
      .expect(not(noStaleEmission) and not(invariant))

  run bugCompleteWithActiveSubstreamTest =
    init
      .then(mainPush)
      .then(bugCompleteWithActiveSubstream)
      .expect(not(completesOnlyAfterLastSubstream) and not(invariant))

  run bugFailWithoutCancelTest =
    init
      .then(mainPush)
      .then(bugFailWithoutCancel)
      .expect(not(stoppedCancelsSubstream) and not(invariant))

  run bugNoRepullAfterSwitchTest =
    init
      .then(bugNoRepullAfterSwitch)
      .expect(not(neverBackpressuresUpstream) and not(invariant))

  run bugStaleFinishRemovesCurrentTest =
    init
      .then(mainPush)
      .then(mainPush)
      .then(bugStaleFinishRemovesCurrent)
      .expect(not(singleLiveSubstream) and not(invariant))
}
