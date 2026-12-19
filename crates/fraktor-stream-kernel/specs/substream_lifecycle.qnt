// SPDX-License-Identifier: Apache-2.0
// spec-kind: impl
// Clean-room Quint specification of SubSink / SubSource / SubSinkInlet / SubSourceOutlet
// lifecycle, pre-materialization command buffering, subscription timeout (including late
// subscription after timeout), parent shutdown delegation, and Rust 3-perspective abnormal
// transitions (in-flight, unexecuted Drop, re-entry)
// (Pekko v2.0.0, commit 9fbd2283b1cf701c90a1223bf621942c191db61f).
//
// The lifecycle replay reads sinkState from SubSinkPhase and srcState from SubSourcePhase.
//
// Sources:
//   - stream/src/main/scala/org/apache/pekko/stream/impl/fusing/StreamOfStreams.scala:777-977
//   - stream/src/main/scala/org/apache/pekko/stream/stage/GraphStage.scala:1703-1868
module substream_lifecycle {
  // SubSink state codes (StreamOfStreams.scala:777-801):
  // 0 = Uninitialized, 1 = RequestOneScheduledBeforeMat, 2 = CancelScheduledBeforeMat, 3 = Materialized
  pure val SINK_UNINIT = 0
  pure val SINK_REQ_PENDING = 1
  pure val SINK_CANCEL_PENDING = 2
  pure val SINK_MATERIALIZED = 3

  // SubSource status codes (StreamOfStreams.scala:905-958):
  // 0 = Uninitialized, 1 = Materialized, 2 = CompletedBeforeMat, 3 = FailedBeforeMat, 4 = TimedOut
  pure val SRC_UNINIT = 0
  pure val SRC_MATERIALIZED = 1
  pure val SRC_COMPLETED = 2
  pure val SRC_FAILED = 3
  pure val SRC_TIMED_OUT = 4

  // Pure domain decision: SubSink command transition before materialization
  // StreamOfStreams.scala:822-842
  // cmd: 1 = RequestOne, 2 = Cancel
  // Returns next state, or -1 if illegal (e.g. duplicate RequestOne or RequestOne after Cancel)
  pure def nextSubSinkState(cur: int, cmd: int): int =
    if (cur == SINK_MATERIALIZED) SINK_MATERIALIZED
    else if (cur == SINK_UNINIT and cmd == 1) SINK_REQ_PENDING
    else if (cur == SINK_UNINIT and cmd == 2) SINK_CANCEL_PENDING
    else if (cur == SINK_REQ_PENDING and cmd == 2) SINK_CANCEL_PENDING
    else if (cur == SINK_CANCEL_PENDING and cmd == 2) SINK_CANCEL_PENDING
    else -1

  // Pure domain decision: SubSource terminal first-wins rule
  // StreamOfStreams.scala:912-938
  // event: 2 = Complete, 3 = Fail, 4 = Timeout
  pure def nextSubSourceTerminal(cur: int, ev: int): int =
    if (cur == SRC_UNINIT) ev
    else cur

  var sinkState: int
  var sinkMatCount: int
  var sinkDoubleMatFailed: bool
  var sinkPendingDelivered: bool
  var sinkInletClosed: bool

  var srcState: int
  var srcMatCount: int
  var srcDoubleMatFailed: bool
  var srcTimeoutDeliveredOnMat: bool
  var srcOutletClosed: bool

  // Rust abnormal-transition state:
  // (1) in-flight async callback dispatched before closed
  var inFlightCallbacks: int
  // (2) parent stage terminated (complete / cancel / fail) -> children must close
  var parentTerminated: bool
  // (3) real callback delivery & re-entry observation counters
  var deliveredWhileOpenCount: int
  var deliveredWhileClosedCount: int
  var reentrantCloseHandled: bool

  action init: bool = all {
    sinkState' = SINK_UNINIT,
    sinkMatCount' = 0,
    sinkDoubleMatFailed' = false,
    sinkPendingDelivered' = false,
    sinkInletClosed' = false,
    srcState' = SRC_UNINIT,
    srcMatCount' = 0,
    srcDoubleMatFailed' = false,
    srcTimeoutDeliveredOnMat' = false,
    srcOutletClosed' = false,
    inFlightCallbacks' = 0,
    parentTerminated' = false,
    deliveredWhileOpenCount' = 0,
    deliveredWhileClosedCount' = 0,
    reentrantCloseHandled' = false,
  }

  // StreamOfStreams.scala:817-828 — schedule RequestOne before SubSink materialization (perspective 1: deferred)
  action subSinkScheduleRequestBeforeMat: bool = all {
    not(parentTerminated),
    not(sinkInletClosed),
    sinkState == SINK_UNINIT,
    sinkState' = nextSubSinkState(sinkState, 1),
    sinkMatCount' = sinkMatCount,
    sinkDoubleMatFailed' = sinkDoubleMatFailed,
    sinkPendingDelivered' = sinkPendingDelivered,
    sinkInletClosed' = sinkInletClosed,
    srcState' = srcState,
    srcMatCount' = srcMatCount,
    srcDoubleMatFailed' = srcDoubleMatFailed,
    srcTimeoutDeliveredOnMat' = srcTimeoutDeliveredOnMat,
    srcOutletClosed' = srcOutletClosed,
    inFlightCallbacks' = inFlightCallbacks,
    parentTerminated' = parentTerminated,
    deliveredWhileOpenCount' = deliveredWhileOpenCount,
    deliveredWhileClosedCount' = deliveredWhileClosedCount,
    reentrantCloseHandled' = reentrantCloseHandled,
  }

  // StreamOfStreams.scala:829-835 — Cancel overrides pending RequestOne (and is idempotent on Cancel)
  action subSinkCancelBeforeMat: bool = all {
    not(parentTerminated),
    sinkState == SINK_UNINIT or sinkState == SINK_REQ_PENDING or sinkState == SINK_CANCEL_PENDING,
    sinkState' = nextSubSinkState(sinkState, 2),
    sinkMatCount' = sinkMatCount,
    sinkDoubleMatFailed' = sinkDoubleMatFailed,
    sinkPendingDelivered' = sinkPendingDelivered,
    sinkInletClosed' = true,
    srcState' = srcState,
    srcMatCount' = srcMatCount,
    srcDoubleMatFailed' = srcDoubleMatFailed,
    srcTimeoutDeliveredOnMat' = srcTimeoutDeliveredOnMat,
    srcOutletClosed' = srcOutletClosed,
    inFlightCallbacks' = inFlightCallbacks,
    parentTerminated' = parentTerminated,
    deliveredWhileOpenCount' = deliveredWhileOpenCount,
    deliveredWhileClosedCount' = deliveredWhileClosedCount,
    reentrantCloseHandled' = reentrantCloseHandled,
  }

  // StreamOfStreams.scala:858-884 — SubSink preStart delivers pending command once and transitions to Materialized
  action subSinkMaterialize: bool = all {
    not(parentTerminated),
    sinkState != SINK_MATERIALIZED,
    sinkState' = SINK_MATERIALIZED,
    sinkMatCount' = sinkMatCount + 1,
    sinkDoubleMatFailed' = sinkDoubleMatFailed,
    sinkPendingDelivered' = (sinkState == SINK_REQ_PENDING or sinkState == SINK_CANCEL_PENDING),
    sinkInletClosed' = (sinkInletClosed or sinkState == SINK_CANCEL_PENDING),
    srcState' = srcState,
    srcMatCount' = srcMatCount,
    srcDoubleMatFailed' = srcDoubleMatFailed,
    srcTimeoutDeliveredOnMat' = srcTimeoutDeliveredOnMat,
    srcOutletClosed' = srcOutletClosed,
    inFlightCallbacks' = inFlightCallbacks,
    parentTerminated' = parentTerminated,
    deliveredWhileOpenCount' = deliveredWhileOpenCount,
    deliveredWhileClosedCount' = deliveredWhileClosedCount,
    reentrantCloseHandled' = reentrantCloseHandled,
  }

  // StreamOfStreams.scala:873-875 — second materialization of SubSink fails with IllegalStateException
  action subSinkSecondMaterializeFails: bool = all {
    sinkState == SINK_MATERIALIZED,
    not(sinkDoubleMatFailed),
    sinkState' = sinkState,
    sinkMatCount' = sinkMatCount,
    sinkDoubleMatFailed' = true,
    sinkPendingDelivered' = sinkPendingDelivered,
    sinkInletClosed' = sinkInletClosed,
    srcState' = srcState,
    srcMatCount' = srcMatCount,
    srcDoubleMatFailed' = srcDoubleMatFailed,
    srcTimeoutDeliveredOnMat' = srcTimeoutDeliveredOnMat,
    srcOutletClosed' = srcOutletClosed,
    inFlightCallbacks' = inFlightCallbacks,
    parentTerminated' = parentTerminated,
    deliveredWhileOpenCount' = deliveredWhileOpenCount,
    deliveredWhileClosedCount' = deliveredWhileClosedCount,
    reentrantCloseHandled' = reentrantCloseHandled,
  }

  // StreamOfStreams.scala:949-967 — SubSource first materialization transitions Uninitialized -> Materialized
  action subSourceMaterialize: bool = all {
    not(parentTerminated),
    not(srcOutletClosed),
    srcState == SRC_UNINIT,
    sinkState' = sinkState,
    sinkMatCount' = sinkMatCount,
    sinkDoubleMatFailed' = sinkDoubleMatFailed,
    sinkPendingDelivered' = sinkPendingDelivered,
    sinkInletClosed' = sinkInletClosed,
    srcState' = SRC_MATERIALIZED,
    srcMatCount' = srcMatCount + 1,
    srcDoubleMatFailed' = srcDoubleMatFailed,
    srcTimeoutDeliveredOnMat' = srcTimeoutDeliveredOnMat,
    srcOutletClosed' = srcOutletClosed,
    inFlightCallbacks' = inFlightCallbacks,
    parentTerminated' = parentTerminated,
    deliveredWhileOpenCount' = deliveredWhileOpenCount,
    deliveredWhileClosedCount' = deliveredWhileClosedCount,
    reentrantCloseHandled' = reentrantCloseHandled,
  }

  // StreamOfStreams.scala:953 & SubstreamSubscriptionTimeoutSpec.scala:65-72 —
  // late initial materialization after timeout delivers SubscriptionTimeoutException without binding callback
  action subSourceMaterializeAfterTimeout: bool = all {
    srcState == SRC_TIMED_OUT,
    not(srcTimeoutDeliveredOnMat),
    sinkState' = sinkState,
    sinkMatCount' = sinkMatCount,
    sinkDoubleMatFailed' = sinkDoubleMatFailed,
    sinkPendingDelivered' = sinkPendingDelivered,
    sinkInletClosed' = sinkInletClosed,
    srcState' = srcState,
    srcMatCount' = srcMatCount,
    srcDoubleMatFailed' = srcDoubleMatFailed,
    srcTimeoutDeliveredOnMat' = true,
    srcOutletClosed' = srcOutletClosed,
    inFlightCallbacks' = inFlightCallbacks,
    parentTerminated' = parentTerminated,
    deliveredWhileOpenCount' = deliveredWhileOpenCount,
    deliveredWhileClosedCount' = deliveredWhileClosedCount,
    reentrantCloseHandled' = reentrantCloseHandled,
  }

  // StreamOfStreams.scala:954-956 — second materialization of SubSource fails with IllegalStateException
  action subSourceSecondMaterializeFails: bool = all {
    srcState == SRC_MATERIALIZED,
    not(srcDoubleMatFailed),
    sinkState' = sinkState,
    sinkMatCount' = sinkMatCount,
    sinkDoubleMatFailed' = sinkDoubleMatFailed,
    sinkPendingDelivered' = sinkPendingDelivered,
    sinkInletClosed' = sinkInletClosed,
    srcState' = srcState,
    srcMatCount' = srcMatCount,
    srcDoubleMatFailed' = true,
    srcTimeoutDeliveredOnMat' = srcTimeoutDeliveredOnMat,
    srcOutletClosed' = srcOutletClosed,
    inFlightCallbacks' = inFlightCallbacks,
    parentTerminated' = parentTerminated,
    deliveredWhileOpenCount' = deliveredWhileOpenCount,
    deliveredWhileClosedCount' = deliveredWhileClosedCount,
    reentrantCloseHandled' = reentrantCloseHandled,
  }

  // Failure and subscription timeout both close an unmaterialized outlet.
  action closeBeforeMaterialization(outcome: int): bool = all {
    not(parentTerminated),
    srcState == SRC_UNINIT,
    sinkState' = sinkState,
    sinkMatCount' = sinkMatCount,
    sinkDoubleMatFailed' = sinkDoubleMatFailed,
    sinkPendingDelivered' = sinkPendingDelivered,
    sinkInletClosed' = sinkInletClosed,
    srcState' = nextSubSourceTerminal(srcState, outcome),
    srcMatCount' = srcMatCount,
    srcDoubleMatFailed' = srcDoubleMatFailed,
    srcTimeoutDeliveredOnMat' = srcTimeoutDeliveredOnMat,
    srcOutletClosed' = true,
    inFlightCallbacks' = inFlightCallbacks,
    parentTerminated' = parentTerminated,
    deliveredWhileOpenCount' = deliveredWhileOpenCount,
    deliveredWhileClosedCount' = deliveredWhileClosedCount,
    reentrantCloseHandled' = reentrantCloseHandled,
  }

  // StreamOfStreams.scala:933-937 & GraphStage.scala:1811-1812
  action subSourceSubscriptionTimeout: bool = closeBeforeMaterialization(SRC_TIMED_OUT)
  action subSourceFailBeforeMat: bool = closeBeforeMaterialization(SRC_FAILED)
  action bugFailureAsCompletion: bool = closeBeforeMaterialization(SRC_COMPLETED)

  // Perspective 1: enqueue in-flight async callback while SubSourceOutlet is open
  action enqueueInFlightCallback: bool = all {
    not(parentTerminated),
    not(srcOutletClosed),
    inFlightCallbacks < 2,
    sinkState' = sinkState,
    sinkMatCount' = sinkMatCount,
    sinkDoubleMatFailed' = sinkDoubleMatFailed,
    sinkPendingDelivered' = sinkPendingDelivered,
    sinkInletClosed' = sinkInletClosed,
    srcState' = srcState,
    srcMatCount' = srcMatCount,
    srcDoubleMatFailed' = srcDoubleMatFailed,
    srcTimeoutDeliveredOnMat' = srcTimeoutDeliveredOnMat,
    srcOutletClosed' = srcOutletClosed,
    inFlightCallbacks' = inFlightCallbacks + 1,
    parentTerminated' = parentTerminated,
    deliveredWhileOpenCount' = deliveredWhileOpenCount,
    deliveredWhileClosedCount' = deliveredWhileClosedCount,
    reentrantCloseHandled' = reentrantCloseHandled,
  }

  // Perspective 1: deliver in-flight callback to SubSourceOutlet;
  // GraphStage.scala:1792, 1797 — delivers to handler iff not(srcOutletClosed), otherwise drops cleanly
  action deliverInFlightCallbackSafe: bool = all {
    inFlightCallbacks > 0,
    sinkState' = sinkState,
    sinkMatCount' = sinkMatCount,
    sinkDoubleMatFailed' = sinkDoubleMatFailed,
    sinkPendingDelivered' = sinkPendingDelivered,
    sinkInletClosed' = sinkInletClosed,
    srcState' = srcState,
    srcMatCount' = srcMatCount,
    srcDoubleMatFailed' = srcDoubleMatFailed,
    srcTimeoutDeliveredOnMat' = srcTimeoutDeliveredOnMat,
    srcOutletClosed' = srcOutletClosed,
    inFlightCallbacks' = inFlightCallbacks - 1,
    parentTerminated' = parentTerminated,
    deliveredWhileOpenCount' = if (not(srcOutletClosed)) (deliveredWhileOpenCount + 1) else deliveredWhileOpenCount,
    deliveredWhileClosedCount' = deliveredWhileClosedCount,
    reentrantCloseHandled' = reentrantCloseHandled,
  }

  // Perspective 3: handler closes SubSourceOutlet re-entrantly during callback execution;
  // subsequent queued callbacks observe srcOutletClosed == true and are dropped without delivery
  action reentrantCallbackCloseOutlet: bool = all {
    not(parentTerminated),
    not(srcOutletClosed),
    inFlightCallbacks > 0,
    sinkState' = sinkState,
    sinkMatCount' = sinkMatCount,
    sinkDoubleMatFailed' = sinkDoubleMatFailed,
    sinkPendingDelivered' = sinkPendingDelivered,
    sinkInletClosed' = sinkInletClosed,
    srcState' = nextSubSourceTerminal(srcState, SRC_COMPLETED),
    srcMatCount' = srcMatCount,
    srcDoubleMatFailed' = srcDoubleMatFailed,
    srcTimeoutDeliveredOnMat' = srcTimeoutDeliveredOnMat,
    srcOutletClosed' = true,
    inFlightCallbacks' = inFlightCallbacks - 1,
    parentTerminated' = parentTerminated,
    deliveredWhileOpenCount' = deliveredWhileOpenCount + 1,
    deliveredWhileClosedCount' = deliveredWhileClosedCount,
    reentrantCloseHandled' = true,
  }

  // Perspective 2: parent stage completes/cancels/fails -> automatically closes SubSinkInlet & SubSourceOutlet
  // and drops any unexecuted in-flight callbacks (GraphStage.scala:1729, 1806 & SubInletOutletSpec.scala:194-213)
  action parentStageTerminateClosesChildren: bool = all {
    not(parentTerminated),
    sinkState' = if (sinkState == SINK_MATERIALIZED) sinkState else nextSubSinkState(sinkState, 2),
    sinkMatCount' = sinkMatCount,
    sinkDoubleMatFailed' = sinkDoubleMatFailed,
    sinkPendingDelivered' = sinkPendingDelivered,
    sinkInletClosed' = true,
    srcState' = nextSubSourceTerminal(srcState, SRC_COMPLETED),
    srcMatCount' = srcMatCount,
    srcDoubleMatFailed' = srcDoubleMatFailed,
    srcTimeoutDeliveredOnMat' = srcTimeoutDeliveredOnMat,
    srcOutletClosed' = true,
    inFlightCallbacks' = 0,
    parentTerminated' = true,
    deliveredWhileOpenCount' = deliveredWhileOpenCount,
    deliveredWhileClosedCount' = deliveredWhileClosedCount,
    reentrantCloseHandled' = reentrantCloseHandled,
  }

  action idle: bool = all {
    sinkState' = sinkState,
    sinkMatCount' = sinkMatCount,
    sinkDoubleMatFailed' = sinkDoubleMatFailed,
    sinkPendingDelivered' = sinkPendingDelivered,
    sinkInletClosed' = sinkInletClosed,
    srcState' = srcState,
    srcMatCount' = srcMatCount,
    srcDoubleMatFailed' = srcDoubleMatFailed,
    srcTimeoutDeliveredOnMat' = srcTimeoutDeliveredOnMat,
    srcOutletClosed' = srcOutletClosed,
    inFlightCallbacks' = inFlightCallbacks,
    parentTerminated' = parentTerminated,
    deliveredWhileOpenCount' = deliveredWhileOpenCount,
    deliveredWhileClosedCount' = deliveredWhileClosedCount,
    reentrantCloseHandled' = reentrantCloseHandled,
  }

  action step: bool = any {
    subSinkScheduleRequestBeforeMat,
    subSinkCancelBeforeMat,
    subSinkMaterialize,
    subSinkSecondMaterializeFails,
    subSourceMaterialize,
    subSourceMaterializeAfterTimeout,
    subSourceSecondMaterializeFails,
    subSourceSubscriptionTimeout,
    subSourceFailBeforeMat,
    enqueueInFlightCallback,
    deliverInFlightCallbackSafe,
    reentrantCallbackCloseOutlet,
    parentStageTerminateClosesChildren,
    idle,
  }

  // --- Invariants (derived directly from real state/counters) ---
  val singleMaterializationEnforced =
    (sinkMatCount <= 1) and (srcMatCount <= 1)

  val timeoutClosesUnmaterializedSource =
    (srcState == SRC_TIMED_OUT) implies (srcOutletClosed and srcMatCount == 0)

  val parentTerminationClosesAllChildren =
    parentTerminated implies (sinkInletClosed and srcOutletClosed and inFlightCallbacks == 0)

  val noCallbackDeliveredAfterClose =
    deliveredWhileClosedCount == 0

  val invariant = and {
    singleMaterializationEnforced,
    timeoutClosesUnmaterializedSource,
    parentTerminationClosesAllChildren,
    noCallbackDeliveredAfterClose,
  }

  // --- Negative-control bug actions ---
  // Bug 1: allow second materialization of SubSource without failing (srcMatCount exceeds 1)
  action bugAllowSecondMaterialization: bool = all {
    srcState == SRC_MATERIALIZED,
    sinkState' = sinkState,
    sinkMatCount' = sinkMatCount,
    sinkDoubleMatFailed' = sinkDoubleMatFailed,
    sinkPendingDelivered' = sinkPendingDelivered,
    sinkInletClosed' = sinkInletClosed,
    srcState' = srcState,
    srcMatCount' = srcMatCount + 1,
    srcDoubleMatFailed' = false,
    srcTimeoutDeliveredOnMat' = srcTimeoutDeliveredOnMat,
    srcOutletClosed' = srcOutletClosed,
    inFlightCallbacks' = inFlightCallbacks,
    parentTerminated' = parentTerminated,
    deliveredWhileOpenCount' = deliveredWhileOpenCount,
    deliveredWhileClosedCount' = deliveredWhileClosedCount,
    reentrantCloseHandled' = reentrantCloseHandled,
  }

  // Bug 2 (Perspective 2 - Drop leak): parent terminates without closing child SubSourceOutlet
  action bugParentStopLeaksChild: bool = all {
    not(parentTerminated),
    not(srcOutletClosed),
    sinkState' = sinkState,
    sinkMatCount' = sinkMatCount,
    sinkDoubleMatFailed' = sinkDoubleMatFailed,
    sinkPendingDelivered' = sinkPendingDelivered,
    sinkInletClosed' = sinkInletClosed,
    srcState' = srcState,
    srcMatCount' = srcMatCount,
    srcDoubleMatFailed' = srcDoubleMatFailed,
    srcTimeoutDeliveredOnMat' = srcTimeoutDeliveredOnMat,
    srcOutletClosed' = false,
    inFlightCallbacks' = inFlightCallbacks,
    parentTerminated' = true,
    deliveredWhileOpenCount' = deliveredWhileOpenCount,
    deliveredWhileClosedCount' = deliveredWhileClosedCount,
    reentrantCloseHandled' = reentrantCloseHandled,
  }

  // Bug 3 (Perspective 1 & 3 - missing closed guard on callback delivery):
  // delivers queued callback to handler even though srcOutletClosed == true
  action bugDeliverCallbackAfterClose: bool = all {
    inFlightCallbacks > 0,
    srcOutletClosed,
    sinkState' = sinkState,
    sinkMatCount' = sinkMatCount,
    sinkDoubleMatFailed' = sinkDoubleMatFailed,
    sinkPendingDelivered' = sinkPendingDelivered,
    sinkInletClosed' = sinkInletClosed,
    srcState' = srcState,
    srcMatCount' = srcMatCount,
    srcDoubleMatFailed' = srcDoubleMatFailed,
    srcTimeoutDeliveredOnMat' = srcTimeoutDeliveredOnMat,
    srcOutletClosed' = srcOutletClosed,
    inFlightCallbacks' = inFlightCallbacks - 1,
    parentTerminated' = parentTerminated,
    deliveredWhileOpenCount' = deliveredWhileOpenCount,
    deliveredWhileClosedCount' = deliveredWhileClosedCount + 1,
    reentrantCloseHandled' = reentrantCloseHandled,
  }

  // Bug 4: subscription timeout fails to close unmaterialized SubSource
  action bugTimeoutLeavesSourceOpen: bool = all {
    srcState == SRC_UNINIT,
    sinkState' = sinkState,
    sinkMatCount' = sinkMatCount,
    sinkDoubleMatFailed' = sinkDoubleMatFailed,
    sinkPendingDelivered' = sinkPendingDelivered,
    sinkInletClosed' = sinkInletClosed,
    srcState' = SRC_TIMED_OUT,
    srcMatCount' = srcMatCount,
    srcDoubleMatFailed' = srcDoubleMatFailed,
    srcTimeoutDeliveredOnMat' = srcTimeoutDeliveredOnMat,
    srcOutletClosed' = false,
    inFlightCallbacks' = inFlightCallbacks,
    parentTerminated' = parentTerminated,
    deliveredWhileOpenCount' = deliveredWhileOpenCount,
    deliveredWhileClosedCount' = deliveredWhileClosedCount,
    reentrantCloseHandled' = reentrantCloseHandled,
  }

  action mutantStep: bool = any { step, bugParentStopLeaksChild }

  // --- Positive witness runs ---
  run subSinkPreMatCancelAndMatTest =
    init
      .then(subSinkScheduleRequestBeforeMat)
      .then(subSinkCancelBeforeMat)
      .then(subSinkMaterialize)
      .then(subSinkSecondMaterializeFails)
      .expect(and {
        invariant,
        nextSubSinkState(SINK_REQ_PENDING, 2) == SINK_CANCEL_PENDING,
        nextSubSinkState(SINK_REQ_PENDING, 1) == -1,
        nextSubSinkState(SINK_CANCEL_PENDING, 2) == SINK_CANCEL_PENDING,
        sinkPendingDelivered,
        sinkDoubleMatFailed,
        sinkInletClosed,
      })

  run subSourceTimeoutAndParentCleanupTest =
    init
      .then(enqueueInFlightCallback)
      .then(enqueueInFlightCallback)
      .then(reentrantCallbackCloseOutlet)
      .then(deliverInFlightCallbackSafe)
      .then(parentStageTerminateClosesChildren)
      .expect(and {
        invariant,
        reentrantCloseHandled,
        deliveredWhileOpenCount == 1,
        deliveredWhileClosedCount == 0,
        srcOutletClosed,
        sinkInletClosed,
        parentTerminated,
      })

  run subSourceLateSubscribeAfterTimeoutTest =
    init
      .then(enqueueInFlightCallback)
      .then(subSourceSubscriptionTimeout)
      .then(subSourceMaterializeAfterTimeout)
      .then(deliverInFlightCallbackSafe)
      .then(parentStageTerminateClosesChildren)
      .expect(and {
        invariant,
        nextSubSourceTerminal(SRC_UNINIT, SRC_TIMED_OUT) == SRC_TIMED_OUT,
        nextSubSourceTerminal(SRC_TIMED_OUT, SRC_COMPLETED) == SRC_TIMED_OUT,
        srcState == SRC_TIMED_OUT,
        srcTimeoutDeliveredOnMat,
        srcMatCount == 0,
        deliveredWhileClosedCount == 0,
      })

  run subSourceSingleMaterializationTest =
    init
      .then(subSourceMaterialize)
      .then(subSourceSecondMaterializeFails)
      .then(parentStageTerminateClosesChildren)
      .expect(and {
        invariant,
        srcMatCount == 1,
        srcDoubleMatFailed,
        parentTerminated,
      })

  run subSourceFailBeforeMatTest =
    init
      .then(subSourceFailBeforeMat)
      .then(parentStageTerminateClosesChildren)
      .expect(invariant and srcState == SRC_FAILED and srcOutletClosed)

  // --- Negative-control runs ---
  run bugFailureAsCompletionTest =
    init
      .then(bugFailureAsCompletion)
      .expect(srcState == SRC_COMPLETED and srcOutletClosed)

  run bugAllowSecondMaterializationTest =
    init
      .then(subSourceMaterialize)
      .then(bugAllowSecondMaterialization)
      .expect(not(singleMaterializationEnforced) and not(invariant))

  run bugParentStopLeaksChildTest =
    init
      .then(subSourceMaterialize)
      .then(bugParentStopLeaksChild)
      .expect(not(parentTerminationClosesAllChildren) and not(invariant))

  run bugDeliverCallbackAfterCloseTest =
    init
      .then(enqueueInFlightCallback)
      .then(enqueueInFlightCallback)
      .then(reentrantCallbackCloseOutlet)
      .then(bugDeliverCallbackAfterClose)
      .expect(not(noCallbackDeliveredAfterClose) and not(invariant))

  run bugTimeoutLeavesSourceOpenTest =
    init
      .then(bugTimeoutLeavesSourceOpen)
      .expect(not(timeoutClosesUnmaterializedSource) and not(invariant))
}
