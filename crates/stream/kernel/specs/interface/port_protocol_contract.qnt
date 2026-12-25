// SPDX-License-Identifier: Apache-2.0
// Clean-room Quint specification of a single GraphInterpreter connection's
// port protocol including Stage 2 event chasing (Pekko v2.0.0,
// commit 9fbd2283b1cf701c90a1223bf621942c191db61f).
//
// PortPhase (crates/stream/kernel-domain/src/port/port_phase.rs)
// is encoded by exactly one of inReady, pulling, pushing and outReady.
// port_protocol_mbt_test.rs compares it with GraphInterpreter::port_state.
//
// Sources:
//   - stream/src/main/scala/org/apache/pekko/stream/impl/fusing/GraphInterpreter.scala:46-58,646-728,870-935
//   - stream/src/main/scala/org/apache/pekko/stream/stage/GraphStage.scala:142-145,735-752,768-852,872-893
//   - stream-tests/src/test/scala/org/apache/pekko/stream/impl/fusing/ChasingEventsSpec.scala:101-129
//   - stream-tests/src/test/scala/org/apache/pekko/stream/impl/fusing/GraphInterpreterPortsSpec.scala:662-715,753-774
//
// Deliberate difference from Pekko: none in what a stage observes. Pekko keeps the element, the
// failure and the cancellation cause in one slot, and an element that was in flight when both
// ends closed stays there unobservable until the connection is released. The model, like
// Connection, holds only the element that a stage can grab (`held`).
// spec-kind: interface
module port_protocol {
  // The action that led to this state. The replay reads its name, because `quint test` records no
  // action for a run.
  type Action =
    | Init
    | SelectDelayedCancel
    | PullIn
    | PullInChased
    | DeliverPull
    | DeliverChasedPull
    | PushOut
    | PushOutChased
    | PushOutIgnored
    | GrabIn
    | DeliverPush
    | DeliverChasedPush
    | CompleteOut
    | FailOut
    | CancelIn
    | DeferCancelIn
    | IgnorePush
    | FireDeferredCancel
    | EndDeferredStage
    | DeliverCancel
    | DeliverCompleteOrFail
    | DropStaleClosedEvent
    | Idle
    | BugPushWithoutPull
    | BugDeliverPushAfterCancel
    | BugDeliverCloseBeforePendingPush
    | BugDoubleComplete
    | BugDoublePull
    | BugPullSkipsDelivery
    | BugFailWithoutOutClosed
    | BugLoseCloseOnChasedPush
    | BugLoseCancelOnChasedPull
    | BugIgnoredPushKeepsDemand
    | BugCancelDropsElementOfEndedUpstream
    | BugCancelKeepsElementOfOpenUpstream
    | BugPullNotCounted
    | BugDeferredCancelDropsElement
    | BugDeferredCancelRunsOnPush

  var lastAction: Action
  var inReady: bool
  var pulling: bool
  var pushing: bool
  var outReady: bool
  var inClosed: bool
  var outClosed: bool
  var inFailed: bool
  var queued: bool
  // An element was delivered to the inlet and the stage has not grabbed it (isAvailable(in)).
  var held: bool
  var chasedPush: bool
  var chasedPull: bool

  var pullsDelivered: int
  var pushesSent: int
  var pushesDelivered: int
  var completeDelivered: int
  var failDelivered: int
  var cancelDelivered: int

  var pushWithoutPull: bool
  var pushAfterCancel: bool
  var closedBeforePendingPush: bool
  var endedElementLost: bool

  // CancellationStrategy.AfterDelay on the downstream stage, and a cancellation that waits for its timer.
  var delaysCancel: bool
  var cancelDeferred: bool
  // The downstream stage ended because its upstream ended during the delay.
  var stageStopped: bool
  // Pushes delivered during the delay, which run no handler.
  var pushesIgnored: int
  var ignoredElementLost: bool

  action init: bool = all {
    inReady' = true,
    pulling' = false,
    pushing' = false,
    outReady' = false,
    inClosed' = false,
    outClosed' = false,
    inFailed' = false,
    queued' = false,
    held' = false,
    chasedPush' = false,
    chasedPull' = false,
    pullsDelivered' = 0,
    pushesSent' = 0,
    pushesDelivered' = 0,
    completeDelivered' = 0,
    failDelivered' = 0,
    cancelDelivered' = 0,
    pushWithoutPull' = false,
    pushAfterCancel' = false,
    closedBeforePendingPush' = false,
    endedElementLost' = false,
    delaysCancel' = false,
    cancelDeferred' = false,
    stageStopped' = false,
    pushesIgnored' = 0,
    ignoredElementLost' = false,
    lastAction' = Init,
  }

  // GraphStage.scala:735-752 — downstream pulls inlet when InReady and not InClosed (queued path).
  action pullIn: bool = all {
    inReady,
    not(inClosed),
    not(chasedPush),
    not(chasedPull),
    inReady' = false,
    pulling' = true,
    pushing' = pushing,
    outReady' = outReady,
    inClosed' = inClosed,
    outClosed' = outClosed,
    inFailed' = inFailed,
    queued' = if (not(outClosed)) true else queued,
    held' = false,
    chasedPush' = chasedPush,
    chasedPull' = chasedPull,
    pullsDelivered' = pullsDelivered,
    pushesSent' = pushesSent,
    pushesDelivered' = pushesDelivered,
    completeDelivered' = completeDelivered,
    failDelivered' = failDelivered,
    cancelDelivered' = cancelDelivered,
    pushWithoutPull' = pushWithoutPull,
    pushAfterCancel' = pushAfterCancel,
    closedBeforePendingPush' = closedBeforePendingPush,
    endedElementLost' = endedElementLost,
    delaysCancel' = delaysCancel,
    cancelDeferred' = cancelDeferred,
    stageStopped' = stageStopped,
    pushesIgnored' = pushesIgnored,
    ignoredElementLost' = ignoredElementLost,
    lastAction' = PullIn,
  }

  // GraphInterpreter.scala:877-882 — downstream pulls inlet into chasedPull slot when not queued.
  action pullInChased: bool = all {
    inReady,
    not(inClosed),
    not(outClosed),
    not(queued),
    not(chasedPush),
    not(chasedPull),
    inReady' = false,
    pulling' = true,
    pushing' = pushing,
    outReady' = outReady,
    inClosed' = inClosed,
    outClosed' = outClosed,
    inFailed' = inFailed,
    queued' = false,
    held' = false,
    chasedPush' = false,
    chasedPull' = true,
    pullsDelivered' = pullsDelivered,
    pushesSent' = pushesSent,
    pushesDelivered' = pushesDelivered,
    completeDelivered' = completeDelivered,
    failDelivered' = failDelivered,
    cancelDelivered' = cancelDelivered,
    pushWithoutPull' = pushWithoutPull,
    pushAfterCancel' = pushAfterCancel,
    closedBeforePendingPush' = closedBeforePendingPush,
    endedElementLost' = endedElementLost,
    delaysCancel' = delaysCancel,
    cancelDeferred' = cancelDeferred,
    stageStopped' = stageStopped,
    pushesIgnored' = pushesIgnored,
    ignoredElementLost' = ignoredElementLost,
    lastAction' = PullInChased,
  }

  // GraphInterpreter.scala:659-660,720-728 — deliver PULL to upstream outHandler.
  action deliverPull: bool = all {
    queued,
    pulling,
    not(outClosed),
    not(inClosed),
    inReady' = inReady,
    pulling' = false,
    pushing' = pushing,
    outReady' = true,
    inClosed' = inClosed,
    outClosed' = outClosed,
    inFailed' = inFailed,
    queued' = false,
    held' = held,
    chasedPush' = chasedPush,
    chasedPull' = chasedPull,
    pullsDelivered' = pullsDelivered + 1,
    pushesSent' = pushesSent,
    pushesDelivered' = pushesDelivered,
    completeDelivered' = completeDelivered,
    failDelivered' = failDelivered,
    cancelDelivered' = cancelDelivered,
    pushWithoutPull' = pushWithoutPull,
    pushAfterCancel' = pushAfterCancel,
    closedBeforePendingPush' = closedBeforePendingPush,
    endedElementLost' = endedElementLost,
    delaysCancel' = delaysCancel,
    cancelDeferred' = cancelDeferred,
    stageStopped' = stageStopped,
    pushesIgnored' = pushesIgnored,
    ignoredElementLost' = ignoredElementLost,
    lastAction' = DeliverPull,
  }

  // GraphInterpreter.scala:554-564,720-728 — deliver chased PULL directly without queue.
  action deliverChasedPull: bool = all {
    chasedPull,
    pulling,
    not(outClosed),
    not(inClosed),
    inReady' = inReady,
    pulling' = false,
    pushing' = pushing,
    outReady' = true,
    inClosed' = inClosed,
    outClosed' = outClosed,
    inFailed' = inFailed,
    queued' = queued,
    held' = held,
    chasedPush' = chasedPush,
    chasedPull' = false,
    pullsDelivered' = pullsDelivered + 1,
    pushesSent' = pushesSent,
    pushesDelivered' = pushesDelivered,
    completeDelivered' = completeDelivered,
    failDelivered' = failDelivered,
    cancelDelivered' = cancelDelivered,
    pushWithoutPull' = pushWithoutPull,
    pushAfterCancel' = pushAfterCancel,
    closedBeforePendingPush' = closedBeforePendingPush,
    endedElementLost' = endedElementLost,
    delaysCancel' = delaysCancel,
    cancelDeferred' = cancelDeferred,
    stageStopped' = stageStopped,
    pushesIgnored' = pushesIgnored,
    ignoredElementLost' = ignoredElementLost,
    lastAction' = DeliverChasedPull,
  }

  // GraphStage.scala:872-893 — upstream pushes outlet when OutReady and neither side closed (queued path).
  action pushOut: bool = all {
    outReady,
    not(outClosed),
    not(inClosed),
    not(chasedPush),
    not(chasedPull),
    inReady' = inReady,
    pulling' = pulling,
    pushing' = true,
    outReady' = false,
    inClosed' = inClosed,
    outClosed' = outClosed,
    inFailed' = inFailed,
    queued' = true,
    held' = held,
    chasedPush' = chasedPush,
    chasedPull' = chasedPull,
    pullsDelivered' = pullsDelivered,
    pushesSent' = pushesSent + 1,
    pushesDelivered' = pushesDelivered,
    completeDelivered' = completeDelivered,
    failDelivered' = failDelivered,
    cancelDelivered' = cancelDelivered,
    pushWithoutPull' = pushWithoutPull,
    pushAfterCancel' = pushAfterCancel,
    closedBeforePendingPush' = closedBeforePendingPush,
    endedElementLost' = endedElementLost,
    delaysCancel' = delaysCancel,
    cancelDeferred' = cancelDeferred,
    stageStopped' = stageStopped,
    pushesIgnored' = pushesIgnored,
    ignoredElementLost' = ignoredElementLost,
    lastAction' = PushOut,
  }

  // GraphInterpreter.scala:870-875 — upstream pushes outlet into chasedPush slot.
  action pushOutChased: bool = all {
    outReady,
    not(outClosed),
    not(inClosed),
    not(queued),
    not(chasedPush),
    not(chasedPull),
    inReady' = inReady,
    pulling' = pulling,
    pushing' = true,
    outReady' = false,
    inClosed' = inClosed,
    outClosed' = outClosed,
    inFailed' = inFailed,
    queued' = false,
    held' = held,
    chasedPush' = true,
    chasedPull' = false,
    pullsDelivered' = pullsDelivered,
    pushesSent' = pushesSent + 1,
    pushesDelivered' = pushesDelivered,
    completeDelivered' = completeDelivered,
    failDelivered' = failDelivered,
    cancelDelivered' = cancelDelivered,
    pushWithoutPull' = pushWithoutPull,
    pushAfterCancel' = pushAfterCancel,
    closedBeforePendingPush' = closedBeforePendingPush,
    endedElementLost' = endedElementLost,
    delaysCancel' = delaysCancel,
    cancelDeferred' = cancelDeferred,
    stageStopped' = stageStopped,
    pushesIgnored' = pushesIgnored,
    ignoredElementLost' = ignoredElementLost,
    lastAction' = PushOutChased,
  }

  // GraphStage.scala:878-893 — upstream pushes while the cancellation of its peer is on the way. The
  // element goes nowhere, but the flag is still flipped, so the push has used up the demand.
  action pushOutIgnored: bool = all {
    outReady,
    not(outClosed),
    inClosed,
    inReady' = inReady,
    pulling' = pulling,
    pushing' = true,
    outReady' = false,
    inClosed' = inClosed,
    outClosed' = outClosed,
    inFailed' = inFailed,
    queued' = queued,
    held' = held,
    chasedPush' = chasedPush,
    chasedPull' = chasedPull,
    pullsDelivered' = pullsDelivered,
    pushesSent' = pushesSent + 1,
    pushesDelivered' = pushesDelivered,
    completeDelivered' = completeDelivered,
    failDelivered' = failDelivered,
    cancelDelivered' = cancelDelivered,
    pushWithoutPull' = pushWithoutPull,
    pushAfterCancel' = pushAfterCancel,
    closedBeforePendingPush' = closedBeforePendingPush,
    endedElementLost' = endedElementLost,
    delaysCancel' = delaysCancel,
    cancelDeferred' = cancelDeferred,
    stageStopped' = stageStopped,
    pushesIgnored' = pushesIgnored,
    ignoredElementLost' = ignoredElementLost,
    lastAction' = PushOutIgnored,
  }

  // GraphStage.scala:799-826 — downstream takes the delivered element, also from an ended upstream.
  action grabIn: bool = all {
    not(stageStopped),
    held,
    inReady,
    inReady' = inReady,
    pulling' = pulling,
    pushing' = pushing,
    outReady' = outReady,
    inClosed' = inClosed,
    outClosed' = outClosed,
    inFailed' = inFailed,
    queued' = queued,
    held' = false,
    chasedPush' = chasedPush,
    chasedPull' = chasedPull,
    pullsDelivered' = pullsDelivered,
    pushesSent' = pushesSent,
    pushesDelivered' = pushesDelivered,
    completeDelivered' = completeDelivered,
    failDelivered' = failDelivered,
    cancelDelivered' = cancelDelivered,
    pushWithoutPull' = pushWithoutPull,
    pushAfterCancel' = pushAfterCancel,
    closedBeforePendingPush' = closedBeforePendingPush,
    endedElementLost' = endedElementLost,
    delaysCancel' = delaysCancel,
    cancelDeferred' = cancelDeferred,
    stageStopped' = stageStopped,
    pushesIgnored' = pushesIgnored,
    ignoredElementLost' = ignoredElementLost,
    lastAction' = GrabIn,
  }

  // The downstream stage has CancellationStrategy.AfterDelay (Attributes.scala:459-567).
  action selectDelayedCancel: bool = all {
    lastAction == Init,
    inReady' = inReady,
    pulling' = pulling,
    pushing' = pushing,
    outReady' = outReady,
    inClosed' = inClosed,
    outClosed' = outClosed,
    inFailed' = inFailed,
    queued' = queued,
    held' = held,
    chasedPush' = chasedPush,
    chasedPull' = chasedPull,
    pullsDelivered' = pullsDelivered,
    pushesSent' = pushesSent,
    pushesDelivered' = pushesDelivered,
    completeDelivered' = completeDelivered,
    failDelivered' = failDelivered,
    cancelDelivered' = cancelDelivered,
    pushWithoutPull' = pushWithoutPull,
    pushAfterCancel' = pushAfterCancel,
    closedBeforePendingPush' = closedBeforePendingPush,
    endedElementLost' = endedElementLost,
    delaysCancel' = true,
    cancelDeferred' = cancelDeferred,
    stageStopped' = stageStopped,
    pushesIgnored' = pushesIgnored,
    ignoredElementLost' = ignoredElementLost,
    lastAction' = SelectDelayedCancel,
  }

  // GraphStage.scala:775-788 — AfterDelay installs EagerTerminateInput and schedules the real
  // cancellation. The port itself does not change.
  action deferCancelIn: bool = all {
    delaysCancel,
    not(cancelDeferred),
    not(inClosed),
    not(stageStopped),
    inReady' = inReady,
    pulling' = pulling,
    pushing' = pushing,
    outReady' = outReady,
    inClosed' = inClosed,
    outClosed' = outClosed,
    inFailed' = inFailed,
    queued' = queued,
    held' = held,
    chasedPush' = chasedPush,
    chasedPull' = chasedPull,
    pullsDelivered' = pullsDelivered,
    pushesSent' = pushesSent,
    pushesDelivered' = pushesDelivered,
    completeDelivered' = completeDelivered,
    failDelivered' = failDelivered,
    cancelDelivered' = cancelDelivered,
    pushWithoutPull' = pushWithoutPull,
    pushAfterCancel' = pushAfterCancel,
    closedBeforePendingPush' = closedBeforePendingPush,
    endedElementLost' = endedElementLost,
    delaysCancel' = delaysCancel,
    cancelDeferred' = true,
    stageStopped' = stageStopped,
    pushesIgnored' = pushesIgnored,
    ignoredElementLost' = ignoredElementLost,
    lastAction' = DeferCancelIn,
  }

  // GraphInterpreter.scala:655-656,688-692,709-717 — deliver PUSH to downstream inHandler.
  // If outClosed is already set (push followed by complete/fail), re-enqueue for the closing signal.
  action deliverPush: bool = all {
    not(cancelDeferred),
    queued,
    pushing,
    not(inClosed),
    inReady' = true,
    pulling' = pulling,
    pushing' = false,
    outReady' = outReady,
    inClosed' = inClosed,
    outClosed' = outClosed,
    inFailed' = inFailed,
    queued' = outClosed,
    held' = true,
    chasedPush' = chasedPush,
    chasedPull' = chasedPull,
    pullsDelivered' = pullsDelivered,
    pushesSent' = pushesSent,
    pushesDelivered' = pushesDelivered + 1,
    completeDelivered' = completeDelivered,
    failDelivered' = failDelivered,
    cancelDelivered' = cancelDelivered,
    pushWithoutPull' = pushWithoutPull,
    pushAfterCancel' = (pushAfterCancel or inClosed),
    closedBeforePendingPush' = closedBeforePendingPush,
    endedElementLost' = endedElementLost,
    delaysCancel' = delaysCancel,
    cancelDeferred' = cancelDeferred,
    stageStopped' = stageStopped,
    pushesIgnored' = pushesIgnored,
    ignoredElementLost' = ignoredElementLost,
    lastAction' = DeliverPush,
  }

  // GraphStage.scala:142-145 — onPush of EagerTerminateInput does nothing, so the element stays in
  // the slot, where isAvailable and grab (:799-852) find it.
  action ignorePush: bool = all {
    cancelDeferred,
    queued,
    pushing,
    not(inClosed),
    inReady' = true,
    pulling' = pulling,
    pushing' = false,
    outReady' = outReady,
    inClosed' = inClosed,
    outClosed' = outClosed,
    inFailed' = inFailed,
    queued' = outClosed,
    held' = true,
    chasedPush' = chasedPush,
    chasedPull' = chasedPull,
    pullsDelivered' = pullsDelivered,
    pushesSent' = pushesSent,
    pushesDelivered' = pushesDelivered,
    completeDelivered' = completeDelivered,
    failDelivered' = failDelivered,
    cancelDelivered' = cancelDelivered,
    pushWithoutPull' = pushWithoutPull,
    pushAfterCancel' = (pushAfterCancel or inClosed),
    closedBeforePendingPush' = closedBeforePendingPush,
    endedElementLost' = endedElementLost,
    delaysCancel' = delaysCancel,
    cancelDeferred' = cancelDeferred,
    stageStopped' = stageStopped,
    pushesIgnored' = pushesIgnored + 1,
    ignoredElementLost' = ignoredElementLost,
    lastAction' = IgnorePush,
  }

  // GraphInterpreter.scala:541-551,709-717 — deliver chased PUSH directly without queue.
  action deliverChasedPush: bool = all {
    chasedPush,
    pushing,
    not(inClosed),
    not(outClosed),
    inReady' = true,
    pulling' = pulling,
    pushing' = false,
    outReady' = outReady,
    inClosed' = inClosed,
    outClosed' = outClosed,
    inFailed' = inFailed,
    queued' = queued,
    held' = true,
    chasedPush' = false,
    chasedPull' = chasedPull,
    pullsDelivered' = pullsDelivered,
    pushesSent' = pushesSent,
    pushesDelivered' = if (cancelDeferred) pushesDelivered else pushesDelivered + 1,
    completeDelivered' = completeDelivered,
    failDelivered' = failDelivered,
    cancelDelivered' = cancelDelivered,
    pushWithoutPull' = pushWithoutPull,
    pushAfterCancel' = (pushAfterCancel or inClosed),
    closedBeforePendingPush' = closedBeforePendingPush,
    endedElementLost' = endedElementLost,
    delaysCancel' = delaysCancel,
    cancelDeferred' = cancelDeferred,
    stageStopped' = stageStopped,
    pushesIgnored' = if (cancelDeferred) pushesIgnored + 1 else pushesIgnored,
    ignoredElementLost' = ignoredElementLost,
    lastAction' = DeliverChasedPush,
  }

  // GraphInterpreter.scala:884-897 — upstream completes outlet; aborts chasedPush and re-enqueues.
  action completeOut: bool = all {
    not(outClosed),
    inReady' = inReady,
    pulling' = pulling,
    pushing' = pushing,
    outReady' = outReady,
    inClosed' = inClosed,
    outClosed' = true,
    inFailed' = inFailed,
    queued' = if (chasedPush) true
      else if (not(inClosed) and not(pushing) and not(pulling)) true
      else queued,
    held' = held,
    chasedPush' = false,
    chasedPull' = chasedPull,
    pullsDelivered' = pullsDelivered,
    pushesSent' = pushesSent,
    pushesDelivered' = pushesDelivered,
    completeDelivered' = completeDelivered,
    failDelivered' = failDelivered,
    cancelDelivered' = cancelDelivered,
    pushWithoutPull' = pushWithoutPull,
    pushAfterCancel' = pushAfterCancel,
    closedBeforePendingPush' = closedBeforePendingPush,
    endedElementLost' = endedElementLost,
    delaysCancel' = delaysCancel,
    cancelDeferred' = cancelDeferred,
    stageStopped' = stageStopped,
    pushesIgnored' = pushesIgnored,
    ignoredElementLost' = ignoredElementLost,
    lastAction' = CompleteOut,
  }

  // GraphInterpreter.scala:900-917 — upstream fails outlet; aborts chasedPush and re-enqueues.
  action failOut: bool = all {
    not(outClosed),
    inReady' = inReady,
    pulling' = pulling,
    pushing' = pushing,
    outReady' = outReady,
    inClosed' = inClosed,
    outClosed' = true,
    inFailed' = if (not(inClosed)) true else inFailed,
    queued' = if (not(inClosed) and chasedPush) true
      else if (not(inClosed) and not(pulling) and not(pushing)) true
      else queued,
    held' = held,
    chasedPush' = false,
    chasedPull' = chasedPull,
    pullsDelivered' = pullsDelivered,
    pushesSent' = pushesSent,
    pushesDelivered' = pushesDelivered,
    completeDelivered' = completeDelivered,
    failDelivered' = failDelivered,
    cancelDelivered' = cancelDelivered,
    pushWithoutPull' = pushWithoutPull,
    pushAfterCancel' = pushAfterCancel,
    closedBeforePendingPush' = closedBeforePendingPush,
    endedElementLost' = endedElementLost,
    delaysCancel' = delaysCancel,
    cancelDeferred' = cancelDeferred,
    stageStopped' = stageStopped,
    pushesIgnored' = pushesIgnored,
    ignoredElementLost' = ignoredElementLost,
    lastAction' = FailOut,
  }

  // GraphInterpreter.scala:924-925 — the cancellation replaces the slot only while the outlet is open.
  pure def cancelDiscardsElement(outletClosed: bool): bool = not(outletClosed)

  // GraphInterpreter.scala:920-935 — downstream cancels inlet; aborts chasedPull and re-enqueues.
  // An element of an ended upstream stays available (GraphStage.scala:832-852).
  action cancelIn: bool = all {
    not(delaysCancel),
    not(inClosed),
    inReady' = inReady,
    pulling' = pulling,
    pushing' = pushing,
    outReady' = outReady,
    inClosed' = true,
    outClosed' = outClosed,
    inFailed' = inFailed,
    queued' = if (not(outClosed) and chasedPull) true
      else if (not(outClosed) and not(pulling) and not(pushing)) true
      else queued,
    held' = (held and not(cancelDiscardsElement(outClosed))),
    chasedPush' = chasedPush,
    chasedPull' = false,
    pullsDelivered' = pullsDelivered,
    pushesSent' = pushesSent,
    pushesDelivered' = pushesDelivered,
    completeDelivered' = completeDelivered,
    failDelivered' = failDelivered,
    cancelDelivered' = cancelDelivered,
    pushWithoutPull' = pushWithoutPull,
    pushAfterCancel' = pushAfterCancel,
    closedBeforePendingPush' = closedBeforePendingPush,
    endedElementLost' = (endedElementLost or (held and outClosed and cancelDiscardsElement(outClosed))),
    delaysCancel' = delaysCancel,
    cancelDeferred' = cancelDeferred,
    stageStopped' = stageStopped,
    pushesIgnored' = pushesIgnored,
    ignoredElementLost' = ignoredElementLost,
    lastAction' = CancelIn,
  }

  // GraphStage.scala:779-784 — the timer runs the same cancellation as a stage without a delay.
  action fireDeferredCancel: bool = all {
    cancelDeferred,
    not(inClosed),
    inReady' = inReady,
    pulling' = pulling,
    pushing' = pushing,
    outReady' = outReady,
    inClosed' = true,
    outClosed' = outClosed,
    inFailed' = inFailed,
    queued' = if (not(outClosed) and chasedPull) true
      else if (not(outClosed) and not(pulling) and not(pushing)) true
      else queued,
    held' = (held and not(cancelDiscardsElement(outClosed))),
    chasedPush' = chasedPush,
    chasedPull' = false,
    pullsDelivered' = pullsDelivered,
    pushesSent' = pushesSent,
    pushesDelivered' = pushesDelivered,
    completeDelivered' = completeDelivered,
    failDelivered' = failDelivered,
    cancelDelivered' = cancelDelivered,
    pushWithoutPull' = pushWithoutPull,
    pushAfterCancel' = pushAfterCancel,
    closedBeforePendingPush' = closedBeforePendingPush,
    endedElementLost' = (endedElementLost or (held and outClosed and cancelDiscardsElement(outClosed))),
    delaysCancel' = delaysCancel,
    cancelDeferred' = false,
    stageStopped' = stageStopped,
    pushesIgnored' = pushesIgnored,
    ignoredElementLost' = ignoredElementLost,
    lastAction' = FireDeferredCancel,
  }

  // GraphInterpreter.scala:663-673 — deliver CANCEL to upstream outHandler.
  action deliverCancel: bool = all {
    queued,
    inClosed,
    not(outClosed),
    inReady' = inReady,
    pulling' = pulling,
    pushing' = pushing,
    outReady' = outReady,
    inClosed' = inClosed,
    outClosed' = true,
    inFailed' = inFailed,
    queued' = false,
    held' = held,
    chasedPush' = false,
    chasedPull' = false,
    pullsDelivered' = pullsDelivered,
    pushesSent' = pushesSent,
    pushesDelivered' = pushesDelivered,
    completeDelivered' = completeDelivered,
    failDelivered' = failDelivered,
    cancelDelivered' = cancelDelivered + 1,
    pushWithoutPull' = pushWithoutPull,
    pushAfterCancel' = pushAfterCancel,
    closedBeforePendingPush' = closedBeforePendingPush,
    endedElementLost' = endedElementLost,
    delaysCancel' = delaysCancel,
    cancelDeferred' = cancelDeferred,
    stageStopped' = stageStopped,
    pushesIgnored' = pushesIgnored,
    ignoredElementLost' = ignoredElementLost,
    lastAction' = DeliverCancel,
  }

  // GraphInterpreter.scala:674-687 — deliver COMPLETE or FAIL once no push is pending.
  action deliverCompleteOrFail: bool = all {
    not(cancelDeferred),
    queued,
    outClosed,
    not(inClosed),
    not(pushing),
    inReady' = inReady,
    pulling' = pulling,
    pushing' = pushing,
    outReady' = outReady,
    inClosed' = true,
    outClosed' = outClosed,
    inFailed' = inFailed,
    queued' = false,
    held' = held,
    chasedPush' = false,
    chasedPull' = false,
    pullsDelivered' = pullsDelivered,
    pushesSent' = pushesSent,
    pushesDelivered' = pushesDelivered,
    completeDelivered' = if (not(inFailed)) completeDelivered + 1 else completeDelivered,
    failDelivered' = if (inFailed) failDelivered + 1 else failDelivered,
    cancelDelivered' = cancelDelivered,
    pushWithoutPull' = pushWithoutPull,
    pushAfterCancel' = pushAfterCancel,
    closedBeforePendingPush' = closedBeforePendingPush,
    endedElementLost' = endedElementLost,
    delaysCancel' = delaysCancel,
    cancelDeferred' = cancelDeferred,
    stageStopped' = stageStopped,
    pushesIgnored' = pushesIgnored,
    ignoredElementLost' = ignoredElementLost,
    lastAction' = DeliverCompleteOrFail,
  }

  // GraphStage.scala:142-145 — EagerTerminateInput ends the stage with its upstream.
  action endDeferredStage: bool = all {
    cancelDeferred,
    queued,
    outClosed,
    not(inClosed),
    not(pushing),
    inReady' = inReady,
    pulling' = pulling,
    pushing' = pushing,
    outReady' = outReady,
    inClosed' = true,
    outClosed' = outClosed,
    inFailed' = inFailed,
    queued' = false,
    held' = held,
    chasedPush' = false,
    chasedPull' = false,
    pullsDelivered' = pullsDelivered,
    pushesSent' = pushesSent,
    pushesDelivered' = pushesDelivered,
    completeDelivered' = completeDelivered,
    failDelivered' = failDelivered,
    cancelDelivered' = cancelDelivered,
    pushWithoutPull' = pushWithoutPull,
    pushAfterCancel' = pushAfterCancel,
    closedBeforePendingPush' = closedBeforePendingPush,
    endedElementLost' = endedElementLost,
    delaysCancel' = delaysCancel,
    cancelDeferred' = false,
    stageStopped' = true,
    pushesIgnored' = pushesIgnored,
    ignoredElementLost' = ignoredElementLost,
    lastAction' = EndDeferredStage,
  }

  // GraphInterpreter.scala:648-695 — when both ends are already closed, processEvent
  // matches none of PUSH/PULL/CANCEL/COMPLETIONS and drops the stale queued event silently.
  action dropStaleClosedEvent: bool = all {
    queued,
    inClosed,
    outClosed,
    inReady' = inReady,
    pulling' = pulling,
    pushing' = pushing,
    outReady' = outReady,
    inClosed' = inClosed,
    outClosed' = outClosed,
    inFailed' = inFailed,
    queued' = false,
    held' = held,
    chasedPush' = false,
    chasedPull' = false,
    pullsDelivered' = pullsDelivered,
    pushesSent' = pushesSent,
    pushesDelivered' = pushesDelivered,
    completeDelivered' = completeDelivered,
    failDelivered' = failDelivered,
    cancelDelivered' = cancelDelivered,
    pushWithoutPull' = pushWithoutPull,
    pushAfterCancel' = pushAfterCancel,
    closedBeforePendingPush' = closedBeforePendingPush,
    endedElementLost' = endedElementLost,
    delaysCancel' = delaysCancel,
    cancelDeferred' = cancelDeferred,
    stageStopped' = stageStopped,
    pushesIgnored' = pushesIgnored,
    ignoredElementLost' = ignoredElementLost,
    lastAction' = DropStaleClosedEvent,
  }

  action idle: bool = all {
    inClosed,
    outClosed,
    not(queued),
    not(chasedPush),
    not(chasedPull),
    inReady' = inReady,
    pulling' = pulling,
    pushing' = pushing,
    outReady' = outReady,
    inClosed' = inClosed,
    outClosed' = outClosed,
    inFailed' = inFailed,
    queued' = queued,
    held' = held,
    chasedPush' = chasedPush,
    chasedPull' = chasedPull,
    pullsDelivered' = pullsDelivered,
    pushesSent' = pushesSent,
    pushesDelivered' = pushesDelivered,
    completeDelivered' = completeDelivered,
    failDelivered' = failDelivered,
    cancelDelivered' = cancelDelivered,
    pushWithoutPull' = pushWithoutPull,
    pushAfterCancel' = pushAfterCancel,
    closedBeforePendingPush' = closedBeforePendingPush,
    endedElementLost' = endedElementLost,
    delaysCancel' = delaysCancel,
    cancelDeferred' = cancelDeferred,
    stageStopped' = stageStopped,
    pushesIgnored' = pushesIgnored,
    ignoredElementLost' = ignoredElementLost,
    lastAction' = Idle,
  }

  action step = any {
    pullIn,
    pullInChased,
    deliverPull,
    deliverChasedPull,
    pushOut,
    pushOutChased,
    pushOutIgnored,
    grabIn,
    deliverPush,
    deliverChasedPush,
    completeOut,
    failOut,
    cancelIn,
    selectDelayedCancel,
    deferCancelIn,
    ignorePush,
    fireDeferredCancel,
    endDeferredStage,
    deliverCancel,
    deliverCompleteOrFail,
    dropStaleClosedEvent,
    idle,
  }

  // The steps between two calls of GraphInterpreter::execute. Events are chased only inside one
  // call (GraphInterpreter.scala:518-564), so port_protocol_mbt_test.rs walks these.
  action queuedStep = any {
    pullIn,
    deliverPull,
    pushOut,
    pushOutIgnored,
    grabIn,
    deliverPush,
    completeOut,
    failOut,
    cancelIn,
    selectDelayedCancel,
    deferCancelIn,
    ignorePush,
    fireDeferredCancel,
    endDeferredStage,
    deliverCancel,
    deliverCompleteOrFail,
    dropStaleClosedEvent,
    idle,
  }

  // --- Leaf invariants ---

  val atMostOneActivePhase: bool = and {
    not(inReady and pulling),
    not(pulling and outReady),
    not(outReady and pushing),
    not(pushing and inReady),
    not(pulling and pushing),
    not(inReady and outReady),
  }

  val noPushWithoutPull: bool = not(pushWithoutPull) and pushesSent <= pullsDelivered

  val noPushDeliveredAfterCancel: bool = not(pushAfterCancel)

  val pendingPushDeliveredBeforeClose: bool =
    not(closedBeforePendingPush) and ((completeDelivered + failDelivered > 0) implies pushesDelivered + pushesIgnored == pushesSent)

  val terminalSignalAtMostOnce: bool =
    completeDelivered + failDelivered <= 1
      and cancelDelivered <= 1
      and (completeDelivered + failDelivered == 0 or cancelDelivered == 0)

  val failedFlagRequiresOutClosed: bool = inFailed implies outClosed

  val noChasedPushWhenClosed: bool = not(chasedPush and outClosed)

  val noChasedPullWhenCancelled: bool = not(chasedPull and inClosed)

  val chaseMutuallyExclusiveWithQueue: bool =
    ((chasedPush or chasedPull) implies not(queued)) and not(chasedPush and chasedPull)

  // GraphInterpreter.scala:924-925 — only an open outlet makes a cancellation discard the element.
  val cancelKeepsElementOfEndedUpstream: bool = not(endedElementLost)

  val cancelDiscardsElementOfOpenUpstream: bool = (held and inClosed) implies outClosed

  // GraphStage.scala:142-145,775-788 — an element that arrives during the delay stays on the inlet.
  val deferredCancelKeepsElement: bool = not(ignoredElementLost)

  // GraphStage.scala:779-784 — only the timer or the end of the upstream closes the inlet.
  val deferredCancelLeavesInletOpen: bool = cancelDeferred implies (delaysCancel and not(inClosed))

  val invariant = and {
    atMostOneActivePhase,
    noPushWithoutPull,
    noPushDeliveredAfterCancel,
    pendingPushDeliveredBeforeClose,
    terminalSignalAtMostOnce,
    failedFlagRequiresOutClosed,
    noChasedPushWhenClosed,
    noChasedPullWhenCancelled,
    chaseMutuallyExclusiveWithQueue,
    cancelKeepsElementOfEndedUpstream,
    cancelDiscardsElementOfOpenUpstream,
    deferredCancelKeepsElement,
    deferredCancelLeavesInletOpen,
  }

  // --- Negative-control defect actions (not in step) ---

  // The interpreter drops the element that arrives during the delay.
  action bugDeferredCancelDropsElement: bool = all {
    cancelDeferred,
    queued,
    pushing,
    not(inClosed),
    inReady' = true,
    pulling' = pulling,
    pushing' = false,
    outReady' = outReady,
    inClosed' = inClosed,
    outClosed' = outClosed,
    inFailed' = inFailed,
    queued' = outClosed,
    held' = false,
    chasedPush' = chasedPush,
    chasedPull' = chasedPull,
    pullsDelivered' = pullsDelivered,
    pushesSent' = pushesSent,
    pushesDelivered' = pushesDelivered,
    completeDelivered' = completeDelivered,
    failDelivered' = failDelivered,
    cancelDelivered' = cancelDelivered,
    pushWithoutPull' = pushWithoutPull,
    pushAfterCancel' = (pushAfterCancel or inClosed),
    closedBeforePendingPush' = closedBeforePendingPush,
    endedElementLost' = endedElementLost,
    delaysCancel' = delaysCancel,
    cancelDeferred' = cancelDeferred,
    stageStopped' = stageStopped,
    pushesIgnored' = pushesIgnored + 1,
    ignoredElementLost' = true,
    lastAction' = BugDeferredCancelDropsElement,
  }

  // The stage still sees the push that it asked to stop.
  action bugDeferredCancelRunsOnPush: bool = all {
    cancelDeferred,
    queued,
    pushing,
    not(inClosed),
    inReady' = true,
    pulling' = pulling,
    pushing' = false,
    outReady' = outReady,
    inClosed' = inClosed,
    outClosed' = outClosed,
    inFailed' = inFailed,
    queued' = outClosed,
    held' = true,
    chasedPush' = chasedPush,
    chasedPull' = chasedPull,
    pullsDelivered' = pullsDelivered,
    pushesSent' = pushesSent,
    pushesDelivered' = pushesDelivered + 1,
    completeDelivered' = completeDelivered,
    failDelivered' = failDelivered,
    cancelDelivered' = cancelDelivered,
    pushWithoutPull' = pushWithoutPull,
    pushAfterCancel' = (pushAfterCancel or cancelDeferred),
    closedBeforePendingPush' = closedBeforePendingPush,
    endedElementLost' = endedElementLost,
    delaysCancel' = delaysCancel,
    cancelDeferred' = cancelDeferred,
    stageStopped' = stageStopped,
    pushesIgnored' = pushesIgnored,
    ignoredElementLost' = ignoredElementLost,
    lastAction' = BugDeferredCancelRunsOnPush,
  }

  action bugPushWithoutPull: bool = all {
    not(outReady),
    not(outClosed),
    not(inClosed),
    inReady' = inReady,
    pulling' = pulling,
    pushing' = true,
    outReady' = false,
    inClosed' = inClosed,
    outClosed' = outClosed,
    inFailed' = inFailed,
    queued' = true,
    held' = held,
    chasedPush' = chasedPush,
    chasedPull' = chasedPull,
    pullsDelivered' = pullsDelivered,
    pushesSent' = pushesSent + 1,
    pushesDelivered' = pushesDelivered,
    completeDelivered' = completeDelivered,
    failDelivered' = failDelivered,
    cancelDelivered' = cancelDelivered,
    pushWithoutPull' = true,
    pushAfterCancel' = pushAfterCancel,
    closedBeforePendingPush' = closedBeforePendingPush,
    endedElementLost' = endedElementLost,
    delaysCancel' = delaysCancel,
    cancelDeferred' = cancelDeferred,
    stageStopped' = stageStopped,
    pushesIgnored' = pushesIgnored,
    ignoredElementLost' = ignoredElementLost,
    lastAction' = BugPushWithoutPull,
  }

  action bugDeliverPushAfterCancel: bool = all {
    queued,
    pushing,
    inClosed,
    inReady' = true,
    pulling' = pulling,
    pushing' = false,
    outReady' = outReady,
    inClosed' = inClosed,
    outClosed' = outClosed,
    inFailed' = inFailed,
    queued' = false,
    held' = true,
    chasedPush' = chasedPush,
    chasedPull' = chasedPull,
    pullsDelivered' = pullsDelivered,
    pushesSent' = pushesSent,
    pushesDelivered' = pushesDelivered + 1,
    completeDelivered' = completeDelivered,
    failDelivered' = failDelivered,
    cancelDelivered' = cancelDelivered,
    pushWithoutPull' = pushWithoutPull,
    pushAfterCancel' = (pushAfterCancel or inClosed),
    closedBeforePendingPush' = closedBeforePendingPush,
    endedElementLost' = endedElementLost,
    delaysCancel' = delaysCancel,
    cancelDeferred' = cancelDeferred,
    stageStopped' = stageStopped,
    pushesIgnored' = pushesIgnored,
    ignoredElementLost' = ignoredElementLost,
    lastAction' = BugDeliverPushAfterCancel,
  }

  action bugDeliverCloseBeforePendingPush: bool = all {
    queued,
    outClosed,
    not(inClosed),
    pushing,
    inReady' = inReady,
    pulling' = pulling,
    pushing' = pushing,
    outReady' = outReady,
    inClosed' = true,
    outClosed' = outClosed,
    inFailed' = inFailed,
    queued' = false,
    held' = held,
    chasedPush' = chasedPush,
    chasedPull' = chasedPull,
    pullsDelivered' = pullsDelivered,
    pushesSent' = pushesSent,
    pushesDelivered' = pushesDelivered,
    completeDelivered' = if (not(inFailed)) completeDelivered + 1 else completeDelivered,
    failDelivered' = if (inFailed) failDelivered + 1 else failDelivered,
    cancelDelivered' = cancelDelivered,
    pushWithoutPull' = pushWithoutPull,
    pushAfterCancel' = pushAfterCancel,
    closedBeforePendingPush' = true,
    endedElementLost' = endedElementLost,
    delaysCancel' = delaysCancel,
    cancelDeferred' = cancelDeferred,
    stageStopped' = stageStopped,
    pushesIgnored' = pushesIgnored,
    ignoredElementLost' = ignoredElementLost,
    lastAction' = BugDeliverCloseBeforePendingPush,
  }

  action bugDoubleComplete: bool = all {
    completeDelivered == 1,
    inReady' = inReady,
    pulling' = pulling,
    pushing' = pushing,
    outReady' = outReady,
    inClosed' = inClosed,
    outClosed' = outClosed,
    inFailed' = inFailed,
    queued' = queued,
    held' = held,
    chasedPush' = chasedPush,
    chasedPull' = chasedPull,
    pullsDelivered' = pullsDelivered,
    pushesSent' = pushesSent,
    pushesDelivered' = pushesDelivered,
    completeDelivered' = completeDelivered + 1,
    failDelivered' = failDelivered,
    cancelDelivered' = cancelDelivered,
    pushWithoutPull' = pushWithoutPull,
    pushAfterCancel' = pushAfterCancel,
    closedBeforePendingPush' = closedBeforePendingPush,
    endedElementLost' = endedElementLost,
    delaysCancel' = delaysCancel,
    cancelDeferred' = cancelDeferred,
    stageStopped' = stageStopped,
    pushesIgnored' = pushesIgnored,
    ignoredElementLost' = ignoredElementLost,
    lastAction' = BugDoubleComplete,
  }

  action bugDoublePull: bool = all {
    inReady,
    not(inClosed),
    inReady' = true,
    pulling' = true,
    pushing' = pushing,
    outReady' = outReady,
    inClosed' = inClosed,
    outClosed' = outClosed,
    inFailed' = inFailed,
    queued' = true,
    held' = held,
    chasedPush' = chasedPush,
    chasedPull' = chasedPull,
    pullsDelivered' = pullsDelivered,
    pushesSent' = pushesSent,
    pushesDelivered' = pushesDelivered,
    completeDelivered' = completeDelivered,
    failDelivered' = failDelivered,
    cancelDelivered' = cancelDelivered,
    pushWithoutPull' = pushWithoutPull,
    pushAfterCancel' = pushAfterCancel,
    closedBeforePendingPush' = closedBeforePendingPush,
    endedElementLost' = endedElementLost,
    delaysCancel' = delaysCancel,
    cancelDeferred' = cancelDeferred,
    stageStopped' = stageStopped,
    pushesIgnored' = pushesIgnored,
    ignoredElementLost' = ignoredElementLost,
    lastAction' = BugDoublePull,
  }

  // The pull opens the outlet before the upstream stage has received it.
  action bugPullSkipsDelivery: bool = all {
    inReady,
    not(inClosed),
    inReady' = false,
    pulling' = false,
    pushing' = pushing,
    outReady' = true,
    inClosed' = inClosed,
    outClosed' = outClosed,
    inFailed' = inFailed,
    queued' = true,
    held' = held,
    chasedPush' = chasedPush,
    chasedPull' = chasedPull,
    pullsDelivered' = pullsDelivered,
    pushesSent' = pushesSent,
    pushesDelivered' = pushesDelivered,
    completeDelivered' = completeDelivered,
    failDelivered' = failDelivered,
    cancelDelivered' = cancelDelivered,
    pushWithoutPull' = pushWithoutPull,
    pushAfterCancel' = pushAfterCancel,
    closedBeforePendingPush' = closedBeforePendingPush,
    endedElementLost' = endedElementLost,
    delaysCancel' = delaysCancel,
    cancelDeferred' = cancelDeferred,
    stageStopped' = stageStopped,
    pushesIgnored' = pushesIgnored,
    ignoredElementLost' = ignoredElementLost,
    lastAction' = BugPullSkipsDelivery,
  }

  action bugFailWithoutOutClosed: bool = all {
    not(outClosed),
    inReady' = inReady,
    pulling' = pulling,
    pushing' = pushing,
    outReady' = outReady,
    inClosed' = inClosed,
    outClosed' = false,
    inFailed' = true,
    queued' = true,
    held' = held,
    chasedPush' = chasedPush,
    chasedPull' = chasedPull,
    pullsDelivered' = pullsDelivered,
    pushesSent' = pushesSent,
    pushesDelivered' = pushesDelivered,
    completeDelivered' = completeDelivered,
    failDelivered' = failDelivered,
    cancelDelivered' = cancelDelivered,
    pushWithoutPull' = pushWithoutPull,
    pushAfterCancel' = pushAfterCancel,
    closedBeforePendingPush' = closedBeforePendingPush,
    endedElementLost' = endedElementLost,
    delaysCancel' = delaysCancel,
    cancelDeferred' = cancelDeferred,
    stageStopped' = stageStopped,
    pushesIgnored' = pushesIgnored,
    ignoredElementLost' = ignoredElementLost,
    lastAction' = BugFailWithoutOutClosed,
  }

  action bugLoseCloseOnChasedPush: bool = all {
    chasedPush,
    not(outClosed),
    inReady' = inReady,
    pulling' = pulling,
    pushing' = pushing,
    outReady' = outReady,
    inClosed' = inClosed,
    outClosed' = true,
    inFailed' = inFailed,
    queued' = false,
    held' = held,
    chasedPush' = true,
    chasedPull' = chasedPull,
    pullsDelivered' = pullsDelivered,
    pushesSent' = pushesSent,
    pushesDelivered' = pushesDelivered,
    completeDelivered' = completeDelivered,
    failDelivered' = failDelivered,
    cancelDelivered' = cancelDelivered,
    pushWithoutPull' = pushWithoutPull,
    pushAfterCancel' = pushAfterCancel,
    closedBeforePendingPush' = closedBeforePendingPush,
    endedElementLost' = endedElementLost,
    delaysCancel' = delaysCancel,
    cancelDeferred' = cancelDeferred,
    stageStopped' = stageStopped,
    pushesIgnored' = pushesIgnored,
    ignoredElementLost' = ignoredElementLost,
    lastAction' = BugLoseCloseOnChasedPush,
  }

  action bugLoseCancelOnChasedPull: bool = all {
    chasedPull,
    not(inClosed),
    inReady' = inReady,
    pulling' = pulling,
    pushing' = pushing,
    outReady' = outReady,
    inClosed' = true,
    outClosed' = outClosed,
    inFailed' = inFailed,
    queued' = false,
    held' = held,
    chasedPush' = chasedPush,
    chasedPull' = true,
    pullsDelivered' = pullsDelivered,
    pushesSent' = pushesSent,
    pushesDelivered' = pushesDelivered,
    completeDelivered' = completeDelivered,
    failDelivered' = failDelivered,
    cancelDelivered' = cancelDelivered,
    pushWithoutPull' = pushWithoutPull,
    pushAfterCancel' = pushAfterCancel,
    closedBeforePendingPush' = closedBeforePendingPush,
    endedElementLost' = endedElementLost,
    delaysCancel' = delaysCancel,
    cancelDeferred' = cancelDeferred,
    stageStopped' = stageStopped,
    pushesIgnored' = pushesIgnored,
    ignoredElementLost' = ignoredElementLost,
    lastAction' = BugLoseCancelOnChasedPull,
  }

  // The outlet stays ready after a push that the cancelled peer ignores.
  action bugIgnoredPushKeepsDemand: bool = all {
    outReady,
    not(outClosed),
    inClosed,
    inReady' = inReady,
    pulling' = pulling,
    pushing' = pushing,
    outReady' = outReady,
    inClosed' = inClosed,
    outClosed' = outClosed,
    inFailed' = inFailed,
    queued' = queued,
    held' = held,
    chasedPush' = chasedPush,
    chasedPull' = chasedPull,
    pullsDelivered' = pullsDelivered,
    pushesSent' = pushesSent + 1,
    pushesDelivered' = pushesDelivered,
    completeDelivered' = completeDelivered,
    failDelivered' = failDelivered,
    cancelDelivered' = cancelDelivered,
    pushWithoutPull' = pushWithoutPull,
    pushAfterCancel' = pushAfterCancel,
    closedBeforePendingPush' = closedBeforePendingPush,
    endedElementLost' = endedElementLost,
    delaysCancel' = delaysCancel,
    cancelDeferred' = cancelDeferred,
    stageStopped' = stageStopped,
    pushesIgnored' = pushesIgnored,
    ignoredElementLost' = ignoredElementLost,
    lastAction' = BugIgnoredPushKeepsDemand,
  }

  // The cancellation always clears the slot.
  action bugCancelDropsElementOfEndedUpstream: bool = all {
    not(inClosed),
    outClosed,
    held,
    inReady' = inReady,
    pulling' = pulling,
    pushing' = pushing,
    outReady' = outReady,
    inClosed' = true,
    outClosed' = outClosed,
    inFailed' = inFailed,
    queued' = queued,
    held' = false,
    chasedPush' = chasedPush,
    chasedPull' = false,
    pullsDelivered' = pullsDelivered,
    pushesSent' = pushesSent,
    pushesDelivered' = pushesDelivered,
    completeDelivered' = completeDelivered,
    failDelivered' = failDelivered,
    cancelDelivered' = cancelDelivered,
    pushWithoutPull' = pushWithoutPull,
    pushAfterCancel' = pushAfterCancel,
    closedBeforePendingPush' = closedBeforePendingPush,
    endedElementLost' = true,
    delaysCancel' = delaysCancel,
    cancelDeferred' = cancelDeferred,
    stageStopped' = stageStopped,
    pushesIgnored' = pushesIgnored,
    ignoredElementLost' = ignoredElementLost,
    lastAction' = BugCancelDropsElementOfEndedUpstream,
  }

  // The cancellation never clears the slot.
  action bugCancelKeepsElementOfOpenUpstream: bool = all {
    not(inClosed),
    not(outClosed),
    held,
    not(chasedPull),
    inReady' = inReady,
    pulling' = pulling,
    pushing' = pushing,
    outReady' = outReady,
    inClosed' = true,
    outClosed' = outClosed,
    inFailed' = inFailed,
    queued' = if (not(pulling) and not(pushing)) true else queued,
    held' = held,
    chasedPush' = chasedPush,
    chasedPull' = false,
    pullsDelivered' = pullsDelivered,
    pushesSent' = pushesSent,
    pushesDelivered' = pushesDelivered,
    completeDelivered' = completeDelivered,
    failDelivered' = failDelivered,
    cancelDelivered' = cancelDelivered,
    pushWithoutPull' = pushWithoutPull,
    pushAfterCancel' = pushAfterCancel,
    closedBeforePendingPush' = closedBeforePendingPush,
    endedElementLost' = endedElementLost,
    delaysCancel' = delaysCancel,
    cancelDeferred' = cancelDeferred,
    stageStopped' = stageStopped,
    pushesIgnored' = pushesIgnored,
    ignoredElementLost' = ignoredElementLost,
    lastAction' = BugCancelKeepsElementOfOpenUpstream,
  }

  // The upstream handler runs, and the pull is not counted as delivered.
  action bugPullNotCounted: bool = all {
    queued,
    pulling,
    not(outClosed),
    not(inClosed),
    inReady' = inReady,
    pulling' = false,
    pushing' = pushing,
    outReady' = true,
    inClosed' = inClosed,
    outClosed' = outClosed,
    inFailed' = inFailed,
    queued' = false,
    held' = held,
    chasedPush' = chasedPush,
    chasedPull' = chasedPull,
    pullsDelivered' = pullsDelivered,
    pushesSent' = pushesSent,
    pushesDelivered' = pushesDelivered,
    completeDelivered' = completeDelivered,
    failDelivered' = failDelivered,
    cancelDelivered' = cancelDelivered,
    pushWithoutPull' = pushWithoutPull,
    pushAfterCancel' = pushAfterCancel,
    closedBeforePendingPush' = closedBeforePendingPush,
    endedElementLost' = endedElementLost,
    delaysCancel' = delaysCancel,
    cancelDeferred' = cancelDeferred,
    stageStopped' = stageStopped,
    pushesIgnored' = pushesIgnored,
    ignoredElementLost' = ignoredElementLost,
    lastAction' = BugPullNotCounted,
  }

  // Mutant step for Apalache negative-control verification
  action mutantStep: bool = any { step, bugPushWithoutPull }

  // --- Positive witness runs ---

  run singleElementPullPushCompleteTest =
    init
      .then(pullIn)
      .then(deliverPull)
      .then(pushOut)
      .then(completeOut)
      .then(deliverPush)
      .then(deliverCompleteOrFail)
      .expect(and {
        invariant,
        pushesDelivered == 1,
        completeDelivered == 1,
        failDelivered == 0,
        inClosed,
        outClosed,
      })

  run failAfterPendingPushDeliversElementFirstTest =
    init
      .then(pullIn)
      .then(deliverPull)
      .then(pushOut)
      .then(failOut)
      .then(deliverPush)
      .then(deliverCompleteOrFail)
      .expect(and {
        invariant,
        pushesDelivered == 1,
        failDelivered == 1,
        completeDelivered == 0,
        inClosed,
        outClosed,
      })

  run cancelBeforePushDeliversCancelOnlyTest =
    init
      .then(cancelIn)
      .then(deliverCancel)
      .then(idle)
      .expect(and {
        invariant,
        pushesDelivered == 0,
        cancelDelivered == 1,
        completeDelivered == 0,
        failDelivered == 0,
        inClosed,
        outClosed,
      })

  run chasedPushThenCompleteReenqueuesTest =
    init
      .then(pullInChased)
      .then(deliverChasedPull)
      .then(pushOutChased)
      .then(completeOut)
      .expect(invariant and not(chasedPush) and queued and outClosed)
      .then(deliverPush)
      .then(deliverCompleteOrFail)
      .expect(invariant and pushesDelivered == 1 and completeDelivered == 1)

  run chasedPushThenFailReenqueuesTest =
    init
      .then(pullInChased)
      .then(deliverChasedPull)
      .then(pushOutChased)
      .then(failOut)
      .expect(invariant and not(chasedPush) and queued and outClosed and inFailed)
      .then(deliverPush)
      .then(deliverCompleteOrFail)
      .expect(invariant and pushesDelivered == 1 and failDelivered == 1)

  run chasedPullThenCancelReenqueuesTest =
    init
      .then(pullInChased)
      .then(cancelIn)
      .expect(invariant and not(chasedPull) and queued and inClosed)
      .then(deliverCancel)
      .expect(invariant and cancelDelivered == 1 and inClosed and outClosed)

  // GraphInterpreterPortsSpec.scala:662-683 — "ignore push while cancelling".
  run ignoredPushUsesUpDemandTest =
    init
      .then(pullIn)
      .then(deliverPull)
      .then(cancelIn)
      .then(pushOutIgnored)
      .expect(invariant and not(outReady) and pushing and queued)
      .then(deliverCancel)
      .expect(invariant and pushesDelivered == 0 and cancelDelivered == 1)

  // GraphInterpreterPortsSpec.scala:685-715 — "clear ungrabbed element even when cancelled".
  run cancelDiscardsElementOfOpenUpstreamTest =
    init
      .then(pullIn)
      .then(deliverPull)
      .then(pushOut)
      .then(deliverPush)
      .expect(held)
      .then(cancelIn)
      .expect(invariant and not(held))

  // GraphInterpreter.scala:924-925 and GraphStage.scala:832-852; no upstream case has this order.
  run cancelKeepsElementOfEndedUpstreamTest =
    init
      .then(pullIn)
      .then(deliverPull)
      .then(pushOut)
      .then(completeOut)
      .then(deliverPush)
      .then(cancelIn)
      .expect(invariant and held)
      .then(dropStaleClosedEvent)
      .then(grabIn)
      .expect(invariant and not(held) and completeDelivered == 0 and cancelDelivered == 0)

  // GraphStage.scala:142-145,775-788, confirmed with the published pekko-stream artifact; no
  // upstream case looks at the inlet during the delay.
  run deferredCancelKeepsArrivingElementTest =
    init
      .then(selectDelayedCancel)
      .then(pullIn)
      .then(deliverPull)
      .then(deferCancelIn)
      .then(pushOut)
      .then(ignorePush)
      .expect(invariant and held and pushesDelivered == 0 and not(inClosed))
      .then(grabIn)
      .then(pullIn)
      .then(deliverPull)
      .then(pushOut)
      .then(ignorePush)
      .expect(invariant and held)
      .then(fireDeferredCancel)
      .expect(invariant and not(held) and inClosed)
      .then(deliverCancel)
      .expect(invariant and cancelDelivered == 1)

  run deferredStageEndsWithUpstreamTest =
    init
      .then(selectDelayedCancel)
      .then(pullIn)
      .then(deliverPull)
      .then(deferCancelIn)
      .then(pushOut)
      .then(completeOut)
      .then(ignorePush)
      .then(endDeferredStage)
      .expect(invariant and stageStopped and held and completeDelivered == 0 and cancelDelivered == 0)

  // --- Negative-control runs ---

  run bugDeferredCancelDropsElementTest =
    init
      .then(selectDelayedCancel)
      .then(pullIn)
      .then(deliverPull)
      .then(deferCancelIn)
      .then(pushOut)
      .then(bugDeferredCancelDropsElement)
      .expect(not(deferredCancelKeepsElement) and not(invariant))

  run bugDeferredCancelRunsOnPushTest =
    init
      .then(selectDelayedCancel)
      .then(pullIn)
      .then(deliverPull)
      .then(deferCancelIn)
      .then(pushOut)
      .then(bugDeferredCancelRunsOnPush)
      .expect(not(noPushDeliveredAfterCancel) and not(invariant))

  run bugPullNotCountedTest =
    init
      .then(pullIn)
      .then(bugPullNotCounted)
      .then(pushOut)
      .expect(not(noPushWithoutPull) and not(invariant))

  run bugIgnoredPushKeepsDemandTest =
    init
      .then(pullIn)
      .then(deliverPull)
      .then(cancelIn)
      .then(bugIgnoredPushKeepsDemand)
      .then(bugIgnoredPushKeepsDemand)
      .expect(not(noPushWithoutPull) and not(invariant))

  run bugCancelDropsElementOfEndedUpstreamTest =
    init
      .then(pullIn)
      .then(deliverPull)
      .then(pushOut)
      .then(completeOut)
      .then(deliverPush)
      .then(bugCancelDropsElementOfEndedUpstream)
      .expect(not(cancelKeepsElementOfEndedUpstream) and not(invariant))

  run bugCancelKeepsElementOfOpenUpstreamTest =
    init
      .then(pullIn)
      .then(deliverPull)
      .then(pushOut)
      .then(deliverPush)
      .then(bugCancelKeepsElementOfOpenUpstream)
      .expect(not(cancelDiscardsElementOfOpenUpstream) and not(invariant))

  run bugPushWithoutPullTest =
    init
      .then(bugPushWithoutPull)
      .expect(not(noPushWithoutPull) and not(invariant))

  run bugDeliverPushAfterCancelTest =
    init
      .then(pullIn)
      .then(deliverPull)
      .then(pushOut)
      .then(cancelIn)
      .then(bugDeliverPushAfterCancel)
      .expect(not(noPushDeliveredAfterCancel) and not(invariant))

  run bugDeliverCloseBeforePendingPushTest =
    init
      .then(pullIn)
      .then(deliverPull)
      .then(pushOut)
      .then(completeOut)
      .then(bugDeliverCloseBeforePendingPush)
      .expect(not(pendingPushDeliveredBeforeClose) and not(invariant))

  run bugDoubleCompleteTest =
    init
      .then(completeOut)
      .then(deliverCompleteOrFail)
      .then(bugDoubleComplete)
      .expect(not(terminalSignalAtMostOnce) and not(invariant))

  run bugDoublePullTest =
    init
      .then(bugDoublePull)
      .expect(not(atMostOneActivePhase) and not(invariant))

  run bugPullSkipsDeliveryTest =
    init
      .then(bugPullSkipsDelivery)
      .then(pushOut)
      .expect(not(noPushWithoutPull) and not(invariant))

  run bugFailWithoutOutClosedTest =
    init
      .then(bugFailWithoutOutClosed)
      .expect(not(failedFlagRequiresOutClosed) and not(invariant))

  run bugLoseCloseOnChasedPushTest =
    init
      .then(pullInChased)
      .then(deliverChasedPull)
      .then(pushOutChased)
      .then(bugLoseCloseOnChasedPush)
      .expect(not(noChasedPushWhenClosed) and not(invariant))

  run bugLoseCancelOnChasedPullTest =
    init
      .then(pullInChased)
      .then(bugLoseCancelOnChasedPull)
      .expect(not(noChasedPullWhenCancelled) and not(invariant))
}
