// SPDX-License-Identifier: Apache-2.0
//
// Licensed to the Apache Software Foundation (ASF) under one or more
// license agreements; and to You under the Apache License, version 2.0:
//
//   https://www.apache.org/licenses/LICENSE-2.0
//
// This file is part of the Apache Pekko project, which was derived from Akka.
//
// Copyright (C) 2009-2022 Lightbend Inc. <https://www.lightbend.com>
//
// Licensed under the Apache License, Version 2.0. See LICENSE-APACHE and NOTICE
// at the repository root.
//
// This file has been modified from the Apache Pekko original.

// spec-kind: interface
// The substreams of `groupBy`, `splitWhen` and `splitAfter`: the budget of `maxSubstreams`, the first
// element of a substream, the one element the stage holds for a busy substream, the demand on `in`,
// and the subscription timers of `groupBy`.
//
// Pekko v2.0.0 (commit 9fbd2283b1cf701c90a1223bf621942c191db61f):
// - `impl/fusing/StreamOfStreams.scala:385-575` (`GroupBy`): `scheduleOnce(key, timeout)` when the
//   substream is pushed to `out` (`:449`, `:502`), `cancelTimer(key)` when the substream is pulled,
//   and `onTimer` (`:511-520`).
// - `impl/fusing/StreamOfStreams.scala:580-775` (`Split`) and `TooManySubstreamsOpenException.scala`.
//
// Deliberate differences from Pekko:
// - `onTimer` closes the substream as its cancellation does: it drops the element held for the
//   substream, pulls `in`, and cancels the stage when `out` is closed and no substream is left. Pekko
//   does none of these, and the stage then waits for good.
// - A consumer that pulls after the timeout sees a `SubscriptionTimeoutError`. In Pekko it still gets
//   the first element of a substream that the stage has forgotten.
// - Dropping a handle that was pulled cancels its substream. A Scala source has no such moment.
//
// Left out: `Split` books no subscription timer in this port yet. While a substream waits for demand on
// `out`, only the timers, the abort and that demand are modelled.
module substream_groupby_split {
  pure val MAX_SUBSTREAMS = 2

  // A slot is closed, open with its first element not yet pulled, or open and pulled.
  pure val SUB_CLOSED = 0
  pure val SUB_FIRST_PENDING = 1
  pure val SUB_ACTIVE = 2

  type Action = Init | ConfigureSplitEagerCancel | ConfigureSplitAfter | EnableRecreationMode | OpenSubstream
    | OpenSubstreamWithoutDemand | DownstreamTakesWaiting | SplitRolloverToNextSubstream | ResumeSkipOnError
    | HoldNextElementBackpressure | SubstreamPullDeliversPending | SubstreamCancel | SubstreamHandleDropped
    | SubscriptionTimeout | LongWait | OnUpstreamFinish | OnMasterDownstreamCancel | OnUpstreamFailureAbort

  type Stage = {
    // 0 = groupBy, 1 = splitWhen, 2 = splitAfter.
    opMode: int,
    allowRecreation: bool,
    eagerCancel: bool,
    sub0: int,
    sub1: int,
    closedSubstreams: int,
    // The slot whose element the stage holds, or -1.
    nextElemOwner: int,
    // The slot whose handle waits for demand on `out`, or -1.
    waiting: int,
    // The slots whose subscription timer the stage has booked, the earliest deadline first.
    timers: List[int],
    booked: int,
    keepGoing: bool,
    splitRolloverCount: int,
    parentInPulled: bool,
    parentPullOverlapCount: int,
    outPulled: bool,
    upstreamClosed: bool,
    downstreamClosed: bool,
    stageCompleted: bool,
    stageFailed: bool,
    // For the invariants only: a substream opened beyond the budget, and first elements that the
    // completion of the stage dropped.
    overBudget: bool,
    lostFirstElements: int,
  }

  var lastAction: Action
  var s: Stage

  // `require(maxSubstreams > 0)` and the budget check (`StreamOfStreams.scala:391`, `:481-486`).
  pure def isValidMaxSubstreams(maxSub: int): bool = maxSub >= 1
  pure def canOpenSubstream(active: int, closed: int, maxSub: int): bool = (active + closed) < maxSub
  pure def nextClosedAfterSubstreamClose(closed: int, allowRecreation: bool): int =
    if (allowRecreation) closed else (closed + 1)

  pure def slotActiveCount(s0: int, s1: int): int =
    (if (s0 != SUB_CLOSED) 1 else 0) + (if (s1 != SUB_CLOSED) 1 else 0)
  pure def slotFirstPushCount(s0: int, s1: int): int =
    (if (s0 == SUB_FIRST_PENDING) 1 else 0) + (if (s1 == SUB_FIRST_PENDING) 1 else 0)
  pure def activeCount(g: Stage): int = slotActiveCount(g.sub0, g.sub1)
  pure def firstPushCount(g: Stage): int = slotFirstPushCount(g.sub0, g.sub1)
  pure def slot(g: Stage, i: int): int = if (i == 0) g.sub0 else g.sub1
  pure def withSlot(g: Stage, i: int, state: int): Stage =
    if (i == 0) { ...g, sub0: state } else { ...g, sub1: state }

  pure def withTimers(g: Stage, timers: List[int]): Stage = { ...g, timers: timers, booked: timers.length() }
  pure def timerBooked(g: Stage, i: int): Stage =
    if (g.opMode == 0) withTimers(g, g.timers.append(i)) else g
  pure def timerCancelled(g: Stage, i: int): Stage = withTimers(g, g.timers.select(t => t != i))

  // `in` is pulled. A second pull before the element arrived is counted: it fails the real stage.
  pure def pulledParent(g: Stage): Stage = {
    ...g,
    parentInPulled: true,
    parentPullOverlapCount: g.parentPullOverlapCount + (if (g.parentInPulled) 1 else 0),
  }

  // The stage stops, and every substream, timer and held element goes with it.
  pure def stopped(g: Stage): Stage = {
    ...withTimers(g, List()),
    sub0: SUB_CLOSED, sub1: SUB_CLOSED, nextElemOwner: -1, waiting: -1, keepGoing: false, parentInPulled: false,
    outPulled: false, upstreamClosed: true, downstreamClosed: true,
  }
  pure def completed(g: Stage): Stage =
    { ...stopped(g), stageCompleted: true, lostFirstElements: g.lostFirstElements + firstPushCount(g) }
  pure def failed(g: Stage): Stage = { ...stopped(g), stageFailed: true }

  pure def INITIAL: Stage = {
    opMode: 0, allowRecreation: false, eagerCancel: false, sub0: SUB_CLOSED, sub1: SUB_CLOSED, closedSubstreams: 0,
    nextElemOwner: -1, waiting: -1, timers: List(), booked: 0, keepGoing: false, splitRolloverCount: 0,
    parentInPulled: false, parentPullOverlapCount: 0, outPulled: false, upstreamClosed: false, downstreamClosed: false,
    stageCompleted: false, stageFailed: false, overBudget: false, lostFirstElements: 0,
  }

  action init: bool = all { lastAction' = Init, s' = INITIAL }

  action goesTo(taken: Action, after: Stage): bool = all {
    not(s.stageCompleted), not(s.stageFailed), lastAction' = taken, s' = after,
  }

  action configure(taken: Action, after: Stage): bool = all { s == INITIAL, goesTo(taken, after) }
  action configureSplitEagerCancel: bool =
    configure(ConfigureSplitEagerCancel, { ...INITIAL, opMode: 1, eagerCancel: true })
  action configureSplitAfter: bool = configure(ConfigureSplitAfter, { ...INITIAL, opMode: 2 })
  action enableRecreationMode: bool = configure(EnableRecreationMode, { ...INITIAL, allowRecreation: true })

  // The state with a new substream whose handle is not handed over yet.
  pure def opened(g: Stage, i: int): Stage = {
    ...withSlot(g, i, SUB_FIRST_PENDING),
    keepGoing: true, parentInPulled: false,
    overBudget: g.opMode == 0 and (activeCount(g) + g.closedSubstreams) >= MAX_SUBSTREAMS,
  }

  // An element with a new key, or the first element of a split, arrives while `out` has demand: the
  // handle is pushed and its timer booked (`:447-449`). Beyond the budget the decider stops the stage.
  action openSubstream: bool = all {
    not(s.upstreamClosed), not(s.downstreamClosed), s.waiting == -1, s.nextElemOwner == -1,
    s.opMode == 0 or s.sub0 == SUB_CLOSED,
    val free = if (s.sub0 == SUB_CLOSED) 0 else 1
    goesTo(OpenSubstream,
      if (s.opMode == 0 and not(canOpenSubstream(activeCount(s), s.closedSubstreams, MAX_SUBSTREAMS))) failed(s)
      else { ...timerBooked(opened(s, free), free), outPulled: false }),
  }

  // The same for `groupBy` without demand on `out`: the handle waits, and no timer runs yet.
  action openSubstreamWithoutDemand: bool = all {
    s.opMode == 0, not(s.upstreamClosed), not(s.downstreamClosed), s.waiting == -1, s.nextElemOwner == -1,
    s.parentInPulled, not(s.outPulled),
    canOpenSubstream(activeCount(s), s.closedSubstreams, MAX_SUBSTREAMS),
    val free = if (s.sub0 == SUB_CLOSED) 0 else 1
    goesTo(OpenSubstreamWithoutDemand, { ...opened(s, free), waiting: free }),
  }

  // `onPull` pushes the waiting handle and books its timer (`:500-502`).
  action downstreamTakesWaiting: bool = all {
    s.waiting != -1,
    goesTo(DownstreamTakesWaiting, { ...timerBooked(s, s.waiting), waiting: -1 }),
  }

  // `:642-675`, `:729-755`: the substream ends after its elements were delivered, and the next one
  // opens. This uses no budget.
  action splitRolloverToNextSubstream: bool = all {
    s.opMode != 0, not(s.upstreamClosed), not(s.downstreamClosed), s.sub0 == SUB_ACTIVE, s.nextElemOwner == -1,
    s.splitRolloverCount < 4,
    goesTo(SplitRolloverToNextSubstream,
      { ...opened(s, 0), splitRolloverCount: s.splitRolloverCount + 1, outPulled: false }),
  }

  // `:484-493`: the key function or the predicate fails and the decider resumes.
  action resumeSkipOnError: bool = all {
    not(s.upstreamClosed), s.waiting == -1, s.nextElemOwner == -1,
    goesTo(ResumeSkipOnError, { ...s, parentInPulled: true, outPulled: not(s.downstreamClosed) }),
  }

  // An element arrives for a substream without demand, and the stage holds it. A `groupBy` substream
  // that nobody has pulled yet can own it too.
  action holdNextElementBackpressure: bool = all {
    not(s.upstreamClosed), s.waiting == -1, s.nextElemOwner == -1,
    s.sub0 == SUB_ACTIVE or s.sub1 == SUB_ACTIVE or (s.opMode == 0 and activeCount(s) > 0),
    val owner =
      if (s.sub0 == SUB_ACTIVE) 0 else if (s.sub1 == SUB_ACTIVE) 1 else if (s.sub0 != SUB_CLOSED) 0 else 1
    goesTo(HoldNextElementBackpressure,
      { ...s, nextElemOwner: owner, parentInPulled: false, outPulled: not(s.downstreamClosed) }),
  }

  // Closes slot `i` and frees its budget if the key may come back (`completeSubStream`).
  pure def slotClosed(g: Stage, i: int): Stage = {
    ...timerCancelled(withSlot(g, i, SUB_CLOSED), i),
    closedSubstreams:
      if (g.opMode == 0) nextClosedAfterSubstreamClose(g.closedSubstreams, g.allowRecreation) else g.closedSubstreams,
    nextElemOwner: if (g.nextElemOwner == i) -1 else g.nextElemOwner,
  }

  // `:544-558`: a pull of a substream cancels its timer, then delivers its first element or the held
  // one, or pulls `in`. After the end of `in`, a substream that got its last element is closed.
  action substreamPullDeliversPending: bool = all {
    s.waiting == -1, activeCount(s) > 0,
    val i =
      if (s.sub0 == SUB_FIRST_PENDING) 0
      else if (s.sub1 == SUB_FIRST_PENDING) 1
      else if (s.nextElemOwner != -1) s.nextElemOwner
      else if (s.sub0 == SUB_ACTIVE) 0
      else 1
    val takesFirst = slot(s, i) == SUB_FIRST_PENDING
    val takesHeld = not(takesFirst) and s.nextElemOwner == i
    val pulled = { ...timerCancelled(withSlot(s, i, SUB_ACTIVE), i), nextElemOwner: if (takesHeld) -1 else s.nextElemOwner }
    val alive = {
      ...pulled,
      keepGoing: if (takesFirst) (firstPushCount(pulled) > 0 or s.upstreamClosed or s.downstreamClosed) else s.keepGoing,
    }
    val needsParent = not(takesFirst) and not(takesHeld) and not(s.upstreamClosed) and not(s.parentInPulled)
    goesTo(SubstreamPullDeliversPending,
      if (s.upstreamClosed and firstPushCount(pulled) == 0 and pulled.nextElemOwner == -1) completed(slotClosed(pulled, i))
      else if (s.upstreamClosed and pulled.nextElemOwner != i) slotClosed(alive, i)
      else if (needsParent) pulledParent(alive)
      else alive),
  }

  // The stage after the substream in slot `i` is closed by its consumer or by its timer.
  pure def withoutSubstream(g: Stage, i: int): Stage =
    val rest = slotClosed(g, i)
    val drained = firstPushCount(rest) == 0 and rest.nextElemOwner == -1
    if (g.eagerCancel or (g.downstreamClosed and activeCount(rest) == 0) or (g.upstreamClosed and drained)) completed(rest)
    else if (g.opMode == 0 and not(g.upstreamClosed) and rest.nextElemOwner == -1 and g.waiting == -1
      and not(g.parentInPulled)) pulledParent(rest)
    else rest

  // `:560-566`, `:719-728`: the consumer cancels a substream; slot 1 first, so that slot 0 can hold an
  // element meanwhile.
  action substreamCancel: bool = all {
    s.waiting == -1, activeCount(s) > 0,
    goesTo(SubstreamCancel, withoutSubstream(s, if (s.sub1 != SUB_CLOSED) 1 else 0)),
  }

  // The consumer of a pulled substream drops its handle.
  action substreamHandleDropped: bool = all {
    s.opMode == 0, s.waiting == -1, s.sub0 == SUB_ACTIVE,
    goesTo(SubstreamHandleDropped, withoutSubstream(s, 0)),
  }

  // The earliest booked timer fires. Only the stage books timers, so without one nothing happens.
  action subscriptionTimeout: bool = all {
    s.timers.length() > 0,
    goesTo(SubscriptionTimeout, withoutSubstream(s, s.timers[0])),
  }

  // Much time passes while no timer is booked.
  action longWait: bool = all { s.timers.length() == 0, goesTo(LongWait, s) }

  // `:464`: the completion waits for first elements and the held element.
  action onUpstreamFinish: bool = all {
    not(s.upstreamClosed), s.waiting == -1,
    val drained = firstPushCount(s) == 0 and s.nextElemOwner == -1
    goesTo(OnUpstreamFinish,
      if (drained) completed(s) else { ...s, keepGoing: true, parentInPulled: false, upstreamClosed: true }),
  }

  // `:466`, `:637-640`: the open substreams outlive `out`.
  action onMasterDownstreamCancel: bool = all {
    not(s.downstreamClosed), s.waiting == -1,
    goesTo(OnMasterDownstreamCancel,
      if (activeCount(s) == 0) completed(s) else { ...s, keepGoing: true, outPulled: false, downstreamClosed: true }),
  }

  action onUpstreamFailureAbort: bool = all { not(s.upstreamClosed), goesTo(OnUpstreamFailureAbort, failed(s)) }

  action step: bool = any {
    configureSplitEagerCancel,
    configureSplitAfter,
    enableRecreationMode,
    openSubstream,
    openSubstreamWithoutDemand,
    downstreamTakesWaiting,
    splitRolloverToNextSubstream,
    resumeSkipOnError,
    holdNextElementBackpressure,
    substreamPullDeliversPending,
    substreamCancel,
    substreamHandleDropped,
    subscriptionTimeout,
    longWait,
    onUpstreamFinish,
    onMasterDownstreamCancel,
    onUpstreamFailureAbort,
  }

  val budgetNeverExceeded =
    not(s.overBudget) and (s.opMode == 0 implies activeCount(s) + s.closedSubstreams <= MAX_SUBSTREAMS)
  val firstPushKeptAliveBeforeComplete =
    s.lostFirstElements == 0 and (s.stageCompleted implies (activeCount(s) == 0 and s.nextElemOwner == -1))
  val heldElemOwnerIsOpen = s.nextElemOwner != -1 implies slot(s, s.nextElemOwner) != SUB_CLOSED
  val abortDrainsAllSubstreams =
    s.stageFailed implies (activeCount(s) == 0 and s.nextElemOwner == -1 and s.timers.length() == 0)
  val noReentrantDoublePull = s.parentPullOverlapCount == 0
  // A `groupBy` substream that downstream got and nobody pulled ends by its timer, so it cannot hold
  // up the stage. A substream that waits for demand or that was pulled has no timer.
  val onlyAnUnusedHandleHasATimer = Set(0, 1).forall(i =>
    s.timers.select(t => t == i).length() ==
      (if (s.opMode == 0 and slot(s, i) == SUB_FIRST_PENDING and s.waiting != i) 1 else 0))

  val invariant = and {
    budgetNeverExceeded,
    firstPushKeptAliveBeforeComplete,
    heldElemOwnerIsOpen,
    abortDrainsAllSubstreams,
    noReentrantDoublePull,
    onlyAnUnusedHandleHasATimer,
  }

  // A is pulled, B opens, A holds an element, B is cancelled, and A still delivers its element.
  run groupByBudgetAndBackpressureTest =
    init.then(openSubstream).then(substreamPullDeliversPending).then(resumeSkipOnError).then(openSubstream)
      .then(holdNextElementBackpressure).then(substreamCancel)
      .expect(invariant and s.sub0 == SUB_ACTIVE and s.sub1 == SUB_CLOSED and s.nextElemOwner == 0)
      .then(onUpstreamFinish).then(substreamPullDeliversPending)
      .expect(and {
        invariant, isValidMaxSubstreams(2), not(isValidMaxSubstreams(0)), not(canOpenSubstream(2, 0, 2)),
        s.stageCompleted,
      })

  run groupByRecreationAndMasterCancelTest =
    init.then(enableRecreationMode).then(openSubstream).then(substreamCancel).then(openSubstream)
      .then(onMasterDownstreamCancel).then(substreamCancel)
      .expect(and {
        invariant, nextClosedAfterSubstreamClose(0, true) == 0, nextClosedAfterSubstreamClose(0, false) == 1,
        s.closedSubstreams == 0, s.stageCompleted,
      })

  run splitAfterRolloverBeyondMaxTest =
    init.then(configureSplitAfter).then(openSubstream).then(substreamPullDeliversPending)
      .then(splitRolloverToNextSubstream).then(substreamPullDeliversPending)
      .then(splitRolloverToNextSubstream).then(substreamPullDeliversPending)
      .then(splitRolloverToNextSubstream).then(substreamPullDeliversPending)
      .then(onUpstreamFinish)
      .expect(invariant and s.splitRolloverCount == 3 and s.closedSubstreams == 0 and s.stageCompleted)

  run splitEagerCancelAndAbortTest =
    init.then(configureSplitEagerCancel).then(openSubstream).then(substreamCancel)
      .expect(invariant and s.stageCompleted)

  run groupByOverMaxFailsTest =
    init.then(openSubstream).then(openSubstream).then(openSubstream).expect(invariant and s.stageFailed)

  run upstreamFailureAbortsSubstreamsTest =
    init.then(openSubstream).then(onUpstreamFailureAbort).expect(invariant and s.stageFailed)

  run finishWaitsForTheFirstElementTest =
    init.then(openSubstream).then(onUpstreamFinish)
      .expect(invariant and not(s.stageCompleted) and s.keepGoing and s.booked == 1)

  // The held element of an unused substream goes with it, and the stage asks for the next element.
  run timeoutOfAnUnusedSubstreamTest =
    init.then(openSubstream).then(holdNextElementBackpressure).expect(not(s.parentInPulled) and s.booked == 1)
      .then(subscriptionTimeout)
      .expect(invariant and s.sub0 == SUB_CLOSED and s.nextElemOwner == -1 and s.parentInPulled and s.booked == 0)
      .then(openSubstream).then(substreamPullDeliversPending).expect(invariant and s.sub0 == SUB_ACTIVE)

  // Each substream has a timer of its own, and a pull ends only its own timer.
  run timersAreIndependentTest =
    init.then(openSubstream).then(openSubstream).expect(s.booked == 2)
      .then(substreamPullDeliversPending).expect(s.booked == 1)
      .then(subscriptionTimeout).expect(invariant and s.sub0 == SUB_ACTIVE and s.sub1 == SUB_CLOSED)
      .then(longWait).expect(invariant and s.sub0 == SUB_ACTIVE)

  // The timer runs from the push of the handle, not from the opening of the substream.
  run waitingSubstreamHasNoTimerTest =
    init.then(openSubstream).then(substreamPullDeliversPending).then(substreamPullDeliversPending)
      .then(openSubstreamWithoutDemand).then(longWait).expect(s.waiting == 1 and s.booked == 0)
      .then(downstreamTakesWaiting).expect(s.booked == 1)
      .then(subscriptionTimeout).expect(invariant and s.sub0 == SUB_ACTIVE and s.sub1 == SUB_CLOSED)

  run timeoutCompletesAFinishedStreamTest =
    init.then(openSubstream).then(onUpstreamFinish).expect(not(s.stageCompleted))
      .then(subscriptionTimeout).expect(invariant and s.stageCompleted)

  run timeoutCancelsAnAbandonedStageTest =
    init.then(openSubstream).then(onMasterDownstreamCancel).expect(not(s.stageCompleted))
      .then(subscriptionTimeout).expect(invariant and s.stageCompleted)

  // After the end of `in`, the pulled substream ends with its element and the other one by its timer.
  run finishedStreamClosesEachSubstreamTest =
    init.then(openSubstream).then(openSubstream).then(onUpstreamFinish).then(substreamPullDeliversPending)
      .expect(invariant and s.sub0 == SUB_CLOSED and s.sub1 == SUB_FIRST_PENDING and s.booked == 1)
      .then(subscriptionTimeout).expect(invariant and s.stageCompleted)

  run droppedHandleFreesTheStageTest =
    init.then(openSubstream).then(substreamPullDeliversPending).then(holdNextElementBackpressure)
      .expect(not(s.parentInPulled))
      .then(substreamHandleDropped).expect(invariant and s.sub0 == SUB_CLOSED and s.parentInPulled)

  run doublePullTest =
    init.then(openSubstream).then(substreamPullDeliversPending).then(substreamPullDeliversPending)
      .then(substreamPullDeliversPending).expect(invariant and s.parentInPulled)
}
