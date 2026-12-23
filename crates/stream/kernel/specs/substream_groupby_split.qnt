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
//   substream is pushed to `out` (`:449`, `:502`), `cancelTimer(key)` when the substream is pulled
//   (`:545`), and `onTimer` (`:511-520`), which only takes the substream off `activeSubstreamsMap`.
//   A source that downstream has goes on working after that.
// - `impl/fusing/StreamOfStreams.scala:580-775` (`Split`) and `TooManySubstreamsOpenException.scala`.
//
// Deliberate differences from Pekko: none for `groupBy`.
//
// Left out:
// - `Split` books no subscription timer in this port yet (#2576).
// - A substream that is recreated beside a forgotten one of the same key, and the demand of `out` while
//   the stage holds an element for a forgotten substream. `substream_edges_test.rs` tests both.
// - While a substream waits for demand on `out`, only the timers, the abort, that demand and, once `out`
//   is cancelled, the cancellation of the other substream are modelled.
module substream_groupby_split {
  pure val MAX_SUBSTREAMS = 2

  // A slot is closed, open with its first element not yet pulled, or open and pulled.
  pure val SUB_CLOSED = 0
  pure val SUB_FIRST_PENDING = 1
  pure val SUB_ACTIVE = 2
  pure val RETIRED = 2

  type Action = Init | ConfigureSplitEagerCancel | ConfigureSplitAfter | EnableRecreationMode | OpenSubstream
    | OpenSubstreamWithoutDemand | DownstreamTakesWaiting | SplitRolloverToNextSubstream | ResumeSkipOnError
    | HoldNextElementBackpressure | SubstreamPullDeliversPending | SubstreamCancel | SubscriptionTimeout
    | ElementReachesItsSubstream | LongWait | OnUpstreamFinish | OnMasterDownstreamCancel | OnUpstreamFailureAbort

  type Stage = {
    // 0 = groupBy, 1 = splitWhen, 2 = splitAfter.
    opMode: int,
    allowRecreation: bool,
    eagerCancel: bool,
    sub0: int,
    sub1: int,
    // The slots whose consumer waits for an element. It does not pull again before that element.
    demand: Set[int],
    closedSubstreams: int,
    // The slot whose element the stage holds, or -1.
    nextElemOwner: int,
    // The slot whose handle waits for demand on `out`, or -1.
    waiting: int,
    // The booked subscription timers, the earliest deadline first: the slot of the timer's key, or
    // `RETIRED` when the key cannot come back. With recreation each slot has a key of its own.
    timers: List[int],
    booked: int,
    // The open substreams of `groupBy` that the stage has forgotten after their timeout.
    forgotten: Set[int],
    // `substreamsJustStared`: the slots that had to wait for `out` and were not pulled yet, and how many
    // such substreams were cancelled, which Pekko never takes off the set.
    justStarted: Set[int],
    cancelledStarts: int,
    keepGoing: bool,
    splitRolloverCount: int,
    parentInPulled: bool,
    parentPullOverlapCount: int,
    outPulled: bool,
    upstreamClosed: bool,
    downstreamClosed: bool,
    stageCompleted: bool,
    stageFailed: bool,
    // For the invariants only: a substream opened beyond the budget, first elements that the completion
    // of the stage took from substreams that downstream could still pull in time, and the held elements
    // that were neither delivered nor cancelled.
    overBudget: bool,
    lostFirstElements: int,
    heldElements: int,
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
  // `activeSubstreamsMap` has no forgotten substream, but `firstPushCounter` still counts them.
  pure def activeCount(g: Stage): int = slotActiveCount(g.sub0, g.sub1) - g.forgotten.size()
  pure def firstPushCount(g: Stage): int = slotFirstPushCount(g.sub0, g.sub1)
  pure def slot(g: Stage, i: int): int = if (i == 0) g.sub0 else g.sub1
  pure def isActive(g: Stage, i: int): bool = slot(g, i) != SUB_CLOSED and not(g.forgotten.contains(i))
  pure def withSlot(g: Stage, i: int, state: int): Stage =
    val idle = { ...g, demand: g.demand.exclude(Set(i)) }
    if (i == 0) { ...idle, sub0: state } else { ...idle, sub1: state }

  pure def withTimers(g: Stage, timers: List[int]): Stage = { ...g, timers: timers, booked: timers.length() }
  // `scheduleOnce(key, timeout)` replaces a timer that the key still has.
  pure def timerCancelled(g: Stage, i: int): Stage = withTimers(g, g.timers.select(t => t != i))
  pure def timerBooked(g: Stage, i: int): Stage =
    if (g.opMode == 0) withTimers(g, timerCancelled(g, i).timers.append(i)) else g

  // `in` is pulled. A second pull before the element arrived is counted: it fails the real stage.
  pure def pulledParent(g: Stage): Stage = {
    ...g,
    parentInPulled: true,
    parentPullOverlapCount: g.parentPullOverlapCount + (if (g.parentInPulled) 1 else 0),
  }

  // The stage stops, and every substream, timer and held element goes with it.
  pure def stopped(g: Stage): Stage = {
    ...withTimers(g, List()),
    sub0: SUB_CLOSED, sub1: SUB_CLOSED, nextElemOwner: -1, waiting: -1, forgotten: Set(), justStarted: Set(),
    demand: Set(),
    cancelledStarts: 0, keepGoing: false, parentInPulled: false, outPulled: false, upstreamClosed: true,
    downstreamClosed: true, heldElements: 0,
  }
  // Once `out` is cancelled, Pekko may complete the stage before every substream got its first element.
  pure def completed(g: Stage): Stage =
    val late = g.forgotten.filter(i => slot(g, i) == SUB_FIRST_PENDING).size()
    val lost = if (g.downstreamClosed) 0 else firstPushCount(g) - late
    { ...stopped(g), stageCompleted: true, lostFirstElements: g.lostFirstElements + lost }
  pure def failed(g: Stage): Stage = { ...stopped(g), stageFailed: true }

  pure def INITIAL: Stage = {
    opMode: 0, allowRecreation: false, eagerCancel: false, sub0: SUB_CLOSED, sub1: SUB_CLOSED, demand: Set(),
    closedSubstreams: 0,
    nextElemOwner: -1, waiting: -1, timers: List(), booked: 0, forgotten: Set(), justStarted: Set(),
    cancelledStarts: 0, keepGoing: false, splitRolloverCount: 0,
    parentInPulled: false, parentPullOverlapCount: 0, outPulled: false, upstreamClosed: false, downstreamClosed: false,
    stageCompleted: false, stageFailed: false, overBudget: false, lostFirstElements: 0,
    heldElements: 0,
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
    keepGoing: g.opMode != 0 or g.keepGoing, parentInPulled: false,
    overBudget: g.opMode == 0 and (activeCount(g) + g.closedSubstreams) >= MAX_SUBSTREAMS,
  }

  // `in` has demand, or gets it when `out` is pulled.
  pure def elementCanArrive(g: Stage): bool = g.parentInPulled or not(g.outPulled or g.downstreamClosed)

  // An element with a new key, or the first element of a split, arrives while `out` has demand: the
  // handle is pushed and its timer booked (`:447-449`). Beyond the budget the decider stops the stage.
  action openSubstream: bool = all {
    elementCanArrive(s),
    not(s.upstreamClosed), not(s.downstreamClosed), s.waiting == -1, s.nextElemOwner == -1,
    s.opMode == 0 or s.sub0 == SUB_CLOSED,
    val free = if (s.sub0 == SUB_CLOSED) 0 else 1
    val affordable = canOpenSubstream(activeCount(s), s.closedSubstreams, MAX_SUBSTREAMS)
    all {
      slot(s, free) == SUB_CLOSED or not(affordable),
      goesTo(OpenSubstream,
      if (s.opMode == 0 and not(affordable)) failed(s)
      else { ...timerBooked(opened(s, free), free), outPulled: false }),
    },
  }

  // The same for `groupBy` without demand on `out`: the handle waits, and no timer is booked yet. A
  // timer that the key had before still runs. Once `out` is cancelled, the substream waits for good.
  action openSubstreamWithoutDemand: bool = all {
    s.opMode == 0, not(s.upstreamClosed), s.waiting == -1, s.nextElemOwner == -1,
    s.parentInPulled, not(s.outPulled),
    canOpenSubstream(activeCount(s), s.closedSubstreams, MAX_SUBSTREAMS),
    val free = if (s.sub0 == SUB_CLOSED) 0 else 1
    all {
      slot(s, free) == SUB_CLOSED,
      goesTo(OpenSubstreamWithoutDemand,
        { ...opened(s, free), waiting: free, keepGoing: true, justStarted: s.justStarted.union(Set(free)) }),
    },
  }

  // `onPull` pushes the waiting handle and books its timer (`:500-502`).
  action downstreamTakesWaiting: bool = all {
    s.waiting != -1, not(s.downstreamClosed),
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
    not(s.upstreamClosed), s.waiting == -1, s.nextElemOwner == -1, elementCanArrive(s),
    goesTo(ResumeSkipOnError, { ...s, parentInPulled: true, outPulled: not(s.downstreamClosed) }),
  }

  // An element arrives for a substream without demand, and the stage holds it. A `groupBy` substream
  // that nobody has pulled yet can own it too, but no forgotten one.
  action holdNextElementBackpressure: bool = all {
    not(s.upstreamClosed), s.waiting == -1, s.nextElemOwner == -1, elementCanArrive(s),
    val open = Set(0, 1).filter(i => isActive(s, i) and not(s.demand.contains(i)) and (s.opMode == 0 or slot(s, i) == SUB_ACTIVE))
    val pulled = open.filter(i => slot(s, i) == SUB_ACTIVE)
    val owners = if (pulled != Set()) pulled else open
    all {
      open != Set(),
      goesTo(HoldNextElementBackpressure, {
        ...s, nextElemOwner: if (owners.contains(0)) 0 else 1, heldElements: s.heldElements + 1, parentInPulled: false,
        outPulled: not(s.downstreamClosed),
      }),
    },
  }

  // An element arrives for a `groupBy` substream whose consumer waits for it (`:475-476`).
  action elementReachesItsSubstream: bool = all {
    s.opMode == 0, not(s.upstreamClosed), s.waiting == -1, s.nextElemOwner == -1,
    elementCanArrive(s),
    val waiting = s.demand.filter(i => isActive(s, i))
    all {
      waiting != Set(),
      goesTo(ElementReachesItsSubstream, {
        ...s, demand: s.demand.exclude(Set(if (waiting.contains(0)) 0 else 1)), parentInPulled: false,
        outPulled: not(s.downstreamClosed),
      }),
    },
  }

  pure def withoutHeldElement(g: Stage): Stage = { ...g, nextElemOwner: -1, heldElements: g.heldElements - 1 }
  // `needToPull` and the pull that follows it.
  pure def pulledIfNeeded(g: Stage): Stage =
    if (g.nextElemOwner == -1 and g.waiting == -1 and not(g.upstreamClosed) and not(g.parentInPulled)) pulledParent(g)
    else g

  // `tryCompleteAll` (`:423-428`).
  pure def triedToComplete(g: Stage): Stage =
    if (activeCount(g) == 0 or (g.nextElemOwner == -1 and firstPushCount(g) == 0)) completed(g) else g
  // The interpreter completes a stage whose ports are all closed unless it asked to keep going.
  pure def settled(g: Stage): Stage =
    if (not(g.stageCompleted) and g.upstreamClosed and g.downstreamClosed and not(g.keepGoing)) completed(g) else g

  // The substream leaves `activeSubstreamsMap`, and its key is retired unless it may come back.
  pure def forgot(g: Stage, i: int): Stage =
    if (g.forgotten.contains(i)) g
    else {
      ...g, forgotten: g.forgotten.union(Set(i)),
      closedSubstreams: nextClosedAfterSubstreamClose(g.closedSubstreams, g.allowRecreation),
    }

  // `completeSubStream` (`:529-535`). It does not cancel the timer of the key.
  pure def slotClosed(g: Stage, i: int): Stage =
    val rest = withSlot(forgot(g, i), i, SUB_CLOSED)
    val timers = if (g.allowRecreation) g.timers else g.timers.foldl(List(), (l, t) => l.append(if (t == i) RETIRED else t))
    {
      ...withTimers(rest, timers), forgotten: rest.forgotten.exclude(Set(i)), justStarted: g.justStarted.exclude(Set(i)),
      cancelledStarts: g.cancelledStarts + (if (g.justStarted.contains(i)) 1 else 0),
    }

  // `:544-558`: a pull of a substream cancels the timer of its key, then delivers its first element or the
  // held one, or pulls `in`. After the end of `in`, a substream that got its last element is closed.
  pure def groupByPulled(g: Stage, i: int): Stage =
    val takesFirst = slot(g, i) == SUB_FIRST_PENDING
    val waitingStarts = g.justStarted.exclude(Set(i))
    val open = timerCancelled(withSlot(g, i, SUB_ACTIVE), i)
    val served =
      if (takesFirst) {
        ...open, justStarted: waitingStarts,
        keepGoing: g.keepGoing and (waitingStarts != Set() or g.cancelledStarts > 0),
      }
      else if (g.nextElemOwner == i) withoutHeldElement(open)
      else { ...pulledIfNeeded(open), demand: open.demand.union(Set(i)) }
    settled(if (g.upstreamClosed and served.nextElemOwner != i) triedToComplete(slotClosed(served, i)) else served)

  pure def splitPulled(g: Stage, i: int): Stage =
    val takesFirst = slot(g, i) == SUB_FIRST_PENDING
    val open = withSlot(g, i, SUB_ACTIVE)
    val served =
      if (takesFirst) { ...open, keepGoing: g.upstreamClosed or g.downstreamClosed }
      else if (g.nextElemOwner == i) withoutHeldElement(open)
      else { ...pulledIfNeeded(open), demand: open.demand.union(Set(i)) }
    if (g.upstreamClosed and served.nextElemOwner == -1) completed(withSlot(served, i, SUB_CLOSED)) else served

  action substreamPullDeliversPending: bool = all {
    s.waiting == -1,
    val i =
      if (s.sub0 == SUB_FIRST_PENDING) 0
      else if (s.sub1 == SUB_FIRST_PENDING) 1
      else if (s.nextElemOwner != -1) s.nextElemOwner
      else if (s.sub0 == SUB_ACTIVE and not(s.demand.contains(0))) 0
      else 1
    all {
      slot(s, i) != SUB_CLOSED, not(s.demand.contains(i)),
      goesTo(SubstreamPullDeliversPending, if (s.opMode == 0) groupByPulled(s, i) else splitPulled(s, i)),
    },
  }

  // `:560-566`: the consumer cancels a `groupBy` substream, which drops the element held for it.
  pure def groupByCancelled(g: Stage, i: int): Stage =
    val rest = slotClosed(if (g.nextElemOwner == i) withoutHeldElement(g) else g, i)
    val onlyWaiting = activeCount(rest) == 1 and rest.waiting != -1
    if (g.downstreamClosed and (activeCount(rest) == 0 or onlyWaiting)) completed(rest)
    else if (g.upstreamClosed) triedToComplete(rest)
    else pulledIfNeeded(rest)

  // `:719-728`: the cancellation of a split's substream.
  pure def splitCancelled(g: Stage, i: int): Stage =
    val rest = withSlot(if (g.nextElemOwner == i) withoutHeldElement(g) else g, i, SUB_CLOSED)
    if (g.eagerCancel or g.downstreamClosed or g.upstreamClosed) completed(rest) else rest

  // Slot 1 first, so that slot 0 can hold an element meanwhile.
  action substreamCancel: bool = all {
    s.waiting == -1 or s.downstreamClosed,
    val i = if (s.sub1 != SUB_CLOSED and s.waiting != 1) 1 else 0
    all {
      slot(s, i) != SUB_CLOSED, s.waiting != i,
      goesTo(SubstreamCancel, if (s.opMode == 0) groupByCancelled(s, i) else splitCancelled(s, i)),
    },
  }

  // `onTimer` (`:511-520`): the earliest timer fires, and the stage forgets the active substream of its
  // key, if any. The held element stays, and `in` is not pulled.
  pure def timedOut(g: Stage): Stage =
    val i = g.timers[0]
    val rest = withTimers(g, g.timers.tail())
    if (i == RETIRED or not(isActive(g, i))) rest
    else if (g.upstreamClosed) triedToComplete(forgot(rest, i))
    else forgot(rest, i)

  // Only the stage books timers, so without one nothing happens.
  action subscriptionTimeout: bool = all { s.timers.length() > 0, goesTo(SubscriptionTimeout, timedOut(s)) }

  // Much time passes while no timer is booked.
  action longWait: bool = all { s.timers.length() == 0, goesTo(LongWait, s) }

  // `:464`: the completion waits for first elements and the held element.
  action onUpstreamFinish: bool = all {
    not(s.upstreamClosed), s.waiting == -1,
    val after = triedToComplete({ ...s, keepGoing: true, parentInPulled: false, upstreamClosed: true })
    goesTo(OnUpstreamFinish, after),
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
    elementReachesItsSubstream,
    substreamPullDeliversPending,
    substreamCancel,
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
  // An element that the stage holds stays until its substream takes it or is cancelled, even when the
  // substream is forgotten.
  val heldElementHasAnOwner = and {
    s.nextElemOwner != -1 implies slot(s, s.nextElemOwner) != SUB_CLOSED,
    s.heldElements == (if (s.nextElemOwner == -1) 0 else 1),
  }
  val abortDrainsAllSubstreams =
    s.stageFailed implies (activeCount(s) == 0 and s.nextElemOwner == -1 and s.timers.length() == 0)
  val noReentrantDoublePull = s.parentPullOverlapCount == 0
  // A `groupBy` substream that downstream got and nobody pulled has a timer until the stage forgets it.
  // A substream that was pulled has none.
  val onlyAnUnusedHandleHasATimer = Set(0, 1).forall(i =>
    val booked = s.timers.select(t => t == i).length()
    and {
      s.opMode == 0 and slot(s, i) == SUB_FIRST_PENDING and isActive(s, i) and s.waiting != i implies booked == 1,
      slot(s, i) == SUB_ACTIVE implies booked == 0,
    })

  val invariant = and {
    budgetNeverExceeded,
    firstPushKeptAliveBeforeComplete,
    heldElementHasAnOwner,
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

  // Without recreation, the keys of closed substreams use up the budget too.
  run closedKeysCountAgainstTheBudgetTest =
    init.then(openSubstream).then(substreamCancel).then(openSubstream).then(substreamCancel)
      .expect(invariant and s.closedSubstreams == 2)
      .then(openSubstream).expect(invariant and s.stageFailed)

  run upstreamFailureAbortsSubstreamsTest =
    init.then(openSubstream).then(onUpstreamFailureAbort).expect(invariant and s.stageFailed)

  run finishWaitsForTheFirstElementTest =
    init.then(openSubstream).then(onUpstreamFinish)
      .expect(invariant and not(s.stageCompleted) and s.keepGoing and s.booked == 1)

  // The stage forgets the substream but still holds its element, so `in` waits. The consumer that comes
  // late gets both elements, and then its key is closed.
  run timeoutOfAnUnusedSubstreamTest =
    init.then(openSubstream).then(holdNextElementBackpressure).expect(not(s.parentInPulled) and s.booked == 1)
      .then(subscriptionTimeout)
      .expect(invariant and s.forgotten == Set(0) and s.nextElemOwner == 0 and not(s.parentInPulled) and s.booked == 0)
      .then(substreamPullDeliversPending).then(substreamPullDeliversPending)
      .expect(invariant and s.sub0 == SUB_ACTIVE and s.nextElemOwner == -1 and not(s.parentInPulled))
      .then(substreamPullDeliversPending).expect(invariant and s.parentInPulled)

  // The consumer of a forgotten substream cancels it, and the stage drops the held element.
  run cancelAfterTheTimeoutFreesTheStageTest =
    init.then(openSubstream).then(holdNextElementBackpressure).then(subscriptionTimeout).then(substreamCancel)
      .expect(invariant and s.sub0 == SUB_CLOSED and s.closedSubstreams == 1 and s.parentInPulled)

  // Each substream has a timer of its own, and a pull ends only its own timer.
  run timersAreIndependentTest =
    init.then(openSubstream).then(openSubstream).expect(s.booked == 2)
      .then(substreamPullDeliversPending).expect(s.booked == 1)
      .then(subscriptionTimeout).expect(invariant and s.sub0 == SUB_ACTIVE and s.forgotten == Set(1))
      .then(longWait).expect(invariant and s.sub0 == SUB_ACTIVE)

  // The timer runs from the push of the handle, not from the opening of the substream.
  run waitingSubstreamHasNoTimerTest =
    init.then(openSubstream).then(substreamPullDeliversPending).then(substreamPullDeliversPending)
      .then(openSubstreamWithoutDemand).then(longWait).expect(s.waiting == 1 and s.booked == 0)
      .then(downstreamTakesWaiting).expect(s.booked == 1)
      .then(subscriptionTimeout).expect(invariant and s.sub0 == SUB_ACTIVE and s.forgotten == Set(1))

  run timeoutCompletesAFinishedStreamTest =
    init.then(openSubstream).then(onUpstreamFinish).expect(not(s.stageCompleted))
      .then(subscriptionTimeout).expect(invariant and s.stageCompleted)

  // A timeout does not cancel the stage, although nobody listens any more. The end of `in` completes it.
  run timeoutLeavesAnAbandonedStageTest =
    init.then(openSubstream).then(onMasterDownstreamCancel).then(subscriptionTimeout)
      .expect(invariant and not(s.stageCompleted) and s.forgotten == Set(0))
      .then(onUpstreamFinish).expect(invariant and s.stageCompleted)

  // A cancellation before the first pull leaves the timer, which then finds no substream.
  run timerOutlivesACancelledSubstreamTest =
    init.then(openSubstream).then(substreamCancel).expect(s.booked == 1)
      .then(subscriptionTimeout).expect(invariant and s.booked == 0 and s.closedSubstreams == 1)

  // That timer forgets a new substream of the same key that still waits for `out`. Its own timer then
  // finds nothing, and its consumer still gets the first element.
  run oldTimerHitsARecreatedSubstreamTest =
    init.then(enableRecreationMode).then(openSubstream).then(substreamCancel).then(openSubstreamWithoutDemand)
      .expect(s.booked == 1 and s.waiting == 0)
      .then(subscriptionTimeout).expect(invariant and s.forgotten == Set(0) and s.waiting == 0)
      .then(downstreamTakesWaiting).then(subscriptionTimeout).then(substreamPullDeliversPending)
      .expect(invariant and s.sub0 == SUB_ACTIVE and s.forgotten == Set(0))

  // The handover of a new substream books the timer of its key anew.
  run recreatedSubstreamReplacesTheTimerTest =
    init.then(enableRecreationMode).then(openSubstream).then(substreamCancel).then(openSubstream)
      .expect(invariant and s.booked == 1)
      .then(subscriptionTimeout).expect(invariant and s.forgotten == Set(0) and s.booked == 0)

  // `firstPushCounter` still counts a forgotten substream: a finished stream waits for its consumer.
  run forgottenFirstElementDelaysTheCompletionTest =
    init.then(openSubstream).then(substreamPullDeliversPending).then(openSubstream).then(subscriptionTimeout)
      .then(onUpstreamFinish).expect(invariant and not(s.stageCompleted) and s.forgotten == Set(1))
      .then(substreamPullDeliversPending).expect(invariant and s.stageCompleted)

  // A key that comes after `out` was cancelled waits for good, and the stage stops with the last other
  // substream.
  run waitingSubstreamDoesNotKeepAnAbandonedStageTest =
    init.then(openSubstream).then(substreamPullDeliversPending).then(substreamPullDeliversPending)
      .then(onMasterDownstreamCancel).then(openSubstreamWithoutDemand)
      .expect(invariant and s.waiting == 1 and not(s.stageCompleted))
      .then(substreamCancel).expect(invariant and s.stageCompleted)

  // After the end of `in`, the pulled substream ends with its element, and the stage completes when it
  // forgets the other one.
  run finishedStreamClosesEachSubstreamTest =
    init.then(openSubstream).then(openSubstream).then(onUpstreamFinish).then(substreamPullDeliversPending)
      .expect(invariant and s.sub0 == SUB_CLOSED and s.sub1 == SUB_FIRST_PENDING and s.booked == 1)
      .then(subscriptionTimeout).expect(invariant and s.stageCompleted)

  run cancelDropsTheHeldElementTest =
    init.then(openSubstream).then(substreamPullDeliversPending).then(holdNextElementBackpressure)
      .expect(not(s.parentInPulled))
      .then(substreamCancel).expect(invariant and s.sub0 == SUB_CLOSED and s.parentInPulled)

  // The demand of a second substream finds `in` already pulled.
  run doublePullTest =
    init.then(openSubstream).then(openSubstream)
      .then(substreamPullDeliversPending).then(substreamPullDeliversPending)
      .then(substreamPullDeliversPending).expect(s.parentInPulled and s.demand == Set(0))
      .then(substreamPullDeliversPending).expect(invariant and s.demand == Set(0, 1))

  run elementReachesItsSubstreamTest =
    init.then(openSubstream).then(substreamPullDeliversPending).then(substreamPullDeliversPending)
      .then(elementReachesItsSubstream).expect(invariant and s.demand == Set() and not(s.parentInPulled))
      .then(substreamPullDeliversPending).expect(s.parentInPulled)
      .then(elementReachesItsSubstream).expect(invariant and s.demand == Set())
}
