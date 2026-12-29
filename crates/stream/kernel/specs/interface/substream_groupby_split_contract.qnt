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
// and the subscription timers of `groupBy` and of the splits.
//
// Pekko v2.0.0 (commit 9fbd2283b1cf701c90a1223bf621942c191db61f):
// - `impl/fusing/StreamOfStreams.scala:385-575` (`GroupBy`): `scheduleOnce(key, timeout)` when the
//   substream is pushed to `out` (`:449`, `:502`), `cancelTimer(key)` when the substream is pulled
//   (`:545`), and `onTimer` (`:511-520`), which only takes the substream off `activeSubstreamsMap`.
//   A source that downstream has goes on working after that.
// - `impl/fusing/StreamOfStreams.scala:580-775` (`Split`): one timer, booked when the substream is
//   pushed to `out` (`:679`) and cancelled when it is pulled (`:707`). `onTimer` (`:683`) only times out
//   the source. The stage keeps the substream and its first element, so it neither pulls `in` for
//   another substream nor completes with `in`.
// - `stage/GraphStage.scala:1811-1816` (`SubSourceOutlet.timeout`) and
//   `TooManySubstreamsOpenException.scala`.
//
// Deliberate differences from Pekko: none.
//
// Left out:
// - What a split does with an element that finds no substream, and with a substream that is cancelled
//   while the strategy resumes or `out` is closed (`StreamOfStreams.scala:637-675`, `:719-755`):
//   `split_handover_contract.qnt` models both, the empty substream behind a `Source.single` included.
// - A substream that is recreated beside a forgotten one of the same key, and the demand of `out` while
//   the stage holds an element for a forgotten substream. `substream_edges_test.rs` tests both.
// - While a substream waits for demand on `out`, only the timers, the abort, that demand and, once `out`
//   is cancelled, the cancellation of the other substream are modelled.
module substream_groupby_split_contract {
  pure val MAX_SUBSTREAMS = 2

  // A slot is closed, open with its first element not yet pulled, or open and pulled. The substream of a
  // split may also have timed out: its source is dead, and the stage still waits for its first pull.
  pure val SUB_CLOSED = 0
  pure val SUB_FIRST_PENDING = 1
  pure val SUB_ACTIVE = 2
  pure val SUB_TIMED_OUT = 3
  pure val RETIRED = 2
  pure val NO_TIMER = -1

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
    demand0: bool,
    demand1: bool,
    closedSubstreams: int,
    // The slot whose element the stage holds, or -1.
    nextElemOwner: int,
    // The slot whose handle waits for demand on `out`, or -1.
    waiting: int,
    // The booked subscription timers, the earliest deadline first: the slot of the timer's key, or
    // `RETIRED` when the key cannot come back, or `NO_TIMER`. With recreation each slot has a key of its
    // own. The budget allows two timers, and one more is for a stage that breaks it.
    timer0: int,
    timer1: int,
    timer2: int,
    booked: int,
    // The open substreams of `groupBy` that the stage has forgotten after their timeout.
    forgotten0: bool,
    forgotten1: bool,
    // `substreamsJustStared`: the slots that had to wait for `out` and were not pulled yet, and how many
    // such substreams were cancelled, which Pekko never takes off the set.
    justStarted0: bool,
    justStarted1: bool,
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

  // Apalache copies an argument to every place that uses it. A definition that uses its state or its slot
  // more than once therefore binds it to a name first, which keeps the check fast.

  // `require(maxSubstreams > 0)` and the budget check (`StreamOfStreams.scala:391`, `:481-486`).
  pure def isValidMaxSubstreams(maxSub: int): bool = maxSub >= 1
  pure def canOpenSubstream(active: int, closed: int, maxSub: int): bool = (active + closed) < maxSub
  pure def nextClosedAfterSubstreamClose(closed: int, allowRecreation: bool): int =
    if (allowRecreation) closed else (closed + 1)

  pure def one(flag: bool): int = if (flag) 1 else 0
  pure def slotActiveCount(s0: int, s1: int): int =
    (if (s0 != SUB_CLOSED) 1 else 0) + (if (s1 != SUB_CLOSED) 1 else 0)
  pure def slotFirstPushCount(s0: int, s1: int): int =
    one(s0 == SUB_FIRST_PENDING or s0 == SUB_TIMED_OUT) + one(s1 == SUB_FIRST_PENDING or s1 == SUB_TIMED_OUT)
  // `activeSubstreamsMap` has no forgotten substream, but `firstPushCounter` still counts them.
  pure def activeCount(raw: Stage): int =
    val g = raw
    slotActiveCount(g.sub0, g.sub1) - one(g.forgotten0) - one(g.forgotten1)
  pure def firstPushCount(raw: Stage): int =
    val g = raw
    slotFirstPushCount(g.sub0, g.sub1)
  pure def slot(raw: Stage, i: int): int =
    val g = raw
    if (i == 0) g.sub0 else g.sub1
  pure def isForgotten(raw: Stage, i: int): bool =
    val g = raw
    if (i == 0) g.forgotten0 else g.forgotten1
  pure def demands(raw: Stage, i: int): bool =
    val g = raw
    if (i == 0) g.demand0 else g.demand1
  pure def hasJustStarted(raw: Stage, i: int): bool =
    val g = raw
    if (i == 0) g.justStarted0 else g.justStarted1
  pure def isActive(raw: Stage, at: int): bool =
    val g = raw
    val i = at
    slot(g, i) != SUB_CLOSED and not(isForgotten(g, i))
  pure def withSlot(raw: Stage, i: int, state: int): Stage =
    val g = raw
    if (i == 0) { ...g, sub0: state, demand0: false } else { ...g, sub1: state, demand1: false }
  pure def withDemand(raw: Stage, i: int, waits: bool): Stage =
    val g = raw
    if (i == 0) { ...g, demand0: waits } else { ...g, demand1: waits }
  pure def withForgotten(raw: Stage, i: int, late: bool): Stage =
    val g = raw
    if (i == 0) { ...g, forgotten0: late } else { ...g, forgotten1: late }
  pure def withJustStarted(raw: Stage, i: int, started: bool): Stage =
    val g = raw
    if (i == 0) { ...g, justStarted0: started } else { ...g, justStarted1: started }

  pure def withTimers(g: Stage, a: int, b: int, c: int): Stage =
    { ...g, timer0: a, timer1: b, timer2: c, booked: one(a != NO_TIMER) + one(b != NO_TIMER) + one(c != NO_TIMER) }
  // `scheduleOnce(key, timeout)` replaces a timer that the key still has.
  pure def timerCancelled(raw: Stage, at: int): Stage =
    val g = raw
    val i = at
    if (g.timer0 == i) withTimers(g, g.timer1, g.timer2, NO_TIMER)
    else if (g.timer1 == i) withTimers(g, g.timer0, g.timer2, NO_TIMER)
    else if (g.timer2 == i) withTimers(g, g.timer0, g.timer1, NO_TIMER)
    else g
  pure def timerAppended(raw: Stage, at: int): Stage =
    val g = raw
    val i = at
    if (g.timer0 == NO_TIMER) withTimers(g, i, NO_TIMER, NO_TIMER)
    else if (g.timer1 == NO_TIMER) withTimers(g, g.timer0, i, NO_TIMER)
    else withTimers(g, g.timer0, g.timer1, i)
  pure def timerBooked(raw: Stage, at: int): Stage =
    val g = raw
    val i = at
    timerAppended(timerCancelled(g, i), i)
  pure def retired(timer: int, i: int): int = if (timer == i) RETIRED else timer

  // `in` is pulled. A second pull before the element arrived is counted: it fails the real stage.
  pure def pulledParent(raw: Stage): Stage =
    val g = raw
    {
      ...g,
      parentInPulled: true,
      parentPullOverlapCount: g.parentPullOverlapCount + (if (g.parentInPulled) 1 else 0),
    }

  // The stage stops, and every substream, timer and held element goes with it.
  pure def stopped(g: Stage): Stage = {
    ...withTimers(g, NO_TIMER, NO_TIMER, NO_TIMER),
    sub0: SUB_CLOSED, sub1: SUB_CLOSED, nextElemOwner: -1, waiting: -1, forgotten0: false, forgotten1: false,
    justStarted0: false, justStarted1: false, demand0: false, demand1: false,
    cancelledStarts: 0, keepGoing: false, parentInPulled: false, outPulled: false, upstreamClosed: true,
    downstreamClosed: true, heldElements: 0,
  }
  // Once `out` is cancelled, Pekko may complete the stage before every substream got its first element.
  pure def completed(raw: Stage): Stage =
    val g = raw
    val late = one(g.forgotten0 and g.sub0 == SUB_FIRST_PENDING) + one(g.forgotten1 and g.sub1 == SUB_FIRST_PENDING)
    val lost = if (g.downstreamClosed) 0 else firstPushCount(g) - late
    { ...stopped(g), stageCompleted: true, lostFirstElements: g.lostFirstElements + lost }
  pure def failed(g: Stage): Stage = { ...stopped(g), stageFailed: true }

  pure def INITIAL: Stage = {
    opMode: 0, allowRecreation: false, eagerCancel: false, sub0: SUB_CLOSED, sub1: SUB_CLOSED, demand0: false,
    demand1: false, timer0: NO_TIMER, timer1: NO_TIMER, timer2: NO_TIMER, forgotten0: false, forgotten1: false,
    justStarted0: false, justStarted1: false,
    closedSubstreams: 0,
    nextElemOwner: -1, waiting: -1, booked: 0,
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
  pure def opened(raw: Stage, i: int): Stage =
    val g = raw
    {
      ...withSlot(g, i, SUB_FIRST_PENDING),
      keepGoing: g.opMode != 0 or g.keepGoing, parentInPulled: false,
      overBudget: g.opMode == 0 and (activeCount(g) + g.closedSubstreams) >= MAX_SUBSTREAMS,
    }

  // `in` has demand, or gets it when `out` is pulled. A split with a substream does not pull `in` for `out`
  // (`:629-634`).
  pure def elementCanArrive(raw: Stage): bool =
    val g = raw
    g.parentInPulled or (not(g.outPulled or g.downstreamClosed) and (g.opMode == 0 or g.sub0 == SUB_CLOSED))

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
        { ...withJustStarted(opened(s, free), free, true), waiting: free, keepGoing: true }),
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
      { ...timerBooked(opened(s, 0), 0), splitRolloverCount: s.splitRolloverCount + 1, outPulled: false }),
  }

  // `:484-493`, `:748-753`: the key function or the predicate fails and the decider resumes. A split asks
  // the decider only while it has a substream.
  action resumeSkipOnError: bool = all {
    s.opMode == 0 or s.sub0 != SUB_CLOSED,
    not(s.upstreamClosed), s.waiting == -1, s.nextElemOwner == -1, elementCanArrive(s),
    goesTo(ResumeSkipOnError, { ...s, parentInPulled: true, outPulled: not(s.downstreamClosed) }),
  }

  pure def canHold(raw: Stage, at: int): bool =
    val g = raw
    val i = at
    isActive(g, i) and not(demands(g, i)) and (g.opMode == 0 or slot(g, i) == SUB_ACTIVE)
  // An element arrives for a substream without demand, and the stage holds it. A `groupBy` substream
  // that nobody has pulled yet can own it too, but no forgotten one.
  action holdNextElementBackpressure: bool = all {
    not(s.upstreamClosed), s.waiting == -1, s.nextElemOwner == -1, elementCanArrive(s),
    val owns0 = canHold(s, 0)
    val owns1 = canHold(s, 1)
    val owner = if (owns0 and (s.sub0 == SUB_ACTIVE or not(owns1 and s.sub1 == SUB_ACTIVE))) 0 else 1
    all {
      owns0 or owns1,
      goesTo(HoldNextElementBackpressure, {
        ...s, nextElemOwner: owner, heldElements: s.heldElements + 1, parentInPulled: false,
        outPulled: not(s.downstreamClosed),
      }),
    },
  }

  // An element arrives for a `groupBy` substream whose consumer waits for it (`:475-476`).
  action elementReachesItsSubstream: bool = all {
    s.opMode == 0, not(s.upstreamClosed), s.waiting == -1, s.nextElemOwner == -1,
    elementCanArrive(s),
    val waits0 = s.demand0 and isActive(s, 0)
    all {
      waits0 or (s.demand1 and isActive(s, 1)),
      goesTo(ElementReachesItsSubstream, {
        ...withDemand(s, if (waits0) 0 else 1, false), parentInPulled: false,
        outPulled: not(s.downstreamClosed),
      }),
    },
  }

  pure def withoutHeldElement(raw: Stage): Stage =
    val g = raw
    { ...g, nextElemOwner: -1, heldElements: g.heldElements - 1 }
  // `needToPull` and the pull that follows it.
  pure def pulledIfNeeded(raw: Stage): Stage =
    val g = raw
    if (g.nextElemOwner == -1 and g.waiting == -1 and not(g.upstreamClosed) and not(g.parentInPulled)) pulledParent(g)
    else g

  // `tryCompleteAll` (`:423-428`).
  pure def triedToComplete(raw: Stage): Stage =
    val g = raw
    if (activeCount(g) == 0 or (g.nextElemOwner == -1 and firstPushCount(g) == 0)) completed(g) else g
  // The interpreter completes a stage whose ports are all closed unless it asked to keep going.
  pure def settled(raw: Stage): Stage =
    val g = raw
    if (not(g.stageCompleted) and g.upstreamClosed and g.downstreamClosed and not(g.keepGoing)) completed(g) else g

  // The substream leaves `activeSubstreamsMap`, and its key is retired unless it may come back.
  pure def forgot(raw: Stage, at: int): Stage =
    val g = raw
    val i = at
    if (isForgotten(g, i)) g
    else {
      ...withForgotten(g, i, true),
      closedSubstreams: nextClosedAfterSubstreamClose(g.closedSubstreams, g.allowRecreation),
    }

  // `completeSubStream` (`:529-535`). It does not cancel the timer of the key.
  pure def slotClosed(raw: Stage, at: int): Stage =
    val g = raw
    val i = at
    val rest = withSlot(forgot(g, i), i, SUB_CLOSED)
    val timed = if (g.allowRecreation) rest
      else withTimers(rest, retired(g.timer0, i), retired(g.timer1, i), retired(g.timer2, i))
    {
      ...withJustStarted(withForgotten(timed, i, false), i, false),
      cancelledStarts: g.cancelledStarts + one(hasJustStarted(g, i)),
    }

  // `:544-558`: a pull of a substream cancels the timer of its key, then delivers its first element or the
  // held one, or pulls `in`. After the end of `in`, a substream that got its last element is closed.
  pure def groupByPulled(raw: Stage, at: int): Stage =
    val g = raw
    val i = at
    val takesFirst = slot(g, i) == SUB_FIRST_PENDING
    val othersStart = hasJustStarted(g, 1 - i)
    val open = timerCancelled(withSlot(g, i, SUB_ACTIVE), i)
    val served =
      if (takesFirst) {
        ...withJustStarted(open, i, false), keepGoing: g.keepGoing and (othersStart or g.cancelledStarts > 0),
      }
      else if (g.nextElemOwner == i) withoutHeldElement(open)
      else withDemand(pulledIfNeeded(open), i, true)
    settled(if (g.upstreamClosed and served.nextElemOwner != i) triedToComplete(slotClosed(served, i)) else served)

  pure def splitPulled(raw: Stage, at: int): Stage =
    val g = raw
    val i = at
    val takesFirst = slot(g, i) == SUB_FIRST_PENDING
    val open = timerCancelled(withSlot(g, i, SUB_ACTIVE), i)
    val served =
      if (takesFirst) { ...open, keepGoing: false }
      else if (g.nextElemOwner == i) withoutHeldElement(open)
      else withDemand(pulledIfNeeded(open), i, true)
    if (g.upstreamClosed and served.nextElemOwner == -1) completed(withSlot(served, i, SUB_CLOSED)) else served

  action substreamPullDeliversPending: bool = all {
    s.waiting == -1,
    val i =
      if (s.sub0 == SUB_FIRST_PENDING) 0
      else if (s.sub1 == SUB_FIRST_PENDING) 1
      else if (s.nextElemOwner != -1) s.nextElemOwner
      else if (s.sub0 == SUB_ACTIVE and not(s.demand0)) 0
      else 1
    all {
      slot(s, i) != SUB_CLOSED, not(demands(s, i)),
      goesTo(SubstreamPullDeliversPending, if (s.opMode == 0) groupByPulled(s, i) else splitPulled(s, i)),
    },
  }

  // `:560-566`: the consumer cancels a `groupBy` substream, which drops the element held for it.
  pure def groupByCancelled(raw: Stage, at: int): Stage =
    val g = raw
    val i = at
    val rest = slotClosed(if (g.nextElemOwner == i) withoutHeldElement(g) else g, i)
    val onlyWaiting = activeCount(rest) == 1 and rest.waiting != -1
    if (g.downstreamClosed and (activeCount(rest) == 0 or onlyWaiting)) completed(rest)
    else if (g.upstreamClosed) triedToComplete(rest)
    else pulledIfNeeded(rest)

  // `:719-727`: the cancellation of a split's substream under `Stop`.
  pure def splitCancelled(raw: Stage, at: int): Stage =
    val g = raw
    val i = at
    completed(timerCancelled(withSlot(if (g.nextElemOwner == i) withoutHeldElement(g) else g, i, SUB_CLOSED), i))

  // Slot 1 first, so that slot 0 can hold an element meanwhile.
  action substreamCancel: bool = all {
    s.waiting == -1 or s.downstreamClosed, s.opMode == 0 or s.eagerCancel,
    val i = if (s.sub1 != SUB_CLOSED and s.waiting != 1) 1 else 0
    all {
      slot(s, i) != SUB_CLOSED, slot(s, i) != SUB_TIMED_OUT, s.waiting != i,
      goesTo(SubstreamCancel, if (s.opMode == 0) groupByCancelled(s, i) else splitCancelled(s, i)),
    },
  }

  // `onTimer` (`:511-520`, `:683`): the earliest timer fires. For GroupBy, the stage forgets the
  // active substream of its key (keeping any held element and without pulling `in`). For Split,
  // only the source of the substream times out. Nothing else changes.
  pure def timedOut(raw: Stage): Stage =
    val g = raw
    val i = g.timer0
    val rest = withTimers(g, g.timer1, g.timer2, NO_TIMER)
    if (g.opMode != 0) withSlot(rest, i, SUB_TIMED_OUT)
    else if (i == RETIRED or not(isActive(g, i))) rest
    else if (g.upstreamClosed) triedToComplete(forgot(rest, i))
    else forgot(rest, i)

  // Only the stage books timers, so without one nothing happens.
  action subscriptionTimeout: bool = all { s.booked > 0, goesTo(SubscriptionTimeout, timedOut(s)) }

  // Much time passes while no timer is booked.
  action longWait: bool = all { s.booked == 0, goesTo(LongWait, s) }

  // `:464`: the completion waits for first elements and the held element.
  action onUpstreamFinish: bool = all {
    not(s.upstreamClosed), s.waiting == -1,
    val after = triedToComplete({ ...s, keepGoing: true, parentInPulled: false, upstreamClosed: true })
    goesTo(OnUpstreamFinish, after),
  }

  // `:466`, `:637-640`: the open substreams outlive `out`. A split keeps going only for a first element.
  action onMasterDownstreamCancel: bool = all {
    not(s.downstreamClosed), s.waiting == -1,
    goesTo(OnMasterDownstreamCancel,
      if (activeCount(s) == 0) completed(s)
      else { ...s, keepGoing: s.opMode == 0 or s.keepGoing, outPulled: false, downstreamClosed: true }),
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
    s.stageFailed implies (activeCount(s) == 0 and s.nextElemOwner == -1 and s.booked == 0)
  val noReentrantDoublePull = s.parentPullOverlapCount == 0
  // A `groupBy` substream that downstream got and nobody pulled has a timer until the stage forgets it.
  // A substream that was pulled has none.
  pure def timersAreRight(raw: Stage, at: int): bool =
    val g = raw
    val i = at
    val booked = one(g.timer0 == i) + one(g.timer1 == i) + one(g.timer2 == i)
    and {
      slot(g, i) == SUB_FIRST_PENDING and isActive(g, i) and g.waiting != i implies booked == 1,
      slot(g, i) == SUB_ACTIVE or slot(g, i) == SUB_TIMED_OUT implies booked == 0,
    }
  val onlyAnUnusedHandleHasATimer = timersAreRight(s, 0) and timersAreRight(s, 1)
  // `:683`: the timeout of a split neither frees the stage for another substream nor ends it.
  val splitTimeoutKeepsTheStage =
    (lastAction == SubscriptionTimeout and s.opMode != 0) implies
      (s.sub0 == SUB_TIMED_OUT and s.keepGoing and not(s.parentInPulled) and not(s.stageCompleted))

  val invariant = and {
    budgetNeverExceeded,
    firstPushKeptAliveBeforeComplete,
    heldElementHasAnOwner,
    abortDrainsAllSubstreams,
    noReentrantDoublePull,
    onlyAnUnusedHandleHasATimer,
    splitTimeoutKeepsTheStage,
  }

  // What every running stage keeps to, strong enough that one step proves it for the next state.
  pure def slotIsSound(raw: Stage, at: int): bool =
    val g = raw
    val i = at
    val booked = g.timer0 == i or g.timer1 == i or g.timer2 == i
    and {
      demands(g, i) implies (slot(g, i) == SUB_ACTIVE and g.nextElemOwner != i),
      isForgotten(g, i) implies (g.opMode == 0 and slot(g, i) != SUB_CLOSED),
      hasJustStarted(g, i) implies (g.opMode == 0 and slot(g, i) == SUB_FIRST_PENDING),
      // Without recreation a timer goes with the first pull, the timeout or the end of its substream.
      booked and not(g.allowRecreation) implies (slot(g, i) == SUB_FIRST_PENDING and isActive(g, i) and g.waiting != i),
      timersAreRight(g, i),
    }
  pure def timersAreSound(g: Stage): bool = and {
    g.timer0 == NO_TIMER implies g.timer1 == NO_TIMER,
    g.timer1 == NO_TIMER implies g.timer2 == NO_TIMER,
    g.timer0 == g.timer1 implies (g.timer0 == NO_TIMER or g.timer0 == RETIRED),
    g.timer2 == NO_TIMER,
    // Each key that is used up left one timer at most.
    if (g.allowRecreation) g.timer0 != RETIRED and g.timer1 != RETIRED
    else one(g.timer0 == RETIRED) + one(g.timer1 == RETIRED) + one(g.forgotten0) + one(g.forgotten1)
      <= g.closedSubstreams,
  }
  // The ranges that `anySoundStage` draws from, so that every step stays within them.
  pure def isInRange(g: Stage): bool = and {
    0.to(2).contains(g.opMode), 0.to(3).contains(g.sub0), 0.to(3).contains(g.sub1),
    0.to(MAX_SUBSTREAMS).contains(g.closedSubstreams), 0.to(4).contains(g.splitRolloverCount),
    (-1).to(1).contains(g.nextElemOwner), (-1).to(1).contains(g.waiting), g.cancelledStarts >= 0,
    NO_TIMER.to(RETIRED).contains(g.timer0), NO_TIMER.to(RETIRED).contains(g.timer1),
    g.booked == one(g.timer0 != NO_TIMER) + one(g.timer1 != NO_TIMER) + one(g.timer2 != NO_TIMER),
  }
  pure def isSound(raw: Stage): bool =
    val g = raw
    and {
      isInRange(g),
      slotIsSound(g, 0), slotIsSound(g, 1), timersAreSound(g),
      g.waiting != -1 implies and {
        g.opMode == 0, slot(g, g.waiting) == SUB_FIRST_PENDING, g.nextElemOwner == -1,
        // Only the older timer of a key that came back can reach a substream that waits for `out`.
        hasJustStarted(g, g.waiting), isForgotten(g, g.waiting) implies g.allowRecreation,
      },
      g.nextElemOwner != -1 implies (slot(g, g.nextElemOwner) == SUB_ACTIVE
        or (g.opMode == 0 and slot(g, g.nextElemOwner) == SUB_FIRST_PENDING)),
      g.allowRecreation implies (g.opMode == 0 and g.closedSubstreams == 0),
      g.eagerCancel implies g.opMode == 1,
      g.opMode != 0 implies and {
        g.sub1 == SUB_CLOSED, g.closedSubstreams == 0, g.cancelledStarts == 0,
        g.booked == one(g.sub0 == SUB_FIRST_PENDING and g.waiting != 0),
        // The stage waits for the first pull (`:669`, `:706-717`), also after the timeout.
        firstPushCount(g) == 1 implies g.keepGoing and not(g.parentInPulled),
      },
      g.opMode == 0 implies g.sub0 != SUB_TIMED_OUT and g.sub1 != SUB_TIMED_OUT,
      g.opMode == 0 implies activeCount(g) + g.closedSubstreams <= MAX_SUBSTREAMS,
    }
  val soundWhileRunning = not(s.stageCompleted) and not(s.stageFailed) implies isSound(s)

  // Starts from the real initial state or from any sound running stage, for the module below.
  action anySoundStage: bool = {
    nondet opMode = 0.to(2).oneOf()
    nondet sub0 = 0.to(3).oneOf()
    nondet sub1 = 0.to(3).oneOf()
    nondet closedSubstreams = 0.to(MAX_SUBSTREAMS).oneOf()
    nondet nextElemOwner = (-1).to(1).oneOf()
    nondet waiting = (-1).to(1).oneOf()
    nondet timer0 = (-1).to(RETIRED).oneOf()
    nondet timer1 = (-1).to(RETIRED).oneOf()
    nondet timer2 = (-1).to(RETIRED).oneOf()
    nondet cancelledStarts = Int.oneOf()
    nondet splitRolloverCount = 0.to(4).oneOf()
    nondet allowRecreation = Bool.oneOf()
    nondet eagerCancel = Bool.oneOf()
    nondet demand0 = Bool.oneOf()
    nondet demand1 = Bool.oneOf()
    nondet forgotten0 = Bool.oneOf()
    nondet forgotten1 = Bool.oneOf()
    nondet justStarted0 = Bool.oneOf()
    nondet justStarted1 = Bool.oneOf()
    nondet keepGoing = Bool.oneOf()
    nondet parentInPulled = Bool.oneOf()
    nondet outPulled = Bool.oneOf()
    nondet upstreamClosed = Bool.oneOf()
    nondet downstreamClosed = Bool.oneOf()
    val candidate = withTimers({
      ...INITIAL, opMode: opMode, sub0: sub0, sub1: sub1, closedSubstreams: closedSubstreams,
      nextElemOwner: nextElemOwner, waiting: waiting, cancelledStarts: cancelledStarts,
      splitRolloverCount: splitRolloverCount, allowRecreation: allowRecreation, eagerCancel: eagerCancel,
      demand0: demand0, demand1: demand1, forgotten0: forgotten0, forgotten1: forgotten1,
      justStarted0: justStarted0, justStarted1: justStarted1, keepGoing: keepGoing,
      parentInPulled: parentInPulled, outPulled: outPulled, upstreamClosed: upstreamClosed,
      downstreamClosed: downstreamClosed, heldElements: one(nextElemOwner != -1),
    }, timer0, timer1, timer2)
    all { isSound(candidate), lastAction' = Init, s' = candidate }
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
      .expect(invariant and s.forgotten0 and not(s.forgotten1) and s.nextElemOwner == 0 and not(s.parentInPulled) and s.booked == 0)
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
      .then(subscriptionTimeout).expect(invariant and s.sub0 == SUB_ACTIVE and s.forgotten1 and not(s.forgotten0))
      .then(longWait).expect(invariant and s.sub0 == SUB_ACTIVE)

  // The timer runs from the push of the handle, not from the opening of the substream.
  run waitingSubstreamHasNoTimerTest =
    init.then(openSubstream).then(substreamPullDeliversPending).then(substreamPullDeliversPending)
      .then(openSubstreamWithoutDemand).then(longWait).expect(s.waiting == 1 and s.booked == 0)
      .then(downstreamTakesWaiting).expect(s.booked == 1)
      .then(subscriptionTimeout).expect(invariant and s.sub0 == SUB_ACTIVE and s.forgotten1 and not(s.forgotten0))

  run timeoutCompletesAFinishedStreamTest =
    init.then(openSubstream).then(onUpstreamFinish).expect(not(s.stageCompleted))
      .then(subscriptionTimeout).expect(invariant and s.stageCompleted)

  // A timeout does not cancel the stage, although nobody listens any more. The end of `in` completes it.
  run timeoutLeavesAnAbandonedStageTest =
    init.then(openSubstream).then(onMasterDownstreamCancel).then(subscriptionTimeout)
      .expect(invariant and not(s.stageCompleted) and s.forgotten0 and not(s.forgotten1))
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
      .then(subscriptionTimeout).expect(invariant and s.forgotten0 and not(s.forgotten1) and s.waiting == 0)
      .then(downstreamTakesWaiting).then(subscriptionTimeout).then(substreamPullDeliversPending)
      .expect(invariant and s.sub0 == SUB_ACTIVE and s.forgotten0 and not(s.forgotten1))

  // The handover of a new substream books the timer of its key anew.
  run recreatedSubstreamReplacesTheTimerTest =
    init.then(enableRecreationMode).then(openSubstream).then(substreamCancel).then(openSubstream)
      .expect(invariant and s.booked == 1)
      .then(subscriptionTimeout).expect(invariant and s.forgotten0 and not(s.forgotten1) and s.booked == 0)

  // `firstPushCounter` still counts a forgotten substream: a finished stream waits for its consumer.
  run forgottenFirstElementDelaysTheCompletionTest =
    init.then(openSubstream).then(substreamPullDeliversPending).then(openSubstream).then(subscriptionTimeout)
      .then(onUpstreamFinish).expect(invariant and not(s.stageCompleted) and s.forgotten1 and not(s.forgotten0))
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

  // The substream of a split times out. `in` gets no pull, and neither the end of `in` nor that of `out`
  // ends the stage, which still waits for the first pull.
  run splitWhenSubstreamTimeoutTest =
    init.then(configureSplitEagerCancel).then(openSubstream)
      .expect(invariant and s.booked == 1 and s.sub0 == SUB_FIRST_PENDING and s.keepGoing)
      .then(subscriptionTimeout).then(longWait)
      .expect(invariant and s.booked == 0 and s.sub0 == SUB_TIMED_OUT and s.keepGoing and not(s.parentInPulled))
      .then(onUpstreamFinish).expect(invariant and not(s.stageCompleted) and s.keepGoing)
      .then(onMasterDownstreamCancel).expect(invariant and not(s.stageCompleted) and s.keepGoing)

  run splitAfterSubstreamTimeoutTest =
    init.then(configureSplitAfter).then(openSubstream).then(onUpstreamFinish).then(subscriptionTimeout)
      .expect(invariant and s.sub0 == SUB_TIMED_OUT and not(s.stageCompleted) and s.keepGoing)

  // Only a failure of `in` ends the stage then.
  run splitFailsAfterTheTimeoutTest =
    init.then(configureSplitAfter).then(openSubstream).then(subscriptionTimeout).then(onUpstreamFailureAbort)
      .expect(invariant and s.stageFailed and not(s.keepGoing))

  // Witness for BugSplitTimeoutReleasesTheStage: no `expect`, so that the broken spec runs to its end.
  run splitTimeoutWitnessTest =
    init.then(configureSplitEagerCancel).then(openSubstream).then(subscriptionTimeout)

  // Witness for BugSplitHasNoTimer: opens a split substream and pulls it without intermediate expect.
  run splitOpenAndPullTest =
    init.then(configureSplitEagerCancel).then(openSubstream).then(substreamPullDeliversPending)

  // The demand of a second substream finds `in` already pulled.
  run doublePullTest =
    init.then(openSubstream).then(openSubstream)
      .then(substreamPullDeliversPending).then(substreamPullDeliversPending)
      .then(substreamPullDeliversPending).expect(s.parentInPulled and s.demand0 and not(s.demand1))
      .then(substreamPullDeliversPending).expect(invariant and s.demand0 and s.demand1)

  run elementReachesItsSubstreamTest =
    init.then(openSubstream).then(substreamPullDeliversPending).then(substreamPullDeliversPending)
      .then(elementReachesItsSubstream).expect(invariant and not(s.demand0 or s.demand1) and not(s.parentInPulled))
      .then(substreamPullDeliversPending).expect(s.parentInPulled)
      .then(elementReachesItsSubstream).expect(invariant and not(s.demand0 or s.demand1))
}

// `quint verify` runs this module. One step from any sound stage covers traces of every length.
module substream_groupby_split_induction {
  import substream_groupby_split_contract as stage

  action init = any { stage::init, stage::anySoundStage }
  action step = stage::step
  val invariant = stage::invariant and stage::soundWhileRunning
}
