// SPDX-License-Identifier: Apache-2.0
// spec-kind: impl
// spec-version: 0.2.0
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

// The bookkeeping of `GroupByStage` and `SplitStage` behind the contract of
// `substream_groupby_split_contract.qnt`: the subscription timers and their keys, the counter of first
// elements, the set of substreams that had to wait for `out`, `setKeepGoing`, and the pulls of `in`.
//
// `state.seen` is the contract state. Every action moves it by the rules of the contract, and
// `theContractSeesTheStage` says that it is what the bookkeeping shows from outside.
//
// Three parts prove the invariant for runs of every length: `anySoundStage` takes any stage that `isSound`
// admits, and one step from it keeps `invariant`, which asks a running stage to stay sound.
// `substream_groupby_split_elements_impl.qnt` takes the steps in which `in` gives an element,
// `substream_groupby_split_consumers_impl.qnt` those of the consumers of the substreams, and
// `substream_groupby_split_signals_impl.qnt` all others. The bounded check of this model shows that the
// real start is sound, so its first step is enough before a merge.
//
// Left out:
// - What a split does with an element that finds no substream, and with a substream that is cancelled
//   while the strategy resumes: `split_handover_contract.qnt` has both.
// - A substream that is recreated beside a forgotten one of the same key, and the demand of `out` while
//   the stage holds an element for a forgotten substream. `substream_edges_test.rs` tests both.
// - While a substream waits for demand on `out`, only the timers, the abort, that demand and, once `out`
//   is cancelled, the cancellation of the other substream are modelled.
//
// Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f
// impl: stream/src/main/scala/org/apache/pekko/stream/impl/fusing/StreamOfStreams.scala:385-575, stream/src/main/scala/org/apache/pekko/stream/impl/fusing/StreamOfStreams.scala:580-775, stream/src/main/scala/org/apache/pekko/stream/stage/GraphStage.scala:1811-1816
// spec: stream-tests/src/test/scala/org/apache/pekko/stream/scaladsl/FlowGroupBySpec.scala:103-729, stream-tests/src/test/scala/org/apache/pekko/stream/scaladsl/FlowSplitWhenSpec.scala:83-398, stream-tests/src/test/scala/org/apache/pekko/stream/scaladsl/FlowSplitAfterSpec.scala:90-313
// Differences: none.
module substream_groupby_split_impl {
  // Quint 0.35.0 mixes up definitions that reach one module under two names: `quint compile` and
  // `quint verify` then fail with QNT404 or use a definition before its place. So the model takes the rules
  // without a prefix, and only the tie to the contract says `contract::`.
  import substream_groupby_split_rules.* from "../interface/substream_groupby_split_contract"
  import substream_groupby_split_rules as contract from "../interface/substream_groupby_split_contract"

  // fraktor-added: `maxSubstreams` in the model.
  pure val MAX_SUBSTREAMS = 2

  // A slot is closed, open with its first element not yet pulled, or open and pulled. The substream of a
  // split may also have timed out: its source is dead, and the stage still waits for its first pull.
  // Also `StreamOfStreams.scala:683`.
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/impl/fusing/StreamOfStreams.scala:402-411
  type Slot = Closed | FirstPending | Active | TimedOut

  // The key of a booked timer: the slot of its substream, or `Retired` when the key cannot come back.
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/impl/fusing/StreamOfStreams.scala:447-449
  type Timer = NoTimer | ForSlot0 | ForSlot1 | Retired

  // `nextElemOwner`: the slot whose element the stage holds, or -1. `waiting`: the slot whose handle waits
  // for demand on `out`, or -1. `demand0`, `demand1`: the consumer waits for an element, and does not pull
  // again before that. `timer0` to `timer2`: the booked timers, the earliest deadline first. With
  // recreation each slot has a key of its own. The budget allows two timers, and one more is for a stage
  // that breaks it. `forgotten0`, `forgotten1`: open substreams of `groupBy` that the stage has forgotten
  // after their timeout. `justStarted0`, `justStarted1`: `substreamsJustStared`, the slots that had to wait
  // for `out` and were not pulled yet, and `cancelledStarts`, how many such substreams were cancelled,
  // which Pekko never takes off the set. For the invariants only: `overBudget`, a substream opened beyond
  // the budget, `lostFirstElements`, first elements that the completion of the stage took from substreams
  // that downstream could still pull in time, and `heldElements`, held elements that were neither
  // delivered nor cancelled.
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/impl/fusing/StreamOfStreams.scala:398-415
  type Stage = {
    operator: Operator,
    sub0: Slot,
    sub1: Slot,
    demand0: bool,
    demand1: bool,
    closedSubstreams: int,
    nextElemOwner: int,
    waiting: int,
    timer0: Timer,
    timer1: Timer,
    timer2: Timer,
    booked: int,
    forgotten0: bool,
    forgotten1: bool,
    justStarted0: bool,
    justStarted1: bool,
    cancelledStarts: int,
    keepGoing: bool,
    parentInPulled: bool,
    parentPullOverlapCount: int,
    outPulled: bool,
    upstreamClosed: bool,
    downstreamClosed: bool,
    stageCompleted: bool,
    stageFailed: bool,
    overBudget: bool,
    lostFirstElements: int,
    heldElements: int,
  }

  // fraktor-added: one record for the stage and the contract state that it has to keep.
  type State = { stage: Stage, seen: contract::Contract }

  // fraktor-added: the step that a replay plays.
  type Action =
    | Start({ operator: Operator })
    | AnySoundStage
    | OpenSubstream
    | OpenSubstreamWithoutDemand
    | DownstreamTakesWaiting
    | SplitRolloverToNextSubstream
    | ResumeSkipOnError
    | HoldNextElementBackpressure
    | SubstreamPullDeliversPending
    | SubstreamCancel
    | SubscriptionTimeout
    | ElementReachesItsSubstream
    | LongWait
    | OnUpstreamFinish
    | OnMasterDownstreamCancel
    | OnUpstreamFailureAbort

  // fraktor-added: the one state variable.
  var state: State

  // fraktor-added: names the step for the replay.
  var lastAction: Action

  // Apalache copies an argument to every place that uses it. A definition that uses its state or its slot
  // more than once therefore binds it to a name first, which keeps the check fast.

  // fraktor-added: no caller. It names the rules as `contract` ahead of every function that uses them
  // without the prefix, and then without it. Neither this module nor the proof parts flatten otherwise.
  pure def keepsTheContract(seen: contract::Contract): bool =
    contract::contractHolds(seen) and contractHolds(seen)

  // The bookkeeping of a stage that has done nothing yet.
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/impl/fusing/StreamOfStreams.scala:398-415
  pure def initialStage(operator: Operator): Stage = {
    operator: operator, sub0: Closed, sub1: Closed, demand0: false, demand1: false, closedSubstreams: 0,
    nextElemOwner: -1, waiting: -1, timer0: NoTimer, timer1: NoTimer, timer2: NoTimer, booked: 0,
    forgotten0: false, forgotten1: false, justStarted0: false, justStarted1: false, cancelledStarts: 0,
    keepGoing: false, parentInPulled: false, parentPullOverlapCount: 0, outPulled: false,
    upstreamClosed: false, downstreamClosed: false, stageCompleted: false, stageFailed: false,
    overBudget: false, lostFirstElements: 0, heldElements: 0,
  }

  // fraktor-added: tells `groupBy` from the splits.
  pure def hasKeys(g: Stage): bool = isGroupBy(g.operator)

  // `allowClosedSubstreamRecreation`.
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/impl/fusing/StreamOfStreams.scala:385-388
  pure def allowsRecreation(g: Stage): bool = g.operator == GroupByRecreating

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/impl/fusing/StreamOfStreams.scala:481-486
  pure def canOpenSubstream(active: int, closed: int, maxSub: int): bool = (active + closed) < maxSub

  // fraktor-added: counts a flag.
  pure def one(flag: bool): int = if (flag) 1 else 0

  // fraktor-added: the values of a flag that is only sometimes allowed.
  pure def optional(isAllowed: bool): Set[bool] = if (isAllowed) Set(false, true) else Set(false)

  // `firstPushCounter`, which still counts a forgotten substream.
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/impl/fusing/StreamOfStreams.scala:410-411
  pure def firstPushCount(raw: Stage): int = {
    val g = raw
    one(g.sub0 == FirstPending or g.sub0 == TimedOut) + one(g.sub1 == FirstPending or g.sub1 == TimedOut)
  }

  // `activeSubstreamsMap` has no forgotten substream.
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/impl/fusing/StreamOfStreams.scala:402-403
  pure def activeCount(raw: Stage): int = {
    val g = raw
    one(g.sub0 != Closed and not(g.forgotten0)) + one(g.sub1 != Closed and not(g.forgotten1))
  }

  // fraktor-added: one of the two slots.
  pure def slot(raw: Stage, i: int): Slot = {
    val g = raw
    if (i == 0) g.sub0 else g.sub1
  }

  // fraktor-added: whether the stage has forgotten the substream of a slot.
  pure def isForgotten(raw: Stage, i: int): bool = {
    val g = raw
    if (i == 0) g.forgotten0 else g.forgotten1
  }

  // fraktor-added: whether the consumer of a slot waits for an element.
  pure def demands(raw: Stage, i: int): bool = {
    val g = raw
    if (i == 0) g.demand0 else g.demand1
  }

  // fraktor-added: whether the substream of a slot is in `substreamsJustStared`.
  pure def hasJustStarted(raw: Stage, i: int): bool = {
    val g = raw
    if (i == 0) g.justStarted0 else g.justStarted1
  }

  // fraktor-added: whether the substream of a slot is in `activeSubstreamsMap`.
  pure def isActive(raw: Stage, at: int): bool = {
    val g = raw
    val i = at
    slot(g, i) != Closed and not(isForgotten(g, i))
  }

  // fraktor-added: replaces one slot, whose consumer then waits for nothing.
  pure def withSlot(raw: Stage, i: int, sub: Slot): Stage = {
    val g = raw
    if (i == 0) { ...g, sub0: sub, demand0: false } else { ...g, sub1: sub, demand1: false }
  }

  // fraktor-added: sets the demand of one slot.
  pure def withDemand(raw: Stage, i: int, waits: bool): Stage = {
    val g = raw
    if (i == 0) { ...g, demand0: waits } else { ...g, demand1: waits }
  }

  // fraktor-added: sets whether the stage has forgotten one slot.
  pure def withForgotten(raw: Stage, i: int, late: bool): Stage = {
    val g = raw
    if (i == 0) { ...g, forgotten0: late } else { ...g, forgotten1: late }
  }

  // fraktor-added: sets whether one slot is in `substreamsJustStared`.
  pure def withJustStarted(raw: Stage, i: int, started: bool): Stage = {
    val g = raw
    if (i == 0) { ...g, justStarted0: started } else { ...g, justStarted1: started }
  }

  // fraktor-added: the timer that belongs to the key of a slot.
  pure def timerOf(i: int): Timer = if (i == 0) ForSlot0 else ForSlot1

  // fraktor-added: replaces the timers and counts them.
  pure def withTimers(g: Stage, a: Timer, b: Timer, c: Timer): Stage =
    { ...g, timer0: a, timer1: b, timer2: c, booked: one(a != NoTimer) + one(b != NoTimer) + one(c != NoTimer) }

  // `cancelTimer(key)`.
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/impl/fusing/StreamOfStreams.scala:544-545
  pure def timerCancelled(raw: Stage, at: int): Stage = {
    val g = raw
    val timer = timerOf(at)
    if (g.timer0 == timer) withTimers(g, g.timer1, g.timer2, NoTimer)
    else if (g.timer1 == timer) withTimers(g, g.timer0, g.timer2, NoTimer)
    else if (g.timer2 == timer) withTimers(g, g.timer0, g.timer1, NoTimer)
    else g
  }

  // fraktor-added: books one more timer, whose deadline is the last.
  pure def timerAppended(raw: Stage, at: int): Stage = {
    val g = raw
    val timer = timerOf(at)
    if (g.timer0 == NoTimer) withTimers(g, timer, NoTimer, NoTimer)
    else if (g.timer1 == NoTimer) withTimers(g, g.timer0, timer, NoTimer)
    else withTimers(g, g.timer0, g.timer1, timer)
  }

  // `scheduleOnce(key, timeout)` replaces a timer that the key still has.
  // Also `StreamOfStreams.scala:679`.
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/impl/fusing/StreamOfStreams.scala:447-449
  pure def timerBooked(raw: Stage, at: int): Stage = {
    val g = raw
    val i = at
    timerAppended(timerCancelled(g, i), i)
  }

  // fraktor-added: the timer of a key that cannot come back finds no substream.
  pure def retired(timer: Timer, i: int): Timer = if (timer == timerOf(i)) Retired else timer

  // `in` is pulled. A second pull before the element arrived is counted: it fails the real stage.
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/impl/fusing/StreamOfStreams.scala:443-444
  pure def pulledParent(raw: Stage): Stage = {
    val g = raw
    {
      ...g,
      parentInPulled: true,
      parentPullOverlapCount: g.parentPullOverlapCount + one(g.parentInPulled),
    }
  }

  // The stage stops, and every substream, timer and held element goes with it.
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/impl/fusing/StreamOfStreams.scala:423-441
  pure def stopped(g: Stage): Stage = {
    ...withTimers(g, NoTimer, NoTimer, NoTimer),
    sub0: Closed, sub1: Closed, nextElemOwner: -1, waiting: -1, forgotten0: false, forgotten1: false,
    justStarted0: false, justStarted1: false, demand0: false, demand1: false,
    cancelledStarts: 0, keepGoing: false, parentInPulled: false, outPulled: false, upstreamClosed: true,
    downstreamClosed: true, heldElements: 0,
  }

  // Once `out` is cancelled, Pekko may complete the stage before every substream got its first element.
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/impl/fusing/StreamOfStreams.scala:423-428
  pure def completed(raw: Stage): Stage = {
    val g = raw
    val late = one(g.forgotten0 and g.sub0 == FirstPending) + one(g.forgotten1 and g.sub1 == FirstPending)
    val lost = if (g.downstreamClosed) 0 else firstPushCount(g) - late
    { ...stopped(g), stageCompleted: true, lostFirstElements: g.lostFirstElements + lost }
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/impl/fusing/StreamOfStreams.scala:438-441
  pure def failed(g: Stage): Stage = { ...stopped(g), stageFailed: true }

  // The state with a new substream whose handle is not handed over yet.
  // Also `StreamOfStreams.scala:662-675`.
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/impl/fusing/StreamOfStreams.scala:496-509
  pure def slotOpened(raw: Stage, i: int): Stage = {
    val g = raw
    {
      ...withSlot(g, i, FirstPending),
      keepGoing: not(hasKeys(g)) or g.keepGoing, parentInPulled: false,
      overBudget: hasKeys(g) and (activeCount(g) + g.closedSubstreams) >= MAX_SUBSTREAMS,
    }
  }

  // `in` has demand, or gets it when `out` is pulled. A split with a substream does not pull `in` for `out`.
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/impl/fusing/StreamOfStreams.scala:629-634
  pure def elementCanArrive(raw: Stage): bool = {
    val g = raw
    g.parentInPulled or (not(g.outPulled or g.downstreamClosed) and (hasKeys(g) or g.sub0 == Closed))
  }

  // An element arrives for a `groupBy` substream without demand. Nobody may have pulled it yet, but it is
  // no forgotten one.
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/impl/fusing/StreamOfStreams.scala:472-480
  pure def canHold(raw: Stage, at: int): bool = {
    val g = raw
    val i = at
    isActive(g, i) and not(demands(g, i))
  }

  // fraktor-added: the held element is gone.
  pure def withoutHeldElement(raw: Stage): Stage = {
    val g = raw
    { ...g, nextElemOwner: -1, heldElements: g.heldElements - 1 }
  }

  // `needToPull` and the pull that follows it.
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/impl/fusing/StreamOfStreams.scala:443-444
  pure def pulledIfNeeded(raw: Stage): Stage = {
    val g = raw
    if (g.nextElemOwner == -1 and g.waiting == -1 and not(g.upstreamClosed) and not(g.parentInPulled)) pulledParent(g)
    else g
  }

  // `tryCompleteAll`.
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/impl/fusing/StreamOfStreams.scala:423-428
  pure def completionTried(raw: Stage): Stage = {
    val g = raw
    if (activeCount(g) == 0 or (g.nextElemOwner == -1 and firstPushCount(g) == 0)) completed(g) else g
  }

  // The interpreter completes a stage whose ports are all closed unless it asked to keep going.
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/impl/fusing/StreamOfStreams.scala:549-551
  pure def settled(raw: Stage): Stage = {
    val g = raw
    if (not(g.stageCompleted) and g.upstreamClosed and g.downstreamClosed and not(g.keepGoing)) completed(g) else g
  }

  // The substream leaves `activeSubstreamsMap`, and its key is retired unless it may come back.
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/impl/fusing/StreamOfStreams.scala:511-520
  pure def forgot(raw: Stage, at: int): Stage = {
    val g = raw
    val i = at
    if (isForgotten(g, i)) g
    else { ...withForgotten(g, i, true), closedSubstreams: g.closedSubstreams + one(not(allowsRecreation(g))) }
  }

  // `completeSubStream`. It does not cancel the timer of the key.
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/impl/fusing/StreamOfStreams.scala:529-535
  pure def slotClosed(raw: Stage, at: int): Stage = {
    val g = raw
    val i = at
    val rest = withSlot(forgot(g, i), i, Closed)
    val timed = if (allowsRecreation(g)) rest
      else withTimers(rest, retired(g.timer0, i), retired(g.timer1, i), retired(g.timer2, i))
    {
      ...withJustStarted(withForgotten(timed, i, false), i, false),
      cancelledStarts: g.cancelledStarts + one(hasJustStarted(g, i)),
    }
  }

  // A pull of a substream cancels the timer of its key, then delivers its first element or the held one, or
  // pulls `in`. After the end of `in`, a substream that got its last element is closed.
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/impl/fusing/StreamOfStreams.scala:544-558
  pure def groupByPulled(raw: Stage, at: int): Stage = {
    val g = raw
    val i = at
    val takesFirst = slot(g, i) == FirstPending
    val othersStart = hasJustStarted(g, 1 - i)
    val open = timerCancelled(withSlot(g, i, Active), i)
    val served =
      if (takesFirst) {
        ...withJustStarted(open, i, false), keepGoing: g.keepGoing and (othersStart or g.cancelledStarts > 0),
      }
      else if (g.nextElemOwner == i) withoutHeldElement(open)
      else withDemand(pulledIfNeeded(open), i, true)
    settled(if (g.upstreamClosed and served.nextElemOwner != i) completionTried(slotClosed(served, i)) else served)
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/impl/fusing/StreamOfStreams.scala:706-717
  pure def splitPulled(raw: Stage): Stage = {
    val g = raw
    val open = timerCancelled(withSlot(g, 0, Active), 0)
    val served =
      if (g.sub0 == FirstPending) { ...open, keepGoing: false }
      else withDemand(pulledIfNeeded(open), 0, true)
    if (g.upstreamClosed) completed(withSlot(served, 0, Closed)) else served
  }

  // The consumer cancels a `groupBy` substream, which drops the element held for it.
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/impl/fusing/StreamOfStreams.scala:560-566
  pure def groupByCancelled(raw: Stage, at: int): Stage = {
    val g = raw
    val i = at
    val rest = slotClosed(if (g.nextElemOwner == i) withoutHeldElement(g) else g, i)
    val onlyWaiting = activeCount(rest) == 1 and rest.waiting != -1
    if (g.downstreamClosed and (activeCount(rest) == 0 or onlyWaiting)) completed(rest)
    else if (g.upstreamClosed) completionTried(rest)
    else pulledIfNeeded(rest)
  }

  // The cancellation of a split's substream under `Stop`.
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/impl/fusing/StreamOfStreams.scala:719-727
  pure def splitCancelled(g: Stage): Stage = completed(timerCancelled(withSlot(g, 0, Closed), 0))

  // `onTimer`: the earliest timer fires. `groupBy` forgets the active substream of its key, and keeps a held
  // element without a pull of `in`. For a split only the source of the substream times out.
  // Also `StreamOfStreams.scala:683`.
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/impl/fusing/StreamOfStreams.scala:511-520
  pure def timedOut(raw: Stage): Stage = {
    val g = raw
    val i = if (g.timer0 == ForSlot0) 0 else 1
    val rest = withTimers(g, g.timer1, g.timer2, NoTimer)
    if (not(hasKeys(g))) withSlot(rest, 0, TimedOut)
    else if (g.timer0 == Retired or not(isActive(g, i))) rest
    else if (g.upstreamClosed) completionTried(forgot(rest, i))
    else forgot(rest, i)
  }

  // fraktor-added: what one slot shows its consumer.
  pure def shownPlace(raw: Stage, at: int): Place = {
    val g = raw
    val i = at
    {
      life: match slot(g, i) {
        | Closed => Vacant
        | FirstPending => if (g.waiting == i) Waiting else Unused
        | Active => if (demands(g, i)) Asking else Fed
        | TimedOut => Expired
      },
      late: isForgotten(g, i),
      backlog: g.nextElemOwner == i,
      delayed: hasJustStarted(g, i),
    }
  }

  // fraktor-added: the timers that can still find a substream. A retired one shows nothing.
  pure def shownLimits(raw: Stage): Limits = {
    val g = raw
    val second = g.timer1
    match g.timer0 {
      | ForSlot0 => if (second == ForSlot1) FirstThenSecond else OnlyFirst
      | ForSlot1 => if (second == ForSlot0) SecondThenFirst else OnlySecond
      | _ =>
          if (second == ForSlot0) OnlyFirst
          else if (second == ForSlot1) OnlySecond
          else NoLimit
    }
  }

  // fraktor-added: what the bookkeeping shows from outside.
  pure def shown(raw: Stage): Contract = {
    val g = raw
    if (g.stageCompleted) ended(fresh(g.operator), Completed)
    else if (g.stageFailed) ended(fresh(g.operator), Failed)
    else {
      operator: g.operator, first: shownPlace(g, 0), second: shownPlace(g, 1), limits: shownLimits(g),
      usedUp: g.closedSubstreams, abandoned: g.cancelledStarts > 0, asked: g.parentInPulled,
      outAsked: g.outPulled, senderOver: g.upstreamClosed, receiverOver: g.downstreamClosed,
      stream: Running,
    }
  }

  // fraktor-added: before an element arrives, downstream has pulled `out` if it can.
  pure def afterDemand(raw: State): Contract = {
    val s = raw
    if (s.stage.outPulled or s.stage.downstreamClosed) s.seen else afterReceiverAsks(s.seen)
  }

  // The timers that belong to a slot: a `groupBy` substream that downstream got and nobody pulled has one
  // until the stage forgets it, and a substream that was pulled has none.
  // Also `StreamOfStreams.scala:544-545`.
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/impl/fusing/StreamOfStreams.scala:447-449
  pure def timersAreRight(raw: Stage, at: int): bool = {
    val g = raw
    val i = at
    val timer = timerOf(i)
    val sub = slot(g, i)
    val booked = one(g.timer0 == timer) + one(g.timer1 == timer) + one(g.timer2 == timer)
    and {
      sub == FirstPending and isActive(g, i) and g.waiting != i implies booked == 1,
      sub == Active or sub == TimedOut implies booked == 0,
    }
  }

  // fraktor-added: what every running stage keeps to in one slot.
  pure def slotIsSound(raw: Stage, at: int): bool = {
    val g = raw
    val i = at
    val timer = timerOf(i)
    val sub = slot(g, i)
    val booked = g.timer0 == timer or g.timer1 == timer or g.timer2 == timer
    and {
      demands(g, i) implies (sub == Active and g.nextElemOwner != i),
      isForgotten(g, i) implies (hasKeys(g) and sub != Closed),
      hasJustStarted(g, i) implies (hasKeys(g) and sub == FirstPending),
      // Without recreation a timer goes with the first pull, the timeout or the end of its substream.
      booked and not(allowsRecreation(g)) implies (sub == FirstPending and isActive(g, i) and g.waiting != i),
      timersAreRight(g, i),
    }
  }

  // fraktor-added: what every running stage keeps to for its timers.
  pure def timersAreSound(raw: Stage): bool = {
    val g = raw
    and {
      g.timer0 == NoTimer implies g.timer1 == NoTimer,
      g.timer0 == g.timer1 implies (g.timer0 == NoTimer or g.timer0 == Retired),
      g.timer2 == NoTimer,
      g.booked == one(g.timer0 != NoTimer) + one(g.timer1 != NoTimer),
      // Each key that is used up left one timer at most.
      if (allowsRecreation(g)) g.timer0 != Retired and g.timer1 != Retired
      else one(g.timer0 == Retired) + one(g.timer1 == Retired) + one(g.forgotten0) + one(g.forgotten1)
        <= g.closedSubstreams,
    }
  }

  // fraktor-added: what every running stage keeps to, strong enough that one step proves it for the next state.
  pure def isSound(raw: Stage): bool = {
    val g = raw
    val waiting = if (g.waiting == 1) 1 else 0
    val owner = if (g.nextElemOwner == 1) 1 else 0
    and {
      0.to(MAX_SUBSTREAMS).contains(g.closedSubstreams), (-1).to(1).contains(g.nextElemOwner),
      (-1).to(1).contains(g.waiting), g.cancelledStarts >= 0,
      slotIsSound(g, 0), slotIsSound(g, 1), timersAreSound(g),
      g.waiting != -1 implies and {
        hasKeys(g), slot(g, waiting) == FirstPending, g.nextElemOwner == -1, not(g.parentInPulled),
        not(g.outPulled),
        // Only the older timer of a key that came back can reach a substream that waits for `out`.
        hasJustStarted(g, waiting), isForgotten(g, waiting) implies allowsRecreation(g),
      },
      g.nextElemOwner != -1 implies and {
        hasKeys(g), slot(g, owner) == Active or slot(g, owner) == FirstPending, not(g.parentInPulled),
      },
      allowsRecreation(g) implies g.closedSubstreams == 0,
      g.parentInPulled implies not(g.upstreamClosed),
      g.outPulled implies not(g.downstreamClosed),
      // A stage whose ports are both closed runs only because it asked to keep going.
      g.upstreamClosed and g.downstreamClosed implies g.keepGoing,
      // After the end of `in` the stage waits for first elements and the held one.
      g.upstreamClosed implies firstPushCount(g) > 0 or g.nextElemOwner != -1,
      not(hasKeys(g)) implies and {
        g.sub1 == Closed, g.closedSubstreams == 0, g.cancelledStarts == 0,
        g.booked == one(g.sub0 == FirstPending),
        // The stage waits for the first pull, also after the timeout.
        firstPushCount(g) == 1 implies g.keepGoing and not(g.parentInPulled),
      },
      hasKeys(g) implies and {
        g.sub0 != TimedOut, g.sub1 != TimedOut, activeCount(g) + g.closedSubstreams <= MAX_SUBSTREAMS,
      },
    }
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/impl/fusing/StreamOfStreams.scala:398-415
  action start(operator: Operator): bool = all {
    state' = { stage: initialStage(operator), seen: fresh(operator) },
    lastAction' = Start({ operator: operator }),
  }

  // fraktor-added: any sound running stage, for the proof by one step. Each choice leaves out only values that
  // `isSound` forbids beside the choices before it. `quint run` finds a start this way: of stages chosen
  // freely, hardly one is sound.
  action anySoundStage: bool = {
    nondet operator = Set(GroupBy, GroupByRecreating, SplitWhen, SplitAfter).oneOf()
    val keyed = isGroupBy(operator)
    val recreates = operator == GroupByRecreating
    nondet sub0 = Set(Closed, FirstPending, Active, TimedOut).filter(sub => not(keyed and sub == TimedOut)).oneOf()
    nondet sub1 = (if (keyed) Set(Closed, FirstPending, Active) else Set(Closed)).oneOf()
    val isUnused0 = sub0 == FirstPending or sub0 == TimedOut
    val isUnused1 = sub1 == FirstPending
    nondet waiting = (-1).to(1).filter(i =>
      i == -1 or (keyed and (if (i == 0) isUnused0 else isUnused1))).oneOf()
    nondet nextElemOwner = (-1).to(1).filter(i =>
      i == -1 or (keyed and waiting == -1 and (if (i == 0) sub0 else sub1) != Closed)).oneOf()
    nondet demand0 = optional(sub0 == Active and nextElemOwner != 0).oneOf()
    nondet demand1 = optional(sub1 == Active and nextElemOwner != 1).oneOf()
    nondet forgotten0 = optional(keyed and sub0 != Closed and (waiting != 0 or recreates)).oneOf()
    nondet forgotten1 = optional(keyed and sub1 != Closed and (waiting != 1 or recreates)).oneOf()
    val active = one(sub0 != Closed and not(forgotten0)) + one(sub1 != Closed and not(forgotten1))
    // Apalache takes only a range with constant bounds.
    nondet closedSubstreams = 0.to(MAX_SUBSTREAMS).filter(count =>
      count == 0 or (operator == GroupBy and count + active <= MAX_SUBSTREAMS)).oneOf()
    nondet startedBefore0 = optional(keyed and isUnused0).oneOf()
    nondet startedBefore1 = optional(keyed and isUnused1).oneOf()
    val hasTimer0 = sub0 == FirstPending and not(forgotten0) and waiting != 0
    val hasTimer1 = isUnused1 and not(forgotten1) and waiting != 1
    val timers = Set(NoTimer, ForSlot0, ForSlot1, Retired).filter(timer => or {
      timer == NoTimer,
      timer == ForSlot0 and (hasTimer0 or (recreates and sub0 != Active)),
      timer == ForSlot1 and (hasTimer1 or (recreates and sub1 != Active)),
      timer == Retired and one(forgotten0) + one(forgotten1) < closedSubstreams,
    })
    nondet timer0 = timers.filter(timer => timer == NoTimer implies not(hasTimer0 or hasTimer1)).oneOf()
    nondet timer1 = timers.filter(timer => and {
      timer0 == NoTimer implies timer == NoTimer,
      timer == timer0 implies (timer == NoTimer or timer == Retired),
      hasTimer0 implies (timer0 == ForSlot0 or timer == ForSlot0),
      hasTimer1 implies (timer0 == ForSlot1 or timer == ForSlot1),
    }).oneOf()
    nondet cancelledStarts = Nat.oneOf()
    nondet upstreamClosed = optional(isUnused0 or isUnused1 or nextElemOwner != -1).oneOf()
    nondet downstreamClosed = Bool.oneOf()
    nondet parentInPulled =
      optional(waiting == -1 and nextElemOwner == -1 and not(upstreamClosed) and (keyed or not(isUnused0))).oneOf()
    nondet outPulled = optional(waiting == -1 and not(downstreamClosed)).oneOf()
    nondet keepsGoing = Bool.oneOf()
    val candidate = withTimers({
      ...initialStage(operator), sub0: sub0, sub1: sub1, closedSubstreams: closedSubstreams,
      nextElemOwner: nextElemOwner, waiting: waiting, cancelledStarts: if (keyed) cancelledStarts else 0,
      demand0: demand0, demand1: demand1, forgotten0: forgotten0, forgotten1: forgotten1,
      justStarted0: startedBefore0 or waiting == 0, justStarted1: startedBefore1 or waiting == 1,
      keepGoing: keepsGoing or (upstreamClosed and downstreamClosed) or (not(keyed) and isUnused0),
      parentInPulled: parentInPulled, outPulled: outPulled, upstreamClosed: upstreamClosed,
      downstreamClosed: downstreamClosed, heldElements: one(nextElemOwner != -1),
    }, timer0, timer1, NoTimer)
    val seen = shown(candidate)
    all {
      isSound(candidate),
      state' = { stage: candidate, seen: seen },
      lastAction' = AnySoundStage,
    }
  }

  // fraktor-added: every operator.
  action init: bool = {
    nondet operator =
      Set(GroupBy, GroupByRecreating, SplitWhen, SplitAfter).oneOf()
    start(operator)
  }

  // fraktor-added: one step of a running stage.
  action goesTo(taken: Action, after: Stage, seen: Contract): bool = all {
    not(state.stage.stageCompleted), not(state.stage.stageFailed),
    lastAction' = taken,
    state' = { stage: after, seen: seen },
  }

  // An element with a new key, or the first element of a split, arrives while `out` has demand: the handle is
  // pushed and its timer booked. Beyond the budget the decider stops the stage.
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/impl/fusing/StreamOfStreams.scala:481-503
  action openSubstream: bool = {
    val g = state.stage
    val free = if (g.sub0 == Closed) 0 else 1
    val affordable = canOpenSubstream(activeCount(g), g.closedSubstreams, MAX_SUBSTREAMS)
    all {
      elementCanArrive(g),
      not(g.upstreamClosed), not(g.downstreamClosed), g.waiting == -1, g.nextElemOwner == -1,
      if (hasKeys(g)) slot(g, free) == Closed or not(affordable) else g.sub0 == Closed,
      goesTo(OpenSubstream,
        if (hasKeys(g) and not(affordable)) failed(g)
        else { ...timerBooked(slotOpened(g, free), free), outPulled: false },
        afterNewKey(afterDemand(state), false)),
    }
  }

  // The same for `groupBy` without demand on `out`: the handle waits, and no timer is booked yet. A timer that
  // the key had before still runs. Once `out` is cancelled, the substream waits for good.
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/impl/fusing/StreamOfStreams.scala:504-508
  action openSubstreamWithoutDemand: bool = {
    val g = state.stage
    val free = if (g.sub0 == Closed) 0 else 1
    all {
      hasKeys(g), not(g.upstreamClosed), g.waiting == -1, g.nextElemOwner == -1,
      g.parentInPulled, not(g.outPulled),
      canOpenSubstream(activeCount(g), g.closedSubstreams, MAX_SUBSTREAMS),
      slot(g, free) == Closed,
      goesTo(OpenSubstreamWithoutDemand,
        { ...withJustStarted(slotOpened(g, free), free, true), waiting: free, keepGoing: true },
        afterNewKey(state.seen, false)),
    }
  }

  // `onPull` pushes the waiting handle and books its timer.
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/impl/fusing/StreamOfStreams.scala:445-451
  action downstreamTakesWaiting: bool = all {
    state.stage.waiting != -1, not(state.stage.downstreamClosed),
    goesTo(DownstreamTakesWaiting, { ...timerBooked(state.stage, state.stage.waiting), waiting: -1 },
      afterReceiverAsks(state.seen)),
  }

  // An element that splits ends the substream. `splitWhen` opens the next one with it, and `splitAfter` pulls
  // `in` for its first element. This uses no budget.
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/impl/fusing/StreamOfStreams.scala:729-755
  action splitRolloverToNextSubstream: bool = {
    val g = state.stage
    all {
      not(hasKeys(g)), not(g.upstreamClosed), not(g.downstreamClosed), g.demand0, g.parentInPulled,
      goesTo(SplitRolloverToNextSubstream,
        if (g.operator == SplitWhen) { ...timerBooked(slotOpened(g, 0), 0), outPulled: false }
        else { ...withSlot(g, 0, Closed), outPulled: true },
        afterSplit(afterDemand(state))),
    }
  }

  // The key function or the predicate fails and the decider resumes. A split asks the decider only while it
  // has a substream.
  // Also `StreamOfStreams.scala:748-753`.
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/impl/fusing/StreamOfStreams.scala:487-494
  action resumeSkipOnError: bool = {
    val g = state.stage
    all {
      hasKeys(g) or g.sub0 != Closed,
      not(g.upstreamClosed), g.waiting == -1, g.nextElemOwner == -1, elementCanArrive(g),
      goesTo(ResumeSkipOnError, { ...g, parentInPulled: true, outPulled: not(g.downstreamClosed) },
        afterKeyFailure(afterDemand(state), true)),
    }
  }

  // An element arrives for a substream without demand, and the stage holds it.
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/impl/fusing/StreamOfStreams.scala:477-480
  action holdNextElementBackpressure: bool = {
    val g = state.stage
    val owns0 = canHold(g, 0)
    val owns1 = canHold(g, 1)
    val owner = if (owns0 and (g.sub0 == Active or not(owns1 and g.sub1 == Active))) 0 else 1
    all {
      hasKeys(g), not(g.upstreamClosed), g.waiting == -1, g.nextElemOwner == -1, elementCanArrive(g),
      owns0 or owns1,
      goesTo(HoldNextElementBackpressure, {
        ...g, nextElemOwner: owner, heldElements: g.heldElements + 1, parentInPulled: false,
        outPulled: not(g.downstreamClosed),
      }, afterKnownKey(afterDemand(state), owner)),
    }
  }

  // An element arrives for a `groupBy` substream whose consumer waits for it.
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/impl/fusing/StreamOfStreams.scala:475-476
  action elementReachesItsSubstream: bool = {
    val g = state.stage
    val waits0 = g.demand0 and isActive(g, 0)
    val taker = if (waits0) 0 else 1
    all {
      hasKeys(g), not(g.upstreamClosed), g.waiting == -1, g.nextElemOwner == -1, elementCanArrive(g),
      waits0 or (g.demand1 and isActive(g, 1)),
      goesTo(ElementReachesItsSubstream, {
        ...withDemand(g, taker, false), parentInPulled: false, outPulled: not(g.downstreamClosed),
      }, afterKnownKey(afterDemand(state), taker)),
    }
  }

  // The substream that has an element to get is pulled, or else an idle one.
  // Also `StreamOfStreams.scala:706-717`.
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/impl/fusing/StreamOfStreams.scala:537-558
  action substreamPullDeliversPending: bool = {
    val g = state.stage
    val i =
      if (g.sub0 == FirstPending) 0
      else if (g.sub1 == FirstPending) 1
      else if (g.nextElemOwner != -1) g.nextElemOwner
      else if (g.sub0 == Active and not(g.demand0)) 0
      else 1
    all {
      g.waiting == -1, slot(g, i) != Closed, slot(g, i) != TimedOut, not(demands(g, i)),
      goesTo(SubstreamPullDeliversPending, if (hasKeys(g)) groupByPulled(g, i) else splitPulled(g),
        afterConsumerAsks(state.seen, i)),
    }
  }

  // Slot 1 first, so that slot 0 can hold an element meanwhile.
  // Also `StreamOfStreams.scala:719-727`.
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/impl/fusing/StreamOfStreams.scala:560-566
  action substreamCancel: bool = {
    val g = state.stage
    val i = if (g.sub1 != Closed and g.waiting != 1) 1 else 0
    all {
      g.waiting == -1 or g.downstreamClosed,
      slot(g, i) != Closed, slot(g, i) != TimedOut, g.waiting != i,
      goesTo(SubstreamCancel, if (hasKeys(g)) groupByCancelled(g, i) else splitCancelled(g),
        afterConsumerCancels(state.seen, i)),
    }
  }

  // Only the stage books timers, so without one nothing happens.
  // Also `StreamOfStreams.scala:683`.
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/impl/fusing/StreamOfStreams.scala:511-520
  action subscriptionTimeout: bool = all {
    state.stage.booked > 0,
    goesTo(SubscriptionTimeout, timedOut(state.stage),
      if (state.stage.timer0 == Retired) state.seen else afterTheLimit(state.seen)),
  }

  // Much time passes while no timer is booked.
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/impl/fusing/StreamOfStreams.scala:544-545
  action longWait: bool = all { state.stage.booked == 0, goesTo(LongWait, state.stage, state.seen) }

  // The completion waits for first elements and the held element.
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/impl/fusing/StreamOfStreams.scala:464
  action onUpstreamFinish: bool = {
    val g = state.stage
    val closing = { ...g, keepGoing: true, parentInPulled: false, upstreamClosed: true }
    all {
      not(g.upstreamClosed), g.waiting == -1,
      goesTo(OnUpstreamFinish, completionTried(closing), afterSenderCompletes(state.seen)),
    }
  }

  // The open substreams outlive `out`. A split keeps going only for a first element.
  // Also `StreamOfStreams.scala:637-640`.
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/impl/fusing/StreamOfStreams.scala:466
  action onMasterDownstreamCancel: bool = {
    val g = state.stage
    all {
      not(g.downstreamClosed), g.waiting == -1,
      goesTo(OnMasterDownstreamCancel,
        if (activeCount(g) == 0) completed(g)
        else { ...g, keepGoing: hasKeys(g) or g.keepGoing, outPulled: false, downstreamClosed: true },
        afterReceiverCancels(state.seen)),
    }
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/impl/fusing/StreamOfStreams.scala:462
  action onUpstreamFailureAbort: bool = all {
    not(state.stage.upstreamClosed),
    goesTo(OnUpstreamFailureAbort, failed(state.stage), afterSenderFails(state.seen)),
  }

  // Each action is also in exactly one of the proof parts that the header names.
  // fraktor-added: next-state relation of the model.
  action step: bool = any {
    openSubstream,
    openSubstreamWithoutDemand,
    splitRolloverToNextSubstream,
    resumeSkipOnError,
    holdNextElementBackpressure,
    elementReachesItsSubstream,
    downstreamTakesWaiting,
    substreamPullDeliversPending,
    substreamCancel,
    subscriptionTimeout,
    longWait,
    onUpstreamFinish,
    onMasterDownstreamCancel,
    onUpstreamFailureAbort,
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/impl/fusing/StreamOfStreams.scala:481-486
  val budgetNeverExceeded: bool = and {
    not(state.stage.overBudget),
    hasKeys(state.stage) implies activeCount(state.stage) + state.stage.closedSubstreams <= MAX_SUBSTREAMS,
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/impl/fusing/StreamOfStreams.scala:423-428
  val firstPushKeptAliveBeforeComplete: bool = and {
    state.stage.lostFirstElements == 0,
    state.stage.stageCompleted implies (activeCount(state.stage) == 0 and state.stage.nextElemOwner == -1),
  }

  // An element that the stage holds stays until its substream takes it or is cancelled, even when the
  // substream is forgotten.
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/impl/fusing/StreamOfStreams.scala:511-520
  val heldElementHasAnOwner: bool = and {
    state.stage.nextElemOwner != -1 implies slot(state.stage, state.stage.nextElemOwner) != Closed,
    state.stage.heldElements == one(state.stage.nextElemOwner != -1),
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/impl/fusing/StreamOfStreams.scala:438-441
  val abortDrainsAllSubstreams: bool = state.stage.stageFailed implies
    (activeCount(state.stage) == 0 and state.stage.nextElemOwner == -1 and state.stage.booked == 0)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/impl/fusing/StreamOfStreams.scala:443-444
  val noReentrantDoublePull: bool = state.stage.parentPullOverlapCount == 0

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/impl/fusing/StreamOfStreams.scala:447-449
  val onlyAnUnusedHandleHasATimer: bool = timersAreRight(state.stage, 0) and timersAreRight(state.stage, 1)

  // The timeout of a split neither frees the stage for another substream nor ends it.
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/impl/fusing/StreamOfStreams.scala:683
  val splitTimeoutKeepsTheStage: bool =
    (lastAction == SubscriptionTimeout and not(hasKeys(state.stage))) implies and {
      state.stage.sub0 == TimedOut, state.stage.keepGoing, not(state.stage.parentInPulled),
      not(state.stage.stageCompleted),
    }

  // fraktor-added: a running stage stays one that `anySoundStage` can take.
  val soundWhileRunning: bool =
    not(state.stage.stageCompleted or state.stage.stageFailed) implies isSound(state.stage)

  // fraktor-added: the contract state is what the bookkeeping shows from outside.
  val theContractSeesTheStage: bool = state.seen == shown(state.stage)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/impl/fusing/StreamOfStreams.scala:385-775
  val rulesKept: bool = and {
    theContractSeesTheStage,
    budgetNeverExceeded,
    firstPushKeptAliveBeforeComplete,
    heldElementHasAnOwner,
    abortDrainsAllSubstreams,
    noReentrantDoublePull,
    onlyAnUnusedHandleHasATimer,
    splitTimeoutKeepsTheStage,
    soundWhileRunning,
  }

  // fraktor-added: the contract and the rules of the model.
  val invariant: bool = and {
    contract::contractHolds(state.seen),
    rulesKept,
  }

  // A is pulled, B opens, A holds an element, B is cancelled, and A still delivers its element.
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/impl/fusing/StreamOfStreams.scala:464-566
  run groupByBudgetAndBackpressureTest =
    start(GroupBy).then(openSubstream).then(substreamPullDeliversPending).then(resumeSkipOnError)
      .then(openSubstream).then(holdNextElementBackpressure).then(substreamCancel)
      .expect(invariant and state.stage.sub0 == Active and state.stage.sub1 == Closed
        and state.stage.nextElemOwner == 0)
      .then(onUpstreamFinish).then(substreamPullDeliversPending)
      .expect(invariant and state.stage.stageCompleted)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/impl/fusing/StreamOfStreams.scala:466-566
  run groupByRecreationAndMasterCancelTest =
    start(GroupByRecreating).then(openSubstream).then(substreamCancel).then(openSubstream)
      .then(onMasterDownstreamCancel).then(substreamCancel)
      .expect(invariant and state.stage.closedSubstreams == 0 and state.stage.stageCompleted)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/impl/fusing/StreamOfStreams.scala:642-675
  run splitAfterRolloverBeyondMaxTest =
    start(SplitAfter).then(openSubstream).then(substreamPullDeliversPending)
      .then(substreamPullDeliversPending).then(splitRolloverToNextSubstream).then(openSubstream)
      .then(substreamPullDeliversPending).then(substreamPullDeliversPending).then(splitRolloverToNextSubstream)
      .then(openSubstream).then(substreamPullDeliversPending).then(onUpstreamFinish)
      .expect(invariant and state.stage.closedSubstreams == 0 and state.stage.stageCompleted)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/impl/fusing/StreamOfStreams.scala:719-727
  run splitEagerCancelAndAbortTest =
    start(SplitWhen).then(openSubstream).then(substreamCancel)
      .expect(invariant and state.stage.stageCompleted)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/impl/fusing/StreamOfStreams.scala:484-494
  run groupByOverMaxFailsTest =
    start(GroupBy).then(openSubstream).then(openSubstream).then(openSubstream)
      .expect(invariant and state.stage.stageFailed)

  // Without recreation, the keys of closed substreams use up the budget too.
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/impl/fusing/StreamOfStreams.scala:481-486
  run closedKeysCountAgainstTheBudgetTest =
    start(GroupBy).then(openSubstream).then(substreamCancel).then(openSubstream).then(substreamCancel)
      .expect(invariant and state.stage.closedSubstreams == 2)
      .then(openSubstream).expect(invariant and state.stage.stageFailed)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/impl/fusing/StreamOfStreams.scala:462
  run upstreamFailureAbortsSubstreamsTest =
    start(GroupBy).then(openSubstream).then(onUpstreamFailureAbort)
      .expect(invariant and state.stage.stageFailed)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/impl/fusing/StreamOfStreams.scala:464
  run finishWaitsForTheFirstElementTest =
    start(GroupBy).then(openSubstream).then(onUpstreamFinish)
      .expect(invariant and not(state.stage.stageCompleted) and state.stage.keepGoing and state.stage.booked == 1)

  // The stage forgets the substream but still holds its element, so `in` waits. The consumer that comes
  // late gets both elements, and then its key is closed.
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/impl/fusing/StreamOfStreams.scala:511-520
  run timeoutOfAnUnusedSubstreamTest =
    start(GroupBy).then(openSubstream).then(holdNextElementBackpressure)
      .expect(not(state.stage.parentInPulled) and state.stage.booked == 1)
      .then(subscriptionTimeout)
      .expect(invariant and state.stage.forgotten0 and not(state.stage.forgotten1)
        and state.stage.nextElemOwner == 0 and not(state.stage.parentInPulled) and state.stage.booked == 0)
      .then(substreamPullDeliversPending).then(substreamPullDeliversPending)
      .expect(invariant and state.stage.sub0 == Active and state.stage.nextElemOwner == -1
        and not(state.stage.parentInPulled))
      .then(substreamPullDeliversPending).expect(invariant and state.stage.parentInPulled)

  // The consumer of a forgotten substream cancels it, and the stage drops the held element.
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/impl/fusing/StreamOfStreams.scala:560-566
  run cancelAfterTheTimeoutFreesTheStageTest =
    start(GroupBy).then(openSubstream).then(holdNextElementBackpressure).then(subscriptionTimeout)
      .then(substreamCancel)
      .expect(invariant and state.stage.sub0 == Closed and state.stage.closedSubstreams == 1
        and state.stage.parentInPulled)

  // Each substream has a timer of its own, and a pull ends only its own timer.
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/impl/fusing/StreamOfStreams.scala:544-545
  run timersAreIndependentTest =
    start(GroupBy).then(openSubstream).then(openSubstream).expect(state.stage.booked == 2)
      .then(substreamPullDeliversPending).expect(state.stage.booked == 1)
      .then(subscriptionTimeout)
      .expect(invariant and state.stage.sub0 == Active and state.stage.forgotten1 and not(state.stage.forgotten0))
      .then(longWait).expect(invariant and state.stage.sub0 == Active)

  // The timer runs from the push of the handle, not from the opening of the substream.
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/impl/fusing/StreamOfStreams.scala:500-502
  run waitingSubstreamHasNoTimerTest =
    start(GroupBy).then(openSubstream).then(substreamPullDeliversPending)
      .then(substreamPullDeliversPending).then(openSubstreamWithoutDemand).then(longWait)
      .expect(state.stage.waiting == 1 and state.stage.booked == 0)
      .then(downstreamTakesWaiting).expect(state.stage.booked == 1)
      .then(subscriptionTimeout)
      .expect(invariant and state.stage.sub0 == Active and state.stage.forgotten1 and not(state.stage.forgotten0))

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/impl/fusing/StreamOfStreams.scala:511-520
  run timeoutCompletesAFinishedStreamTest =
    start(GroupBy).then(openSubstream).then(onUpstreamFinish).expect(not(state.stage.stageCompleted))
      .then(subscriptionTimeout).expect(invariant and state.stage.stageCompleted)

  // A timeout does not cancel the stage, although nobody listens any more. The end of `in` completes it.
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/impl/fusing/StreamOfStreams.scala:511-520
  run timeoutLeavesAnAbandonedStageTest =
    start(GroupBy).then(openSubstream).then(onMasterDownstreamCancel).then(subscriptionTimeout)
      .expect(invariant and not(state.stage.stageCompleted) and state.stage.forgotten0
        and not(state.stage.forgotten1))
      .then(onUpstreamFinish).expect(invariant and state.stage.stageCompleted)

  // A cancellation before the first pull leaves the timer, which then finds no substream.
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/impl/fusing/StreamOfStreams.scala:529-535
  run timerOutlivesACancelledSubstreamTest =
    start(GroupBy).then(openSubstream).then(substreamCancel).expect(state.stage.booked == 1)
      .then(subscriptionTimeout)
      .expect(invariant and state.stage.booked == 0 and state.stage.closedSubstreams == 1)

  // That timer forgets a new substream of the same key that still waits for `out`. Its own timer then
  // finds nothing, and its consumer still gets the first element.
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/impl/fusing/StreamOfStreams.scala:511-520
  run oldTimerHitsARecreatedSubstreamTest =
    start(GroupByRecreating).then(openSubstream).then(substreamCancel)
      .then(openSubstreamWithoutDemand).expect(state.stage.booked == 1 and state.stage.waiting == 0)
      .then(subscriptionTimeout)
      .expect(invariant and state.stage.forgotten0 and not(state.stage.forgotten1) and state.stage.waiting == 0)
      .then(downstreamTakesWaiting).then(subscriptionTimeout).then(substreamPullDeliversPending)
      .expect(invariant and state.stage.sub0 == Active and state.stage.forgotten0 and not(state.stage.forgotten1))

  // The handover of a new substream books the timer of its key anew.
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/impl/fusing/StreamOfStreams.scala:447-449
  run recreatedSubstreamReplacesTheTimerTest =
    start(GroupByRecreating).then(openSubstream).then(substreamCancel).then(openSubstream)
      .expect(invariant and state.stage.booked == 1)
      .then(subscriptionTimeout)
      .expect(invariant and state.stage.forgotten0 and not(state.stage.forgotten1) and state.stage.booked == 0)

  // `firstPushCounter` still counts a forgotten substream: a finished stream waits for its consumer.
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/impl/fusing/StreamOfStreams.scala:423-428
  run forgottenFirstElementDelaysTheCompletionTest =
    start(GroupBy).then(openSubstream).then(substreamPullDeliversPending).then(openSubstream)
      .then(subscriptionTimeout).then(onUpstreamFinish)
      .expect(invariant and not(state.stage.stageCompleted) and state.stage.forgotten1
        and not(state.stage.forgotten0))
      .then(substreamPullDeliversPending).expect(invariant and state.stage.stageCompleted)

  // A key that comes after `out` was cancelled waits for good, and the stage stops with the last other
  // substream.
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/impl/fusing/StreamOfStreams.scala:430-436
  run waitingSubstreamDoesNotKeepAnAbandonedStageTest =
    start(GroupBy).then(openSubstream).then(substreamPullDeliversPending)
      .then(substreamPullDeliversPending).then(onMasterDownstreamCancel).then(openSubstreamWithoutDemand)
      .expect(invariant and state.stage.waiting == 1 and not(state.stage.stageCompleted))
      .then(substreamCancel).expect(invariant and state.stage.stageCompleted)

  // After the end of `in`, the pulled substream ends with its element, and the stage completes when it
  // forgets the other one.
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/impl/fusing/StreamOfStreams.scala:544-558
  run finishedStreamClosesEachSubstreamTest =
    start(GroupBy).then(openSubstream).then(openSubstream).then(onUpstreamFinish)
      .then(substreamPullDeliversPending)
      .expect(invariant and state.stage.sub0 == Closed and state.stage.sub1 == FirstPending
        and state.stage.booked == 1)
      .then(subscriptionTimeout).expect(invariant and state.stage.stageCompleted)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/impl/fusing/StreamOfStreams.scala:560-566
  run cancelDropsTheHeldElementTest =
    start(GroupBy).then(openSubstream).then(substreamPullDeliversPending)
      .then(holdNextElementBackpressure).expect(not(state.stage.parentInPulled))
      .then(substreamCancel).expect(invariant and state.stage.sub0 == Closed and state.stage.parentInPulled)

  // The substream of a split times out. `in` gets no pull, and neither the end of `in` nor that of `out`
  // ends the stage, which still waits for the first pull.
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/impl/fusing/StreamOfStreams.scala:683
  run splitWhenSubstreamTimeoutTest =
    start(SplitWhen).then(openSubstream)
      .expect(invariant and state.stage.booked == 1 and state.stage.sub0 == FirstPending and state.stage.keepGoing)
      .then(subscriptionTimeout).then(longWait)
      .expect(invariant and state.stage.booked == 0 and state.stage.sub0 == TimedOut and state.stage.keepGoing
        and not(state.stage.parentInPulled))
      .then(onUpstreamFinish).expect(invariant and not(state.stage.stageCompleted) and state.stage.keepGoing)
      .then(onMasterDownstreamCancel)
      .expect(invariant and not(state.stage.stageCompleted) and state.stage.keepGoing)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/impl/fusing/StreamOfStreams.scala:683
  run splitAfterSubstreamTimeoutTest =
    start(SplitAfter).then(openSubstream).then(onUpstreamFinish).then(subscriptionTimeout)
      .expect(invariant and state.stage.sub0 == TimedOut and not(state.stage.stageCompleted)
        and state.stage.keepGoing)

  // Only a failure of `in` ends the stage then.
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/impl/fusing/StreamOfStreams.scala:765-768
  run splitFailsAfterTheTimeoutTest =
    start(SplitAfter).then(openSubstream).then(subscriptionTimeout).then(onUpstreamFailureAbort)
      .expect(invariant and state.stage.stageFailed and not(state.stage.keepGoing))

  // fraktor-added: no `expect`, so that a broken copy of the spec runs to its end.
  run splitTimeoutWitnessTest =
    start(SplitWhen).then(openSubstream).then(subscriptionTimeout)

  // fraktor-added: no `expect`, so that a broken copy of the spec runs to its end.
  run splitOpenAndPullTest =
    start(SplitWhen).then(openSubstream).then(substreamPullDeliversPending)

  // The demand of a second substream finds `in` already pulled.
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/impl/fusing/StreamOfStreams.scala:443-444
  run doublePullTest =
    start(GroupBy).then(openSubstream).then(openSubstream).then(substreamPullDeliversPending)
      .then(substreamPullDeliversPending).then(substreamPullDeliversPending)
      .expect(state.stage.parentInPulled and state.stage.demand0 and not(state.stage.demand1))
      .then(substreamPullDeliversPending).expect(invariant and state.stage.demand0 and state.stage.demand1)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/impl/fusing/StreamOfStreams.scala:475-476
  run elementReachesItsSubstreamTest =
    start(GroupBy).then(openSubstream).then(substreamPullDeliversPending)
      .then(substreamPullDeliversPending).then(elementReachesItsSubstream)
      .expect(invariant and not(state.stage.demand0 or state.stage.demand1) and not(state.stage.parentInPulled))
      .then(substreamPullDeliversPending).expect(state.stage.parentInPulled)
      .then(elementReachesItsSubstream).expect(invariant and not(state.stage.demand0 or state.stage.demand1))

  // The element that splits opens the next substream, which has a timer of its own.
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/impl/fusing/StreamOfStreams.scala:729-755
  run splitWhenRolloverBooksTheNextTimerTest =
    start(SplitWhen).then(openSubstream).then(substreamPullDeliversPending)
      .then(substreamPullDeliversPending).then(splitRolloverToNextSubstream)
      .expect(invariant and state.stage.sub0 == FirstPending and state.stage.booked == 1)
      .then(subscriptionTimeout).expect(invariant and state.stage.sub0 == TimedOut)
}
