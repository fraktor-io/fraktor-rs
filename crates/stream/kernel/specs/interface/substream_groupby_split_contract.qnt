// SPDX-License-Identifier: Apache-2.0
// spec-kind: interface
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

// The substreams of `groupBy`, `splitWhen` and `splitAfter` as the sender, the receiver of the
// substreams and their consumers see them: when the sender is asked, which consumer gets an element,
// how many keys `maxSubstreams` allows, how long an unused substream may wait, and who sees which end.
//
// `substream_groupby_split_rules` holds these promises. It has two places for substreams, as many as
// the bound of `groupBy` allows here. `Contract` is what the past of the stream says about its future.
// The time is the order in which the subscription timeouts of the substreams run out.
//
// A consumer runs its substream when it first asks or cancels. The limit of time differs:
// - `groupBy` stops counting on the substream, but its source goes on working. Without recreation its
//   key is used up. An element that waits for it goes on blocking the others.
// - A split fails the source, and waits for the first element to be taken. So nobody asks the sender,
//   and only a failure of the sender ends the stream.
//
// Left out:
// - A substream that is opened again beside one of the same key that ran out of time.
//   `substream_edges_test.rs` tests it.
// - A split whose predicate decides about an element without a substream, whose substream is cancelled
//   under `Resume`, or whose receiver is gone when the next substream opens:
//   `split_handover_contract.qnt`.
//
// Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f
// impl: stream/src/main/scala/org/apache/pekko/stream/impl/fusing/StreamOfStreams.scala:385-775, stream/src/main/scala/org/apache/pekko/stream/impl/fusing/StreamOfStreams.scala:895-990, stream/src/main/scala/org/apache/pekko/stream/stage/GraphStage.scala:957-1000, stream/src/main/scala/org/apache/pekko/stream/stage/GraphStage.scala:1790-1870
// spec: stream-tests/src/test/scala/org/apache/pekko/stream/scaladsl/FlowGroupBySpec.scala:103-729, stream-tests/src/test/scala/org/apache/pekko/stream/scaladsl/FlowSplitWhenSpec.scala:83-398, stream-tests/src/test/scala/org/apache/pekko/stream/scaladsl/FlowSplitAfterSpec.scala:90-313
// Differences: none.
module substream_groupby_split_rules {
  // fraktor-added: `maxSubstreams` in the model, and the number of its places.
  pure val BUDGET = 2

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/impl/fusing/StreamOfStreams.scala:385-388
  type Operator = GroupBy | GroupByRecreating | SplitWhen | SplitAfter

  // A substream that waits for the demand of the receiver, that nobody has asked yet, whose consumer has
  // its last element, whose consumer waits, or whose source failed because nobody used it in time.
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/impl/fusing/StreamOfStreams.scala:402-411
  type Life = Vacant | Waiting | Unused | Fed | Asking | Expired

  // `late`: `groupBy` does not count on it any more. `backlog`: an element behind the first one waits for
  // its consumer. `delayed`: it had to wait for the receiver, and nobody has asked it yet.
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/impl/fusing/StreamOfStreams.scala:402-411
  type Place = { life: Life, late: bool, backlog: bool, delayed: bool }

  // The places whose limit of time runs, the earliest end first.
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/impl/fusing/StreamOfStreams.scala:447-449
  type Limits = NoLimit | OnlyFirst | OnlySecond | FirstThenSecond | SecondThenFirst

  // fraktor-added: whether the stream goes on, for all its neighbours together.
  type Stream = Running | Completed | Failed

  // `usedUp`: keys whose elements are dropped. `abandoned`: a consumer cancelled a delayed substream.
  // fraktor-added: one record for what the neighbours can expect.
  type Contract = {
    operator: Operator,
    first: Place,
    second: Place,
    limits: Limits,
    usedUp: int,
    abandoned: bool,
    asked: bool,
    outAsked: bool,
    senderOver: bool,
    receiverOver: bool,
    stream: Stream,
  }

  // Apalache copies an argument to every place that uses it. A definition that uses a contract state more
  // than once therefore binds it to a name first, which keeps the check fast.

  // fraktor-added: a place without a substream.
  pure val VACANT: Place = { life: Vacant, late: false, backlog: false, delayed: false }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/impl/fusing/StreamOfStreams.scala:402-411
  pure def fresh(operator: Operator): Contract = {
    operator: operator, first: VACANT, second: VACANT, limits: NoLimit, usedUp: 0, abandoned: false,
    asked: false, outAsked: false, senderOver: false, receiverOver: false, stream: Running,
  }

  // fraktor-added: tells `groupBy` from the splits.
  pure def isGroupBy(operator: Operator): bool = operator == GroupBy or operator == GroupByRecreating

  // fraktor-added: the substream at one place.
  pure def at(c: Contract, place: int): Place = if (place == 0) c.first else c.second

  // fraktor-added: replaces the substream at one place.
  pure def placed(raw: Contract, place: int, sub: Place): Contract = {
    val c = raw
    val present = sub
    if (place == 0) { ...c, first: present } else { ...c, second: present }
  }

  // fraktor-added: the limits without the one of `place`.
  pure def without(limits: Limits, place: int): Limits = match limits {
    | NoLimit => NoLimit
    | OnlyFirst => if (place == 0) NoLimit else OnlyFirst
    | OnlySecond => if (place == 1) NoLimit else OnlySecond
    | FirstThenSecond => if (place == 0) OnlySecond else OnlyFirst
    | SecondThenFirst => if (place == 0) OnlySecond else OnlyFirst
  }

  // The limit of `place` starts anew, and so ends last.
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/impl/fusing/StreamOfStreams.scala:447-449
  pure def restarted(limits: Limits, place: int): Limits = {
    val others = without(limits, place)
    if (place == 0) (if (others == NoLimit) OnlyFirst else SecondThenFirst)
    else if (others == NoLimit) OnlySecond
    else FirstThenSecond
  }

  // fraktor-added: whether the limit of `place` runs.
  pure def isLimited(limits: Limits, place: int): bool = without(limits, place) != limits

  // fraktor-added: the place whose limit ends first.
  pure def earliest(limits: Limits): int = if (limits == OnlyFirst or limits == FirstThenSecond) 0 else 1

  // The stream counts on this substream (`activeSubstreamsMap`).
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/impl/fusing/StreamOfStreams.scala:402-403
  pure def isCounted(sub: Place): bool = sub.life != Vacant and not(sub.late)

  // Its first element was not taken.
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/impl/fusing/StreamOfStreams.scala:410-411
  pure def isUntouched(sub: Place): bool = sub.life == Waiting or sub.life == Unused or sub.life == Expired

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/impl/fusing/StreamOfStreams.scala:481-482
  pure def countedPlaces(c: Contract): int =
    (if (isCounted(c.first)) 1 else 0) + (if (isCounted(c.second)) 1 else 0)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/impl/fusing/StreamOfStreams.scala:404
  pure def isOneWaiting(c: Contract): bool = c.first.life == Waiting or c.second.life == Waiting

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/impl/fusing/StreamOfStreams.scala:405-406
  pure def isOneHeld(c: Contract): bool = c.first.backlog or c.second.backlog

  // The end reaches the sender, the receiver and every consumer at once.
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/impl/fusing/StreamOfStreams.scala:423-428
  pure def ended(c: Contract, how: Stream): Contract =
    { ...fresh(c.operator), senderOver: true, receiverOver: true, stream: how }

  // The sender has completed. The stream follows when no element is left that somebody may still take.
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/impl/fusing/StreamOfStreams.scala:423-428
  pure def triedToComplete(raw: Contract): Contract = {
    val c = raw
    if (countedPlaces(c) == 0 or not(isOneHeld(c) or isUntouched(c.first) or isUntouched(c.second))) ended(c, Completed)
    else c
  }

  // The receiver is gone. The stream follows unless a consumer has a substream.
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/impl/fusing/StreamOfStreams.scala:430-436
  pure def triedToCancel(raw: Contract): Contract = {
    val c = raw
    if (countedPlaces(c) == 0 or (countedPlaces(c) == 1 and isOneWaiting(c))) ended(c, Completed) else c
  }

  // A substream is over. Without recreation its key is used up. With it, the limit of the key runs on.
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/impl/fusing/StreamOfStreams.scala:529-535
  pure def vacated(raw: Contract, place: int): Contract = {
    val c = raw
    val rest = placed(c, place, VACANT)
    if (c.operator == GroupByRecreating) rest
    else {
      ...rest,
      limits: without(c.limits, place),
      usedUp: c.usedUp + (if (c.operator == GroupBy and not(at(c, place).late)) 1 else 0),
    }
  }

  // `needToPull`: the sender is asked unless an element or a substream waits for somebody.
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/impl/fusing/StreamOfStreams.scala:443-444
  pure def senderAsked(raw: Contract): Contract = {
    val c = raw
    if (c.senderOver or isOneHeld(c) or isOneWaiting(c)) c else { ...c, asked: true }
  }

  // The receiver asks for a substream. An element that waits for a late substream fails the stream here,
  // because the stage looks for its substream.
  // Also `StreamOfStreams.scala:629-635`.
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/impl/fusing/StreamOfStreams.scala:445-460
  pure def afterReceiverAsks(raw: Contract): Contract = {
    val c = raw
    val asking = { ...c, outAsked: true }
    if (isOneWaiting(c)) {
      val place = if (c.first.life == Waiting) 0 else 1
      { ...placed(c, place, { ...at(c, place), life: Unused }), limits: restarted(c.limits, place) }
    }
    else if ((c.first.backlog and c.first.late) or (c.second.backlog and c.second.late)) ended(c, Failed)
    else if (isGroupBy(c.operator) or c.first.life == Vacant) senderAsked(asking)
    else asking
  }

  // The receiver gets a new substream, or it waits for the receiver.
  // Also `StreamOfStreams.scala:662-681`.
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/impl/fusing/StreamOfStreams.scala:496-509
  pure def opened(raw: Contract): Contract = {
    val c = raw
    val place = if (c.first.life == Vacant) 0 else 1
    if (not(isGroupBy(c.operator)) and c.receiverOver) ended(c, Completed)
    else if (c.outAsked) {
      ...placed(c, place, { ...VACANT, life: Unused }), outAsked: false, limits: restarted(c.limits, place),
    }
    else placed(c, place, { ...VACANT, life: Waiting, delayed: isGroupBy(c.operator) })
  }

  // The sender gives an element of a new key, or the first element of a split. `resumes` is the answer of
  // the strategy to one key too many. A dropped element is followed by demand for the next one.
  // Also `StreamOfStreams.scala:642-655`.
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/impl/fusing/StreamOfStreams.scala:481-503
  pure def afterNewKey(raw: Contract, resumes: bool): Contract = {
    val c = raw
    if (isGroupBy(c.operator) and countedPlaces(c) + c.usedUp >= BUDGET) (if (resumes) c else ended(c, Failed))
    else opened({ ...c, asked: false })
  }

  // The sender gives an element of the key at `place`. A late substream does not get it.
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/impl/fusing/StreamOfStreams.scala:472-480
  pure def afterKnownKey(raw: Contract, place: int): Contract = {
    val c = raw
    val sub = at(c, place)
    val taken = { ...c, asked: false }
    if (sub.late) c
    else if (sub.life == Asking) placed(taken, place, { ...sub, life: Fed })
    else placed(taken, place, { ...sub, backlog: true })
  }

  // The key function or the predicate fails. `resumes` is the answer of the strategy.
  // Also `StreamOfStreams.scala:746-755`.
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/impl/fusing/StreamOfStreams.scala:487-494
  pure def afterKeyFailure(raw: Contract, resumes: bool): Contract = {
    val c = raw
    if (resumes) c else ended(c, Failed)
  }

  // The element splits: `splitWhen` opens the next substream with it, and `splitAfter` asks for its first one.
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/impl/fusing/StreamOfStreams.scala:729-745
  pure def afterSplit(raw: Contract): Contract = {
    val c = raw
    if (c.operator == SplitWhen) opened(vacated({ ...c, asked: false }, 0)) else vacated(c, 0)
  }

  // A consumer asks: it gets the first element, or the one that waits for it, or the sender is asked.
  // Once the sender has completed, the substream ends behind its last element. When the receiver is gone
  // too, the first element ends the stream, unless some substream had to wait for the receiver.
  // Also `StreamOfStreams.scala:706-717`.
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/impl/fusing/StreamOfStreams.scala:537-558
  pure def afterConsumerAsks(raw: Contract, place: int): Contract = {
    val c = raw
    val sub = at(c, place)
    val timely = { ...c, limits: without(c.limits, place) }
    val isFirst = sub.life == Unused
    val served =
      if (isFirst) placed(timely, place, { ...sub, life: Fed, delayed: false })
      else if (sub.backlog) placed(timely, place, { ...sub, backlog: false, life: Fed })
      else senderAsked(placed(timely, place, { ...sub, life: Asking }))
    val coming =
      if (c.senderOver and not(at(served, place).backlog)) triedToComplete(vacated(served, place)) else served
    val isAlone = isFirst and c.senderOver and c.receiverOver and isGroupBy(c.operator)
    val isKept = coming.first.delayed or coming.second.delayed or coming.abandoned
    if (isAlone and not(isKept)) ended(coming, Completed) else coming
  }

  // A consumer cancels. What waited for it is dropped.
  // Also `StreamOfStreams.scala:719-727`.
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/impl/fusing/StreamOfStreams.scala:560-566
  pure def afterConsumerCancels(raw: Contract, place: int): Contract = {
    val c = raw
    val left = { ...vacated(c, place), abandoned: c.abandoned or at(c, place).delayed }
    if (not(isGroupBy(c.operator))) ended(c, Completed)
    else {
      val leftAlone = if (c.receiverOver) triedToCancel(left) else left
      if (leftAlone.stream != Running) leftAlone
      else if (c.senderOver) triedToComplete(left)
      else senderAsked(left)
    }
  }

  // The earliest limit runs out. The sender is not asked.
  // Also `StreamOfStreams.scala:683`.
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/impl/fusing/StreamOfStreams.scala:511-520
  pure def afterTheLimit(raw: Contract): Contract = {
    val c = raw
    val place = earliest(c.limits)
    val sub = at(c, place)
    val rest = { ...c, limits: without(c.limits, place) }
    if (not(isGroupBy(c.operator))) placed(rest, place, { ...sub, life: Expired })
    else if (not(isCounted(sub))) rest
    else {
      val late = {
        ...placed(rest, place, { ...sub, late: true }),
        usedUp: c.usedUp + (if (c.operator == GroupBy) 1 else 0),
      }
      if (c.senderOver) triedToComplete(late) else late
    }
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/impl/fusing/StreamOfStreams.scala:464
  pure def afterSenderCompletes(c: Contract): Contract = triedToComplete({ ...c, asked: false, senderOver: true })

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/impl/fusing/StreamOfStreams.scala:462
  pure def afterSenderFails(c: Contract): Contract = ended(c, Failed)

  // Also `StreamOfStreams.scala:637-640`.
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/impl/fusing/StreamOfStreams.scala:466
  pure def afterReceiverCancels(c: Contract): Contract =
    triedToCancel({ ...c, outAsked: false, receiverOver: true })

  // No more substreams than `maxSubstreams` allows, and keys that are used up count.
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/impl/fusing/StreamOfStreams.scala:481-486
  pure def budgetHolds(c: Contract): bool =
    c.usedUp >= 0 and (isGroupBy(c.operator) implies countedPlaces(c) + c.usedUp <= BUDGET)

  // Nobody asks the sender while something waits, and what waits belongs to a substream.
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/impl/fusing/StreamOfStreams.scala:443-444
  pure def waitingHolds(c: Contract): bool = and {
    c.asked implies not(isOneHeld(c) or isOneWaiting(c) or c.senderOver),
    not(isOneHeld(c) and isOneWaiting(c)),
    not(c.first.backlog and c.second.backlog),
    isOneWaiting(c) implies not(c.outAsked),
    c.first.backlog implies (c.first.life == Unused or c.first.life == Fed),
    c.second.backlog implies (c.second.life == Unused or c.second.life == Fed),
  }

  // The limit runs from the moment the receiver gets a substream until its consumer asks.
  // Also `StreamOfStreams.scala:544-545`.
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/impl/fusing/StreamOfStreams.scala:447-449
  pure def limitHolds(c: Contract, place: int): bool = {
    val sub = at(c, place)
    val runs = isLimited(c.limits, place)
    and {
      sub.life == Unused and not(sub.late) implies runs,
      sub.life == Fed or sub.life == Asking or sub.life == Expired implies not(runs),
      runs and c.operator != GroupByRecreating implies (sub.life == Unused and not(sub.late)),
    }
  }

  // A split has one substream at a time, and rests until its first element is taken, also when the
  // substream has expired.
  // Also `StreamOfStreams.scala:683`.
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/impl/fusing/StreamOfStreams.scala:617-635
  pure def splitHolds(c: Contract): bool =
    if (isGroupBy(c.operator)) c.first.life != Expired and c.second.life != Expired
    else and {
      c.second == VACANT,
      not(c.first.late or c.first.backlog or c.first.delayed),
      c.usedUp == 0,
      isUntouched(c.first) implies not(c.asked),
    }

  // The stream goes on behind the sender only for an element that somebody may still take, and nothing is
  // left of it afterwards.
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/impl/fusing/StreamOfStreams.scala:423-428
  pure def endHolds(c: Contract): bool =
    if (c.stream == Running) (c.senderOver implies (isOneHeld(c) or isUntouched(c.first) or isUntouched(c.second)))
    else and {
      c.first == VACANT, c.second == VACANT, c.limits == NoLimit,
      not(c.asked), not(c.outAsked), c.senderOver, c.receiverOver,
    }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/impl/fusing/StreamOfStreams.scala:385-575
  pure def contractHolds(c: Contract): bool = and {
    budgetHolds(c), waitingHolds(c), limitHolds(c, 0), limitHolds(c, 1), splitHolds(c), endHolds(c),
  }
}

module substream_groupby_split_contract {
  import substream_groupby_split_rules.*

  // fraktor-added: bound of the elements that the sender gives in one run of the model.
  pure val MAX_GIVEN = 6

  // What the strategy answers when the key function or the predicate fails, or a key is one too many.
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/impl/fusing/StreamOfStreams.scala:487-494
  type Strategy = Stop | Resume

  // What the key function or the predicate says about an element: a key without a substream, or the first
  // element of a split; the key of the substream with this number; an exception; or a split.
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream-tests/src/test/scala/org/apache/pekko/stream/scaladsl/FlowGroupBySpec.scala:281-323
  type Given = Opens | For({ index: int }) | Fails | Separates

  // fraktor-added: how the sender ended, by itself or not.
  type Sender = Sending | Completing | Failing | Cancelled

  // `GotLateFailure`: the receiver asked while an element waited for a late substream.
  // Also `FlowGroupBySpec.scala:338-356`.
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/impl/fusing/StreamOfStreams.scala:452-454
  type Receiver = Receiving | Left | GotCompletion | GotKeyFailure | GotTooMany | GotSenderFailure | GotLateFailure

  // `Unopened`: nobody has run the source yet. The others say what its consumer did or saw.
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream-tests/src/test/scala/org/apache/pekko/stream/scaladsl/FlowSplitWhenSpec.scala:314-327
  type Consumer =
    | Unopened
    | Consuming
    | Gone
    | SawCompletion
    | SawKeyFailure
    | SawTooMany
    | SawSenderFailure
    | SawLateFailure
    | SawTimeout

  // A substream that the receiver got. An element is the number that the sender gave it. `due`: elements
  // that wait for the consumer. `fate`: what a consumer sees now, also before it runs the source.
  // Also `StreamOfStreams.scala:895-990`.
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/impl/fusing/StreamOfStreams.scala:524-528
  type Substream = { place: int, due: List[int], got: List[int], fate: Consumer, consumer: Consumer }

  // fraktor-added: one record for the promises of the stream and for what its neighbours did and saw.
  type State = {
    stage: Contract,
    strategy: Strategy,
    given: int,
    sender: Sender,
    receiver: Receiver,
    substreams: List[Substream],
  }

  // fraktor-added: the step that a replay plays.
  type Action =
    | Start({ operator: Operator, strategy: Strategy })
    | ReceiverAsks
    | ReceiverCancels
    | SenderGives({ element: Given })
    | SenderCompletes
    | SenderFails
    | ConsumerAsks({ index: int })
    | ConsumerCancels({ index: int })
    | LimitRunsOut({ index: int })
    | TimePasses
    | Idle

  // fraktor-added: the one state variable.
  var state: State

  // fraktor-added: names the step for the replay.
  var lastAction: Action

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/impl/fusing/StreamOfStreams.scala:402-411
  pure def initialOf(operator: Operator, strategy: Strategy): State =
    { stage: fresh(operator), strategy: strategy, given: 0, sender: Sending, receiver: Receiving, substreams: [] }

  // fraktor-added: the end of a substream, which a consumer sees once it has run the source.
  pure def finished(sub: Substream, end: Consumer): Substream =
    if (sub.fate != Consuming) sub
    else { ...sub, due: [], fate: end, consumer: if (sub.consumer == Consuming) end else sub.consumer }

  // What the neighbours see when the promises change to `after`. If the stream ends there, the receiver
  // sees `how` and every consumer `end`, also the one of a late substream.
  // Also `GraphStage.scala:957-1000`.
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/impl/fusing/StreamOfStreams.scala:438-441
  pure def shows(before: State, after: Contract, how: Receiver, end: Consumer): State = {
    val s = before
    val coming = after
    val stops = coming.stream != Running
    {
      ...s,
      stage: coming,
      sender: if (stops and s.sender == Sending) Cancelled else s.sender,
      receiver: if (stops and s.receiver == Receiving) how else s.receiver,
      substreams: s.substreams.foldl([], (seen, sub) => {
        val now = at(coming, sub.place)
        seen.append(
          if (stops) finished(sub, end)
          else if (now.life == Vacant) finished(sub, SawCompletion)
          else if (now.life == Expired) finished(sub, SawTimeout)
          else sub
        )
      }),
    }
  }

  // The receiver gets the substream at `place`, whose first element is the last one that the sender gave.
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/impl/fusing/StreamOfStreams.scala:496-503
  pure def handedOver(s: State, place: int): State = {
    ...s,
    substreams: s.substreams.append(
      { place: place, due: [s.given], got: [], fate: Consuming, consumer: Unopened }
    ),
  }

  // fraktor-added: changes the substream with one number.
  pure def changed(before: State, index: int, change: Substream => Substream): State = {
    val s = before
    { ...s, substreams: s.substreams.replaceAt(index, change(s.substreams[index])) }
  }

  // An element opens a substream, which the receiver gets if it has asked. One key too many ends the
  // stream unless the strategy resumes.
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/impl/fusing/StreamOfStreams.scala:481-503
  pure def openedBy(s: State): State = {
    val coming = afterNewKey(s.stage, s.strategy == Resume)
    val shown = shows(s, coming, GotTooMany, SawTooMany)
    val place = if (s.stage.first.life == Vacant) 0 else 1
    if (s.stage.outAsked and not(coming.outAsked) and coming.stream == Running) handedOver(shown, place) else shown
  }

  // An element of a key that the receiver has got a substream for. It is dropped when the key is used up.
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/impl/fusing/StreamOfStreams.scala:472-480
  pure def givenTo(s: State, index: int): State = {
    val sub = s.substreams[index]
    if (sub.fate != Consuming) s
    else {
      val place = at(s.stage, sub.place)
      val told = { ...s, stage: afterKnownKey(s.stage, sub.place) }
      if (place.late) told
      else if (place.life == Asking) changed(told, index, old => { ...old, got: old.got.append(s.given) })
      else changed(told, index, old => { ...old, due: old.due.append(s.given) })
    }
  }

  // `splitWhen` gives the element to the next substream, and `splitAfter` to the present one.
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/impl/fusing/StreamOfStreams.scala:729-755
  pure def separated(s: State): State = {
    val last = s.substreams.length() - 1
    val coming = afterSplit(s.stage)
    val present = changed(s, last, sub => finished(
      if (s.stage.operator == SplitAfter) { ...sub, got: sub.got.append(s.given) } else sub, SawCompletion))
    val shown = { ...present, stage: coming }
    if (s.stage.operator == SplitWhen and coming.first.life == Unused) handedOver(shown, 0) else shown
  }

  // fraktor-added: starts the stream with one of the operators and one strategy.
  action start(operator: Operator, strategy: Strategy): bool = all {
    state' = initialOf(operator, strategy),
    lastAction' = Start({ operator: operator, strategy: strategy }),
  }

  // fraktor-added: every operator with every strategy.
  action init: bool = {
    nondet operator = Set(GroupBy, GroupByRecreating, SplitWhen, SplitAfter).oneOf()
    nondet strategy = Set(Stop, Resume).oneOf()
    start(operator, strategy)
  }

  // Also `StreamOfStreams.scala:629-635`.
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/impl/fusing/StreamOfStreams.scala:445-460
  action receiverAsks: bool = all {
    state.receiver == Receiving,
    not(state.stage.outAsked),
    state' = {
      val place = if (state.stage.first.life == Waiting) 0 else 1
      val shown = shows(state, afterReceiverAsks(state.stage), GotLateFailure, SawLateFailure)
      if (isOneWaiting(state.stage)) handedOver(shown, place) else shown
    },
    lastAction' = ReceiverAsks,
  }

  // Also `StreamOfStreams.scala:637-640`.
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/impl/fusing/StreamOfStreams.scala:466
  action receiverCancels: bool = all {
    state.receiver == Receiving,
    state' = shows({ ...state, receiver: Left }, afterReceiverCancels(state.stage), Left, SawCompletion),
    lastAction' = ReceiverCancels,
  }

  // The guards leave out a newer substream of a key whose older one is late, and what
  // `split_handover_contract.qnt` has.
  // Also `StreamOfStreams.scala:642-655`, `StreamOfStreams.scala:729-755`.
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/impl/fusing/StreamOfStreams.scala:468-495
  action senderGives(element: Given): bool = all {
    state.stage.asked,
    state.given < MAX_GIVEN,
    match element {
      | Opens =>
          if (isGroupBy(state.stage.operator)) or {
            state.stage.first.life == Vacant,
            state.stage.second.life == Vacant,
            countedPlaces(state.stage) + state.stage.usedUp >= BUDGET,
          } else state.stage.first.life == Vacant
      | For(sub) => and {
          sub.index < state.substreams.length(),
          state.substreams[sub.index].fate == Consuming or state.stage.operator == GroupBy,
          state.stage.operator == GroupByRecreating implies
            not(at(state.stage, state.substreams[sub.index].place).late),
        }
      | Fails => isGroupBy(state.stage.operator) or state.stage.first.life != Vacant
      | Separates => and {
          not(isGroupBy(state.stage.operator)), state.stage.first.life != Vacant, state.receiver == Receiving,
        }
    },
    state' = {
      val taken = { ...state, given: state.given + 1 }
      match element {
        | Opens => openedBy(taken)
        | For(sub) => givenTo(taken, sub.index)
        | Fails =>
            shows(taken, afterKeyFailure(state.stage, state.strategy == Resume), GotKeyFailure, SawKeyFailure)
        | Separates => separated(taken)
      }
    },
    lastAction' = SenderGives({ element: element }),
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/impl/fusing/StreamOfStreams.scala:464
  action senderCompletes: bool = all {
    state.sender == Sending,
    state' = shows({ ...state, sender: Completing }, afterSenderCompletes(state.stage), GotCompletion, SawCompletion),
    lastAction' = SenderCompletes,
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/impl/fusing/StreamOfStreams.scala:462
  action senderFails: bool = all {
    state.sender == Sending,
    state' = shows({ ...state, sender: Failing }, afterSenderFails(state.stage), GotSenderFailure, SawSenderFailure),
    lastAction' = SenderFails,
  }

  // The consumer runs the source if it has not done so yet, and asks for one element. When the
  // substream has ended meanwhile, it sees that end.
  // Also `StreamOfStreams.scala:706-717`, `StreamOfStreams.scala:955-975`.
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/impl/fusing/StreamOfStreams.scala:537-558
  action consumerAsks(index: int): bool = all {
    index < state.substreams.length(),
    state.substreams[index].consumer == Unopened or (state.substreams[index].consumer == Consuming
      and at(state.stage, state.substreams[index].place).life != Asking),
    state' = {
      val sub = state.substreams[index]
      if (sub.fate != Consuming) changed(state, index, old => { ...old, consumer: old.fate })
      else {
        val served = changed(state, index, old => {
          ...old,
          consumer: Consuming,
          due: if (old.due == []) [] else old.due.tail(),
          got: if (old.due == []) old.got else old.got.append(old.due.head()),
        })
        shows(served, afterConsumerAsks(state.stage, sub.place), GotCompletion, SawCompletion)
      }
    },
    lastAction' = ConsumerAsks({ index: index }),
  }

  // The strategy of a split decides about a cancelled substream, and here it stops.
  // Also `StreamOfStreams.scala:719-727`.
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/impl/fusing/StreamOfStreams.scala:560-566
  action consumerCancels(index: int): bool = all {
    index < state.substreams.length(),
    state.substreams[index].fate == Consuming,
    isGroupBy(state.stage.operator) or state.strategy == Stop,
    state' = {
      val left = changed(state, index, old => { ...old, due: [], fate: Gone, consumer: Gone })
      shows(left, afterConsumerCancels(state.stage, state.substreams[index].place), GotCompletion, SawCompletion)
    },
    lastAction' = ConsumerCancels({ index: index }),
  }

  // The subscription timeout is over, counted from the moment the receiver got the substream `index`. It
  // is the last substream that the receiver got of its key.
  // Also `StreamOfStreams.scala:683`.
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/impl/fusing/StreamOfStreams.scala:511-520
  action limitRunsOut(index: int): bool = all {
    state.stage.limits != NoLimit,
    index < state.substreams.length(),
    state.substreams[index].place == earliest(state.stage.limits),
    state.substreams.indices().forall(i =>
      i > index implies state.substreams[i].place != state.substreams[index].place),
    state' = shows(state, afterTheLimit(state.stage), GotCompletion, SawCompletion),
    lastAction' = LimitRunsOut({ index: index }),
  }

  // Much time passes while no limit runs, and nobody sees a difference.
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/impl/fusing/StreamOfStreams.scala:544-545
  action timePasses: bool = all {
    state.stage.limits == NoLimit,
    state.stage.stream == Running,
    state' = state,
    lastAction' = TimePasses,
  }

  // fraktor-added: nothing has to happen once the stream has ended, so a run of the model never blocks.
  action idle: bool = all { state.stage.stream != Running, state' = state, lastAction' = Idle }

  // fraktor-added: next-state relation of the model.
  action step: bool = {
    nondet index = 0.to(MAX_GIVEN).oneOf()
    nondet element = Set(Opens, For({ index: index }), Fails, Separates).oneOf()
    any {
      receiverAsks,
      receiverCancels,
      senderGives(element),
      senderCompletes,
      senderFails,
      consumerAsks(index),
      consumerCancels(index),
      limitRunsOut(index),
      timePasses,
      idle,
    }
  }

  // fraktor-added: the promises that an internal model has to keep as well.
  val contractKept: bool = contractHolds(state.stage)

  // Every neighbour sees the end of the stream at once.
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/impl/fusing/StreamOfStreams.scala:423-441
  val theStreamEndsAsOne: bool = if (state.stage.stream == Running) and {
    state.receiver == Receiving or state.receiver == Left,
    state.sender == Sending or state.sender == Completing,
  } else and {
    state.receiver != Receiving,
    state.sender != Sending,
    state.substreams.indices().forall(i => state.substreams[i].fate != Consuming),
  }

  // An element that waits stays until its consumer takes it or cancels, also when the substream is late.
  // Also `StreamOfStreams.scala:544-556`.
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/impl/fusing/StreamOfStreams.scala:511-520
  val waitingElementsStay: bool = state.substreams.indices().forall(i => {
    val sub = state.substreams[i]
    val place = at(state.stage, sub.place)
    sub.fate == Consuming implies and {
      place.life != Vacant,
      sub.due.length() == (if (isUntouched(place)) 1 else 0) + (if (place.backlog) 1 else 0),
    }
  })

  // No consumer gets an element twice, or before one that the sender gave earlier.
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/impl/fusing/StreamOfStreams.scala:472-480
  val elementsKeepTheirOrder: bool = state.substreams.indices().forall(i => {
    val sequence = state.substreams[i].got.concat(state.substreams[i].due)
    sequence.indices().forall(j => and {
      sequence[j] <= state.given,
      j > 0 implies sequence[j - 1] < sequence[j],
    })
  })

  // The source of `groupBy` goes on working behind its limit. Only the one of a split fails.
  // Also `StreamOfStreams.scala:683`.
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/impl/fusing/StreamOfStreams.scala:511-520
  val onlyASplitFailsALateSource: bool = state.substreams.indices().forall(i =>
    state.substreams[i].fate == SawTimeout implies not(isGroupBy(state.stage.operator)))

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/impl/fusing/StreamOfStreams.scala:385-775
  val invariant: bool = and {
    contractKept, theStreamEndsAsOne, waitingElementsStay, elementsKeepTheirOrder, onlyASplitFailsALateSource,
  }

  // Each key has its substream, and an element that waits for one consumer blocks the other.
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream-tests/src/test/scala/org/apache/pekko/stream/scaladsl/FlowGroupBySpec.scala:103-139
  run eachKeyHasItsSubstreamTest = start(GroupBy, Stop)
    .then(receiverAsks).then(senderGives(Opens)).expect(not(state.stage.asked) and invariant)
    .then(consumerAsks(0)).expect(state.substreams[0].got == [1] and not(state.stage.asked) and invariant)
    .then(consumerAsks(0)).expect(state.stage.asked and invariant)
    .then(senderGives(For({ index: 0 }))).expect(state.substreams[0].got == [1, 2] and invariant)
    .then(receiverAsks).then(senderGives(Opens)).then(consumerAsks(1)).then(consumerAsks(1))
    .then(senderGives(For({ index: 0 })))
    .expect(state.substreams[0].due == [4] and not(state.stage.asked) and invariant)
    .then(consumerAsks(0)).then(senderCompletes)
    .expect(state.substreams[0].got == [1, 2, 4] and state.receiver == GotCompletion and invariant)
    .then(idle).expect(invariant)

  // The sender rests while an element waits for one consumer, although another one asks.
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/impl/fusing/StreamOfStreams.scala:443-444
  run waitingElementBlocksTheOtherConsumerTest = start(GroupBy, Stop)
    .then(receiverAsks).then(senderGives(Opens)).then(receiverAsks).then(senderGives(Opens))
    .then(consumerAsks(0)).then(consumerAsks(1)).then(receiverAsks).then(senderGives(For({ index: 1 })))
    .then(consumerAsks(0)).expect(not(state.stage.asked) and state.substreams[1].due == [3] and invariant)
    .then(consumerAsks(1)).expect(not(state.stage.asked) and state.substreams[1].got == [2, 3] and invariant)
    .then(consumerAsks(1)).expect(state.stage.asked and invariant)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream-tests/src/test/scala/org/apache/pekko/stream/scaladsl/FlowGroupBySpec.scala:164-181
  run cancelledConsumerLeavesTheOthersTest = start(GroupBy, Stop)
    .then(receiverAsks).then(senderGives(Opens)).then(receiverAsks).then(senderGives(Opens)).then(consumerAsks(0))
    .then(consumerCancels(0)).expect(state.stage.asked and state.receiver == Receiving and invariant)
    .then(consumerAsks(1)).then(senderCompletes)
    .expect(state.substreams[1].got == [2] and state.receiver == GotCompletion and invariant)

  // The cancellation drops the element that waits, and the sender is asked again.
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/impl/fusing/StreamOfStreams.scala:560-566
  run cancellationDropsTheWaitingElementTest = start(GroupBy, Stop)
    .then(receiverAsks).then(senderGives(Opens)).then(receiverAsks).then(senderGives(For({ index: 0 })))
    .expect(not(state.stage.asked) and invariant)
    .then(consumerCancels(0)).expect(state.stage.asked and invariant)
    .then(senderGives(For({ index: 0 }))).expect(state.stage.asked and state.substreams[0].got == [] and invariant)

  // Also `FlowGroupBySpec.scala:325-336`.
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream-tests/src/test/scala/org/apache/pekko/stream/scaladsl/FlowGroupBySpec.scala:183-194
  run earlyCancellationEndsTheStreamTest = start(GroupBy, Stop)
    .then(receiverCancels).expect(state.sender == Cancelled and invariant)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream-tests/src/test/scala/org/apache/pekko/stream/scaladsl/FlowGroupBySpec.scala:196-202
  run emptyStreamCompletesTest = start(GroupBy, Stop)
    .then(receiverAsks).then(senderCompletes).expect(state.receiver == GotCompletion and invariant)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream-tests/src/test/scala/org/apache/pekko/stream/scaladsl/FlowGroupBySpec.scala:222-248
  run senderFailureReachesTheConsumersTest = start(GroupBy, Resume)
    .then(receiverAsks).then(senderGives(Opens)).then(consumerAsks(0)).then(senderFails)
    .expect(state.receiver == GotSenderFailure and state.substreams[0].consumer == SawSenderFailure and invariant)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream-tests/src/test/scala/org/apache/pekko/stream/scaladsl/FlowGroupBySpec.scala:250-279
  run keyFailureEndsTheStreamTest = start(GroupBy, Stop)
    .then(receiverAsks).then(senderGives(Opens)).then(consumerAsks(0)).then(consumerAsks(0))
    .then(senderGives(Fails))
    .expect(state.receiver == GotKeyFailure and state.substreams[0].consumer == SawKeyFailure and invariant)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream-tests/src/test/scala/org/apache/pekko/stream/scaladsl/FlowGroupBySpec.scala:281-323
  run keyFailureDropsTheElementTest = start(GroupBy, Resume)
    .then(receiverAsks).then(senderGives(Opens)).then(consumerAsks(0)).then(consumerAsks(0))
    .then(senderGives(Fails)).expect(state.stage.asked and invariant)
    .then(senderGives(For({ index: 0 }))).expect(state.substreams[0].got == [1, 3] and invariant)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream-tests/src/test/scala/org/apache/pekko/stream/scaladsl/FlowGroupBySpec.scala:338-356
  run oneKeyTooManyEndsTheStreamTest = start(GroupBy, Stop)
    .then(receiverAsks).then(senderGives(Opens)).then(receiverAsks).then(senderGives(Opens))
    .then(receiverAsks).then(consumerAsks(0)).then(senderGives(Opens))
    .expect(state.receiver == GotTooMany and state.substreams[0].consumer == SawTooMany and invariant)
    .then(consumerAsks(1)).expect(state.substreams[1].consumer == SawTooMany and invariant)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream-tests/src/test/scala/org/apache/pekko/stream/scaladsl/FlowGroupBySpec.scala:358-371
  run oneKeyTooManyIsDroppedTest = start(GroupBy, Resume)
    .then(receiverAsks).then(senderGives(Opens)).then(receiverAsks).then(senderGives(Opens))
    .then(receiverAsks).then(senderGives(Opens))
    .expect(state.stage.asked and state.receiver == Receiving and state.substreams.length() == 2 and invariant)

  // The keys of closed substreams count, and their elements are dropped.
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream-tests/src/test/scala/org/apache/pekko/stream/scaladsl/FlowGroupBySpec.scala:710-729
  run closedKeysCountAgainstTheBudgetTest = start(GroupBy, Stop)
    .then(receiverAsks).then(senderGives(Opens)).then(consumerCancels(0))
    .then(senderGives(For({ index: 0 }))).expect(state.stage.asked and state.receiver == Receiving and invariant)
    .then(receiverAsks).then(senderGives(Opens)).then(consumerCancels(1))
    .then(senderGives(Opens)).expect(state.receiver == GotTooMany and invariant)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream-tests/src/test/scala/org/apache/pekko/stream/scaladsl/FlowGroupBySpec.scala:498-524
  run closedKeyComesBackTest = start(GroupByRecreating, Stop)
    .then(receiverAsks).then(senderGives(Opens)).then(consumerAsks(0)).then(consumerCancels(0))
    .then(receiverAsks).then(senderGives(Opens)).then(consumerAsks(1))
    .expect(state.substreams[1].got == [2] and state.stage.usedUp == 0 and invariant)

  // Without demand of the receiver the substream waits, and nobody asks the sender.
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream-tests/src/test/scala/org/apache/pekko/stream/scaladsl/FlowGroupBySpec.scala:414-443
  run newSubstreamWaitsForTheReceiverTest = start(GroupBy, Stop)
    .then(receiverAsks).then(senderGives(Opens)).then(consumerAsks(0)).then(consumerAsks(0))
    .then(senderGives(Opens)).expect(state.substreams.length() == 1 and not(state.stage.asked) and invariant)
    .then(timePasses).then(receiverAsks).expect(state.substreams.length() == 2 and invariant)
    .then(limitRunsOut(1)).then(consumerAsks(1)).expect(state.substreams[1].got == [2] and invariant)

  // Two consumers wait, and the sender is asked once.
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream-tests/src/test/scala/org/apache/pekko/stream/scaladsl/FlowGroupBySpec.scala:445-496
  run twoConsumersAskTheSenderOnceTest = start(GroupBy, Stop)
    .then(receiverAsks).then(senderGives(Opens)).then(receiverAsks).then(senderGives(Opens))
    .then(consumerAsks(0)).then(consumerAsks(1)).then(consumerAsks(0)).then(consumerAsks(1))
    .expect(state.stage.asked and invariant)
    .then(senderGives(For({ index: 1 })))
    .expect(state.substreams[1].got == [2, 3] and not(state.stage.asked) and invariant)
    .then(consumerAsks(1)).expect(state.stage.asked and invariant)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream-tests/src/test/scala/org/apache/pekko/stream/scaladsl/FlowGroupBySpec.scala:526-564
  run lastConsumerEndsTheStreamBehindTheReceiverTest = start(GroupBy, Stop)
    .then(receiverAsks).then(senderGives(Opens)).then(receiverAsks).then(senderGives(Opens))
    .then(receiverCancels).expect(state.sender == Sending and invariant)
    .then(consumerCancels(0)).expect(state.sender == Sending and invariant)
    .then(consumerCancels(1)).expect(state.sender == Cancelled and invariant)

  // A key that comes when the receiver is gone waits for good, and ends with the last other substream.
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/impl/fusing/StreamOfStreams.scala:430-436
  run newKeyBehindTheReceiverWaitsForGoodTest = start(GroupBy, Stop)
    .then(receiverAsks).then(senderGives(Opens)).then(consumerAsks(0)).then(consumerAsks(0)).then(receiverCancels)
    .then(senderGives(Opens)).expect(state.sender == Sending and not(state.stage.asked) and invariant)
    .then(consumerCancels(0)).expect(state.sender == Cancelled and invariant)

  // The first element stays when the sender completes, and the substream ends behind it.
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream-tests/src/test/scala/org/apache/pekko/stream/scaladsl/FlowGroupBySpec.scala:373-384
  run firstElementOutlivesTheSenderTest = start(GroupBy, Stop)
    .then(receiverAsks).then(senderGives(Opens)).then(receiverAsks).then(senderGives(Opens)).then(senderCompletes)
    .expect(state.receiver == Receiving and invariant)
    .then(consumerAsks(1))
    .expect(state.substreams[1].consumer == SawCompletion and state.receiver == Receiving and invariant)
    .then(consumerAsks(0)).expect(state.substreams[0].got == [1] and state.receiver == GotCompletion and invariant)

  // Behind both ends of the stream the first element that is taken ends it, and another one is lost.
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/impl/fusing/StreamOfStreams.scala:544-552
  run firstElementEndsAnAbandonedStreamTest = start(GroupBy, Stop)
    .then(receiverAsks).then(senderGives(Opens)).then(receiverAsks).then(senderGives(Opens))
    .then(receiverCancels).then(senderCompletes).expect(state.stage.stream == Running and invariant)
    .then(consumerAsks(0))
    .expect(state.stage.stream == Completed and state.substreams[1].fate == SawCompletion and invariant)
    .then(consumerAsks(1))
    .expect(state.substreams[1].got == [] and state.substreams[1].consumer == SawCompletion and invariant)

  // A substream that had to wait for the receiver keeps that stream.
  // Also `StreamOfStreams.scala:549-551`.
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/impl/fusing/StreamOfStreams.scala:505-507
  run delayedSubstreamKeepsAnAbandonedStreamTest = start(GroupByRecreating, Stop)
    .then(receiverAsks).then(senderGives(Opens)).then(consumerCancels(0))
    .then(senderGives(Opens)).then(receiverAsks).then(receiverAsks).then(senderGives(Opens))
    .then(receiverCancels).then(senderCompletes)
    .then(consumerAsks(2)).expect(state.stage.stream == Running and state.substreams[2].got == [3] and invariant)
    .then(consumerAsks(1)).expect(state.stage.stream == Completed and state.substreams[1].got == [2] and invariant)

  // The first ask ends the limit, and time does no harm afterwards.
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/impl/fusing/StreamOfStreams.scala:544-545
  run usedSubstreamHasNoLimitTest = start(GroupBy, Stop)
    .then(receiverAsks).then(senderGives(Opens)).then(consumerAsks(0)).then(timePasses).then(consumerAsks(0))
    .then(senderGives(For({ index: 0 }))).expect(state.substreams[0].got == [1, 2] and invariant)

  // Each substream has a limit of its own.
  // Also `StreamOfStreams.scala:511-520`.
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/impl/fusing/StreamOfStreams.scala:447-449
  run limitsAreIndependentTest = start(GroupBy, Stop)
    .then(receiverAsks).then(senderGives(Opens)).then(receiverAsks).then(senderGives(Opens))
    .then(consumerAsks(0)).then(limitRunsOut(1)).then(timePasses).then(consumerAsks(0))
    .then(senderGives(For({ index: 1 }))).expect(state.stage.asked and state.substreams[1].due == [2] and invariant)
    .then(senderGives(For({ index: 0 }))).expect(state.substreams[0].got == [1, 4] and invariant)

  // The consumer that comes late gets both elements. Until then the sender rests.
  // Also `StreamOfStreams.scala:544-556`.
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/impl/fusing/StreamOfStreams.scala:511-520
  run lateConsumerGetsWhatWaitedTest = start(GroupBy, Stop)
    .then(receiverAsks).then(senderGives(Opens)).then(receiverAsks).then(senderGives(For({ index: 0 })))
    .then(limitRunsOut(0)).expect(not(state.stage.asked) and invariant)
    .then(consumerAsks(0)).then(consumerAsks(0)).expect(state.substreams[0].got == [1, 2] and invariant)
    .then(consumerAsks(0)).expect(state.stage.asked and invariant)
    .then(senderGives(For({ index: 0 }))).expect(state.substreams[0].got == [1, 2] and state.stage.asked and invariant)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/impl/fusing/StreamOfStreams.scala:560-566
  run lateConsumerCancelsTest = start(GroupBy, Stop)
    .then(receiverAsks).then(senderGives(Opens)).then(receiverAsks).then(senderGives(For({ index: 0 })))
    .then(limitRunsOut(0)).then(consumerCancels(0)).expect(state.stage.asked and state.stage.usedUp == 1 and invariant)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/impl/fusing/StreamOfStreams.scala:452-454
  run demandForALateSubstreamFailsTest = start(GroupBy, Stop)
    .then(receiverAsks).then(senderGives(Opens)).then(receiverAsks).then(senderGives(Opens))
    .then(consumerAsks(0)).then(consumerAsks(0)).then(senderGives(For({ index: 1 }))).then(limitRunsOut(1))
    .then(receiverAsks)
    .expect(state.receiver == GotLateFailure and state.substreams[0].consumer == SawLateFailure and invariant)

  // The stage counts on a late substream no more, but its failure still reaches the consumer.
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/stage/GraphStage.scala:957-1000
  run senderFailureReachesALateConsumerTest = start(GroupBy, Stop)
    .then(receiverAsks).then(senderGives(Opens)).then(limitRunsOut(0)).then(consumerAsks(0)).then(senderFails)
    .expect(state.substreams[0].got == [1] and state.substreams[0].consumer == SawSenderFailure and invariant)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/impl/fusing/StreamOfStreams.scala:511-520
  run unusedSubstreamDoesNotKeepAFinishedStreamTest = start(GroupBy, Stop)
    .then(receiverAsks).then(senderGives(Opens)).then(senderCompletes).expect(state.receiver == Receiving and invariant)
    .then(limitRunsOut(0)).expect(state.receiver == GotCompletion and invariant)
    .then(consumerAsks(0)).expect(state.substreams[0].consumer == SawCompletion and invariant)

  // The limit does not end a stream that nobody listens to. The sender does.
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/impl/fusing/StreamOfStreams.scala:511-520
  run limitLeavesAnAbandonedStreamTest = start(GroupBy, Stop)
    .then(receiverAsks).then(senderGives(Opens)).then(receiverCancels).then(limitRunsOut(0))
    .expect(state.sender == Sending and invariant)
    .then(senderCompletes).expect(state.stage.stream == Completed and invariant)

  // A late substream whose first element was not taken delays the completion while another one is there.
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/impl/fusing/StreamOfStreams.scala:423-428
  run lateFirstElementDelaysTheCompletionTest = start(GroupBy, Stop)
    .then(receiverAsks).then(senderGives(Opens)).then(consumerAsks(0)).then(receiverAsks).then(senderGives(Opens))
    .then(limitRunsOut(1)).then(senderCompletes).expect(state.receiver == Receiving and invariant)
    .then(consumerAsks(1)).expect(state.substreams[1].got == [2] and state.receiver == GotCompletion and invariant)

  // With recreation the limit of a cancelled substream runs on, and strikes the next one of its key while
  // that one waits for the receiver.
  // Also `StreamOfStreams.scala:511-520`.
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/impl/fusing/StreamOfStreams.scala:529-535
  run oldLimitStrikesTheNextSubstreamTest = start(GroupByRecreating, Stop)
    .then(receiverAsks).then(senderGives(Opens)).then(consumerCancels(0)).then(senderGives(Opens))
    .then(limitRunsOut(0)).expect(state.stage.first.late and invariant)
    .then(receiverAsks).then(senderCompletes).expect(state.receiver == GotCompletion and invariant)

  // The handover starts the limit of the key anew.
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/impl/fusing/StreamOfStreams.scala:447-449
  run newSubstreamRestartsTheLimitTest = start(GroupByRecreating, Stop)
    .then(receiverAsks).then(senderGives(Opens)).then(consumerCancels(0)).then(receiverAsks).then(senderGives(Opens))
    .then(senderCompletes).then(limitRunsOut(1)).expect(state.receiver == GotCompletion and invariant)

  // The source fails, the sender rests, and the completion of the sender does not end the stream.
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream-tests/src/test/scala/org/apache/pekko/stream/scaladsl/FlowSplitWhenSpec.scala:314-327
  run unusedSplitTimesOutTest = start(SplitWhen, Stop)
    .then(receiverAsks).then(senderGives(Opens)).then(limitRunsOut(0)).then(timePasses)
    .expect(not(state.stage.asked) and invariant)
    .then(senderCompletes).expect(state.receiver == Receiving and invariant)
    .then(consumerAsks(0)).expect(state.substreams[0].consumer == SawTimeout and invariant)
    .then(receiverCancels).expect(state.stage.stream == Running and invariant)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream-tests/src/test/scala/org/apache/pekko/stream/scaladsl/FlowSplitAfterSpec.scala:299-313
  run senderFailureEndsATimedOutSplitTest = start(SplitAfter, Resume)
    .then(receiverAsks).then(senderGives(Opens)).then(limitRunsOut(0)).then(senderFails)
    .expect(state.receiver == GotSenderFailure and invariant)
    .then(consumerAsks(0)).expect(state.substreams[0].consumer == SawTimeout and invariant)

  // `splitWhen` puts the element that splits into the next substream, which has a limit of its own.
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream-tests/src/test/scala/org/apache/pekko/stream/scaladsl/FlowSplitWhenSpec.scala:83-108
  run splitWhenOpensTheNextSubstreamTest = start(SplitWhen, Stop)
    .then(receiverAsks).then(senderGives(Opens)).then(consumerAsks(0)).then(consumerAsks(0)).then(timePasses)
    .then(receiverAsks).then(senderGives(Separates))
    .expect(state.substreams[0].consumer == SawCompletion and state.substreams.length() == 2 and invariant)
    .then(limitRunsOut(1)).then(consumerAsks(1)).expect(state.substreams[1].consumer == SawTimeout and invariant)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream-tests/src/test/scala/org/apache/pekko/stream/scaladsl/FlowSplitAfterSpec.scala:90-113
  run splitAfterKeepsTheElementTest = start(SplitAfter, Resume)
    .then(receiverAsks).then(senderGives(Opens)).then(consumerAsks(0)).then(consumerAsks(0))
    .then(senderGives(Fails)).then(senderGives(For({ index: 0 }))).then(consumerAsks(0)).then(senderGives(Separates))
    .expect(state.substreams[0].got == [1, 3, 4] and state.stage.asked and invariant)
    .then(receiverAsks).then(senderGives(Opens)).then(consumerAsks(1)).then(senderCompletes)
    .expect(state.substreams[1].got == [5] and state.receiver == GotCompletion and invariant)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream-tests/src/test/scala/org/apache/pekko/stream/scaladsl/FlowSplitWhenSpec.scala:389-398
  run cancelledSplitEndsTheStreamTest = start(SplitWhen, Stop)
    .then(receiverAsks).then(senderGives(Opens)).then(consumerCancels(0))
    .expect(state.sender == Cancelled and state.receiver == GotCompletion and invariant)
}
