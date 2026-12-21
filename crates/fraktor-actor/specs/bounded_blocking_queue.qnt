// SPDX-License-Identifier: Apache-2.0
// spec-kind: interface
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


// bounded_blocking_queue: the waits of Pekko v2.0.0's BoundedBlockingQueue on
// its two conditions, notFull and notEmpty:
//   - actor/src/main/scala/org/apache/pekko/util/BoundedBlockingQueue.scala
//       (:50-66 put, :68-84 take, :86-97 offer, :99-113 offer with timeout,
//        :115-130 poll with timeout, :132-142 poll, :144-153 remove,
//        :162-168 clear, :183-187 peek, :189-212 drainTo)
//   - actor-tests/src/test/scala/org/apache/pekko/util/BoundedBlockingQueueSpec.scala
//       (:124 and :201 a waiter wakes when the queue changes, :144 and :220
//        a woken waiter checks the size again, :275-366 offer with timeout,
//        :395-465 poll with timeout, :467-491 remove, :521-534 peek,
//        :536-574 drainTo)
//
// A state is taken where no caller is between two of its steps: every caller
// either has returned or waits on a condition. A signal moves the waiter that
// enrolled first from `parked*` to `woken*`; the step `wakePutter` or
// `wakeTaker` lets it check the queue again, as `putElement()` and
// `takeElement()` do after `await()`. Only one caller is woken at a time
// (`clear` with at most one parked putter), so the order in which woken
// callers take the queue does not depend on the scheduler.
//
// Design memo: docs/design/issue-1385-bounded-blocking-queue-and-priority-mailboxes.md.
module bounded_blocking_queue {
  pure val Capacity: int = 2
  pure val MaxValues: int = 6
  pure val MaxTakers: int = 4

  type Queue = {
    queue: List[int],
    parkedPutters: List[int],
    wokenPutters: List[int],
    parkedTakers: List[int],
    wokenTakers: List[int],
    timedPutter: int,
    timedTaker: int,
    received: int -> int,
  }

  // The elements, head first.
  var queue: List[int]
  // The putters waiting on notFull, each by the value it puts, in the order
  // they enrolled.
  var parkedPutters: List[int]
  // The putters a signal woke, which have not checked the queue again.
  var wokenPutters: List[int]
  // The takers waiting on notEmpty, each by its number, in enrolment order.
  var parkedTakers: List[int]
  var wokenTakers: List[int]
  // The active timed putter/taker enrolled on a condition (-1 when none).
  var timedPutter: int
  var timedTaker: int
  // The value each taker that returned received.
  var received: int -> int
  // What the last `poll` or timed `poll` returned; -1 for an empty queue (null).
  var lastPolled: int
  // Whether the last `offer` or timed `offer` was accepted.
  var lastOfferAccepted: bool
  // Whether the last `remove` found and removed an element.
  var lastRemoved: bool
  // What the last `peek` returned; -1 for an empty queue (null).
  var lastPeeked: int
  // Elements moved by the last `drainTo`, head first.
  var lastDrained: List[int]
  // Integer action codes for `lastAction` to avoid symbolic string equality
  // across 8-10 Apalache BMC steps (`lastAction` is internal to the spec).
  pure val ACT_OTHER: int = 0
  pure val ACT_LATE_RETRY: int = 1
  pure val ACT_PANICKING_REMOVE: int = 2
  pure val ACT_PEEK: int = 3
  pure val ACT_DRAIN_TO: int = 4
  pure val ACT_REMOVE_ELEMENT: int = 5
  pure val ACT_REMOVE_MISSING: int = 6

  var nextValue: int
  var nextTaker: int
  var lastAction: int
  // The elements before the last step (ghost, for the invariants of a step).
  var preQueue: List[int]

  // --- The defects the negative controls take, each named once ---

  // take does not signal notFull.
  pure def dropsNotFullSignal(bug: str): bool = bug == "signal_dropped"
  // poll does not signal notFull.
  pure def pollDropsNotFullSignal(bug: str): bool = bug == "poll_no_signal" or dropsNotFullSignal(bug)
  // put does not signal notEmpty.
  pure def dropsNotEmptySignal(bug: str): bool = bug == "put_no_signal"
  // A woken putter offers without checking the size again.
  pure def skipsRecheck(bug: str): bool = bug == "no_recheck"
  // A sender whose push time-out is up gives up although the queue has room.
  pure def givesUpAtDeadline(bug: str): bool = bug == "gives_up_at_deadline"
  // A removal whose equality panics drops the elements.
  pure def panicEmpties(bug: str): bool = bug == "panic_empties"
  // Timed offer inserts without signalling notEmpty.
  pure def offerTimeoutDropsNotEmptySignal(bug: str): bool = bug == "offer_timeout_no_signal"
  // Timed poll takes without signalling notFull.
  pure def pollTimeoutDropsNotFullSignal(bug: str): bool = bug == "poll_timeout_no_signal"
  // remove(e) removes an element without signalling notFull.
  pure def removeDropsNotFullSignal(bug: str): bool = bug == "remove_no_signal"
  // peek() removes the head element from the queue.
  pure def peekRemovesHead(bug: str): bool = bug == "peek_removes"
  // drainTo removes elements without signalling notFull.
  pure def drainDropsNotFullSignal(bug: str): bool = bug == "drain_no_signal"

  val current: Queue = {
    queue: queue,
    parkedPutters: parkedPutters,
    wokenPutters: wokenPutters,
    parkedTakers: parkedTakers,
    wokenTakers: wokenTakers,
    timedPutter: timedPutter,
    timedTaker: timedTaker,
    received: received,
  }

  val quiescent: bool = wokenPutters.length() == 0 and wokenTakers.length() == 0

  // Fixed-capacity list helpers so Apalache keeps constant SMT sequence bounds
  // across 8-10 BMC steps instead of growing symbolic list arenas per step.
  pure def pushQ(xs: List[int], v: int): List[int] =
    if (xs.length() == 0) [v]
    else if (xs.length() == 1) [xs[0], v]
    else [xs[0], xs[1], v]

  pure def popQ(xs: List[int]): List[int] =
    if (xs.length() <= 1) List() else [xs[1]]

  pure def pushWoken(xs: List[int], v: int): List[int] =
    if (xs.length() == 0) [v] else [xs[0], v]

  pure def popWoken(xs: List[int]): List[int] =
    if (xs.length() <= 1) List() else [xs[1]]

  pure def pushParked(xs: List[int], v: int): List[int] =
    if (xs.length() == 0) [v]
    else if (xs.length() == 1) [xs[0], v]
    else if (xs.length() == 2) [xs[0], xs[1], v]
    else [xs[0], xs[1], xs[2], v]

  pure def popParked(xs: List[int]): List[int] =
    if (xs.length() <= 1) List()
    else if (xs.length() == 2) [xs[1]]
    else if (xs.length() == 3) [xs[1], xs[2]]
    else [xs[1], xs[2], xs[3]]

  // Java's `Condition.signal`: the waiter that enrolled first wakes.
  pure def signalNotFull(s: Queue): Queue =
    if (s.parkedPutters.length() == 0) s
    else { ...s, parkedPutters: popParked(s.parkedPutters), wokenPutters: pushWoken(s.wokenPutters, s.parkedPutters[0]) }

  pure def signalNotEmpty(s: Queue): Queue =
    if (s.parkedTakers.length() == 0) s
    else { ...s, parkedTakers: popParked(s.parkedTakers), wokenTakers: pushWoken(s.wokenTakers, s.parkedTakers[0]) }

  // Java's `Condition.signalAll` (called with at most one parked putter).
  pure def signalAllNotFull(s: Queue): Queue =
    if (s.parkedPutters.length() == 0) s
    else { ...s, parkedPutters: List(), wokenPutters: pushWoken(s.wokenPutters, s.parkedPutters[0]) }

  // An element goes in and notEmpty is signalled (put, offer, a woken put).
  pure def insert(s: Queue, value: int, bug: str): Queue = {
    val inserted = { ...s, queue: pushQ(s.queue, value) }
    if (dropsNotEmptySignal(bug) or offerTimeoutDropsNotEmptySignal(bug)) inserted else signalNotEmpty(inserted)
  }

  // The head goes to `taker` and notFull is signalled (take, timed poll, a woken take).
  pure def takeHead(s: Queue, taker: int, bug: str): Queue = {
    val taken = { ...s, queue: popQ(s.queue), received: s.received.put(taker, s.queue[0]) }
    if (dropsNotFullSignal(bug) or pollTimeoutDropsNotFullSignal(bug)) taken else signalNotFull(taken)
  }

  action becomeWith(
    s: Queue,
    name: int,
    polled: int,
    accepted: bool,
    removed: bool,
    peeked: int,
    drained: List[int],
    values: int,
    takers: int
  ): bool = all {
    queue' = s.queue,
    parkedPutters' = s.parkedPutters,
    wokenPutters' = s.wokenPutters,
    parkedTakers' = s.parkedTakers,
    wokenTakers' = s.wokenTakers,
    timedPutter' = s.timedPutter,
    timedTaker' = s.timedTaker,
    received' = s.received,
    lastPolled' = polled,
    lastOfferAccepted' = accepted,
    lastRemoved' = removed,
    lastPeeked' = peeked,
    lastDrained' = drained,
    nextValue' = values,
    nextTaker' = takers,
    lastAction' = name,
    preQueue' = queue,
  }

  action become(s: Queue, name: int, polled: int, accepted: bool, values: int, takers: int): bool =
    becomeWith(s, name, polled, accepted, lastRemoved, lastPeeked, lastDrained, values, takers)

  action init: bool = all {
    queue' = List(),
    parkedPutters' = List(),
    wokenPutters' = List(),
    parkedTakers' = List(),
    wokenTakers' = List(),
    timedPutter' = -1,
    timedTaker' = -1,
    received' = Map(),
    lastPolled' = -1,
    lastOfferAccepted' = false,
    lastRemoved' = false,
    lastPeeked' = -1,
    lastDrained' = List(),
    nextValue' = 0,
    nextTaker' = 0,
    lastAction' = ACT_OTHER,
    preQueue' = List(),
  }

  // put(e) (:50-66): inserts when the size is below the capacity, else
  // waits on notFull.
  action putWith(bug: str): bool = all {
    quiescent,
    nextValue < MaxValues,
    val after =
      if (queue.length() < Capacity) insert(current, nextValue, bug)
      else { ...current, parkedPutters: pushParked(parkedPutters, nextValue) }
    become(after, ACT_OTHER, lastPolled, lastOfferAccepted, nextValue + 1, nextTaker),
  }

  // take() (:68-84): takes the head when the queue is not empty, else waits
  // on notEmpty.
  action takeWith(bug: str): bool = all {
    quiescent,
    nextTaker < MaxTakers,
    val after =
      if (queue.length() > 0) takeHead(current, nextTaker, bug)
      else { ...current, parkedTakers: pushParked(parkedTakers, nextTaker) }
    become(after, ACT_OTHER, lastPolled, lastOfferAccepted, nextValue, nextTaker + 1),
  }

  // offer(e) (:86-97): inserts when there is room, else refuses at once.
  action offer: bool = all {
    quiescent,
    nextValue < MaxValues,
    val accepted = queue.length() < Capacity
    val after = if (accepted) insert(current, nextValue, "none") else current
    become(after, ACT_OTHER, lastPolled, accepted, nextValue + 1, nextTaker),
  }

  // poll() (:132-142): takes the head, or answers null at once.
  action pollWith(bug: str): bool = all {
    quiescent,
    val hasItem = queue.length() > 0
    val taken = if (hasItem) { ...current, queue: popQ(queue) } else current
    val after = if (hasItem and not(pollDropsNotFullSignal(bug))) signalNotFull(taken) else taken
    val polled = if (hasItem) queue[0] else -1
    become(after, ACT_OTHER, polled, lastOfferAccepted, nextValue, nextTaker),
  }

  // clear() (:162-168): empties the queue and signals every putter. Taken
  // only with at most one parked putter, so that one caller is woken.
  action clear: bool = all {
    quiescent,
    parkedPutters.length() <= 1,
    become(signalAllNotFull({ ...current, queue: List() }), ACT_OTHER, lastPolled, lastOfferAccepted, nextValue, nextTaker),
  }

  // A signal from outside the queue, as the Spec's `notFull.signal()` and
  // `notEmpty.signal()` (:144, :220, :341).
  action signalNotFullFromOutside: bool = all {
    quiescent,
    become(signalNotFull(current), ACT_OTHER, lastPolled, lastOfferAccepted, nextValue, nextTaker),
  }

  action signalNotEmptyFromOutside: bool = all {
    quiescent,
    become(signalNotEmpty(current), ACT_OTHER, lastPolled, lastOfferAccepted, nextValue, nextTaker),
  }

  // The woken putter checks the size again (`putElement()` / `offerElement()`
  // after `notFull.await*()`): it inserts when there is room and waits again,
  // enrolling anew, when there is none.
  action wakePutterWith(bug: str): bool = all {
    wokenPutters.length() > 0,
    val value = wokenPutters[0]
    val isTimed = value == timedPutter
    val rest = { ...current, wokenPutters: popWoken(wokenPutters) }
    val canInsert = queue.length() < Capacity or skipsRecheck(bug)
    val after =
      if (canInsert) insert({ ...rest, timedPutter: if (isTimed) -1 else timedPutter }, value, bug)
      else { ...rest, parkedPutters: pushParked(parkedPutters, value) }
    val accepted = if (canInsert and isTimed) true else lastOfferAccepted
    become(after, ACT_OTHER, lastPolled, accepted, nextValue, nextTaker),
  }

  // The woken taker checks the queue again (`takeElement()` / `pollElement()`
  // after `notEmpty.await*()`).
  action wakeTakerWith(bug: str): bool = all {
    wokenTakers.length() > 0,
    val taker = wokenTakers[0]
    val isTimed = taker == timedTaker
    val rest = { ...current, wokenTakers: popWoken(wokenTakers) }
    val hasItem = queue.length() > 0
    val after =
      if (hasItem) takeHead({ ...rest, timedTaker: if (isTimed) -1 else timedTaker }, taker, bug)
      else { ...rest, parkedTakers: pushParked(parkedTakers, taker) }
    val polled = if (hasItem and isTimed) queue[0] else lastPolled
    become(after, ACT_OTHER, polled, lastOfferAccepted, nextValue, nextTaker),
  }

  // offer(e, timeout, unit) (:99-113) with positive timeout: inserts when the
  // size is below the capacity, else waits on notFull.
  action offerTimeoutWith(bug: str): bool = all {
    quiescent,
    nextValue < MaxValues,
    timedPutter == -1,
    val hasRoom = queue.length() < Capacity
    val after =
      if (hasRoom) insert(current, nextValue, bug)
      else {
        ...current,
        parkedPutters: pushParked(parkedPutters, nextValue),
        timedPutter: nextValue,
      }
    val accepted = if (hasRoom) true else lastOfferAccepted
    become(after, ACT_OTHER, lastPolled, accepted, nextValue + 1, nextTaker),
  }

  // Direct membership and order-preserving removal for bounded waiter lists (len <= 4),
  // avoiding symbolic foldl+append chains in Apalache.
  pure def containsItem(xs: List[int], target: int): bool =
    (xs.length() >= 1 and xs[0] == target)
      or (xs.length() >= 2 and xs[1] == target)
      or (xs.length() >= 3 and xs[2] == target)
      or (xs.length() >= 4 and xs[3] == target)

  pure def removeItem(xs: List[int], target: int): List[int] =
    if (xs.length() == 0) List()
    else if (xs.length() == 1) (if (xs[0] == target) List() else [xs[0]])
    else if (xs.length() == 2) (
      if (xs[0] == target) [xs[1]]
      else if (xs[1] == target) [xs[0]]
      else [xs[0], xs[1]]
    ) else if (xs.length() == 3) (
      if (xs[0] == target) [xs[1], xs[2]]
      else if (xs[1] == target) [xs[0], xs[2]]
      else if (xs[2] == target) [xs[0], xs[1]]
      else [xs[0], xs[1], xs[2]]
    ) else (
      if (xs[0] == target) [xs[1], xs[2], xs[3]]
      else if (xs[1] == target) [xs[0], xs[2], xs[3]]
      else if (xs[2] == target) [xs[0], xs[1], xs[3]]
      else if (xs[3] == target) [xs[0], xs[1], xs[2]]
      else [xs[0], xs[1], xs[2], xs[3]]
    )

  // A parked timed offer reaches its deadline (:103-110): checks the size
  // before giving up, and leaves parkedPutters returning false when full,
  // removing only itself while keeping other waiters in enrolment order.
  action offerTimeoutExpires: bool = all {
    quiescent,
    queue.length() == Capacity,
    timedPutter != -1,
    containsItem(parkedPutters, timedPutter),
    val rest = {
      ...current,
      parkedPutters: removeItem(parkedPutters, timedPutter),
      timedPutter: -1,
    }
    become(rest, ACT_OTHER, lastPolled, false, nextValue, nextTaker),
  }

  // poll(timeout, unit) (:115-130) with positive timeout: takes the head when
  // non-empty, else waits on notEmpty.
  action pollTimeoutWith(bug: str): bool = all {
    quiescent,
    nextTaker < MaxTakers,
    timedTaker == -1,
    val hasItem = queue.length() > 0
    val after =
      if (hasItem) takeHead(current, nextTaker, bug)
      else {
        ...current,
        parkedTakers: pushParked(parkedTakers, nextTaker),
        timedTaker: nextTaker,
      }
    val polled = if (hasItem) queue[0] else lastPolled
    become(after, ACT_OTHER, polled, lastOfferAccepted, nextValue, nextTaker + 1),
  }

  // A parked timed poll reaches its deadline (:118-127): polls the backing
  // queue before giving up, and leaves parkedTakers returning null when empty,
  // removing only itself while keeping other waiters in enrolment order.
  action pollTimeoutExpires: bool = all {
    quiescent,
    queue.length() == 0,
    timedTaker != -1,
    containsItem(parkedTakers, timedTaker),
    val rest = {
      ...current,
      parkedTakers: removeItem(parkedTakers, timedTaker),
      timedTaker: -1,
    }
    become(rest, ACT_OTHER, -1, lastOfferAccepted, nextValue, nextTaker),
  }

  // Removes the tail of a queue of size <= Capacity without `slice`.
  pure def dropLast(xs: List[int]): List[int] =
    if (xs.length() <= 1) List() else List(xs.head())

  // remove(e) (:144-153): removes the target (here the tail when present) and
  // signals notFull when an element was removed.
  action removePresentWith(bug: str): bool = all {
    quiescent,
    val hasItem = queue.length() > 0
    val trimmed = if (hasItem) { ...current, queue: dropLast(queue) } else current
    val after = if (hasItem and not(removeDropsNotFullSignal(bug))) signalNotFull(trimmed) else trimmed
    becomeWith(after, ACT_REMOVE_ELEMENT, lastPolled, lastOfferAccepted, hasItem, lastPeeked, lastDrained, nextValue, nextTaker),
  }

  // remove(e) (:144-153) for an absent element: returns false, keeps the queue
  // unchanged, and does not signal notFull.
  action removeMissing: bool = all {
    quiescent,
    becomeWith(current, ACT_REMOVE_MISSING, lastPolled, lastOfferAccepted, false, lastPeeked, lastDrained, nextValue, nextTaker),
  }

  // peek() (:183-187): returns the head (or -1 when empty) without removing it.
  action peekWith(bug: str): bool = all {
    quiescent,
    val hasItem = queue.length() > 0
    val peeked = if (hasItem) queue.head() else -1
    val after = if (hasItem and peekRemovesHead(bug)) { ...current, queue: queue.tail() } else current
    becomeWith(after, ACT_PEEK, lastPolled, lastOfferAccepted, lastRemoved, peeked, lastDrained, nextValue, nextTaker),
  }

  // Prefix / suffix split for `drainTo` on a queue of size <= Capacity without `slice`.
  pure def drainedPrefix(xs: List[int], count: int): List[int] =
    if (count <= 0) List()
    else if (count == 1) List(xs.head())
    else xs

  pure def drainedRest(xs: List[int], count: int): List[int] =
    if (count <= 0) xs
    else if (count == 1) popQ(xs)
    else List()

  // drainTo(c, maxElements) (:189-212): moves at most `maxElements` head
  // elements in FIFO order and signals all parked putters when any moved.
  action drainToWith(maxElements: int, bug: str): bool = all {
    quiescent,
    parkedPutters.length() <= 1,
    val count =
      if (maxElements <= 0 or queue.length() == 0) 0
      else if (maxElements < queue.length()) maxElements
      else queue.length()
    val drained = drainedPrefix(queue, count)
    val rest = { ...current, queue: drainedRest(queue, count) }
    val after = if (count > 0 and not(drainDropsNotFullSignal(bug))) signalAllNotFull(rest) else rest
    becomeWith(after, ACT_DRAIN_TO, lastPolled, lastOfferAccepted, lastRemoved, lastPeeked, drained, nextValue, nextTaker),
  }

  action putElement: bool = putWith("none")
  action takeElement: bool = takeWith("none")
  action pollElement: bool = pollWith("none")
  action wakePutter: bool = wakePutterWith("none")
  action wakeTaker: bool = wakeTakerWith("none")
  action offerTimeout: bool = offerTimeoutWith("none")
  action pollTimeout: bool = pollTimeoutWith("none")
  action removeElement: bool = removePresentWith("none")
  action peekElement: bool = peekWith("none")
  action drainAll: bool = drainToWith(Capacity, "none")
  action drainOne: bool = drainToWith(1, "none")
  action drainZero: bool = drainToWith(0, "none")

  // A sender of a mailbox whose offer was refused and whose push time-out is
  // up offers once more (`offer(e, timeout, unit)` at :99-113 checks the
  // size before the time left): it takes room it finds, and gives up only on
  // a full queue.
  action lateRetryWith(bug: str): bool = all {
    quiescent,
    nextValue < MaxValues,
    val accepted = queue.length() < Capacity and not(givesUpAtDeadline(bug))
    val after = if (accepted) insert(current, nextValue, "none") else current
    become(after, ACT_LATE_RETRY, lastPolled, accepted, nextValue + 1, nextTaker),
  }

  // `remove(e)` (:144-153) whose element equality panics: the call unwinds,
  // and the queue keeps every element.
  action panickingRemoveWith(bug: str): bool = all {
    quiescent,
    queue.length() > 0,
    val after = if (panicEmpties(bug)) { ...current, queue: List() } else current
    become(after, ACT_PANICKING_REMOVE, lastPolled, lastOfferAccepted, nextValue, nextTaker),
  }

  action lateRetry: bool = lateRetryWith("none")
  action panickingRemove: bool = panickingRemoveWith("none")

  // Unified transitions for `step` so Apalache explores every operation
  // without multiplying the per-transition SMT invariant checks.
  action enqueueStep: bool = {
    // 0: put, 1: offerTimeout, 2: offer, 3: lateRetry
    nondet kind = 0.to(3).oneOf()
    all {
      quiescent,
      nextValue < MaxValues,
      kind != 1 or timedPutter == -1,
      val hasRoom = queue.length() < Capacity
      val parks = kind == 0 or kind == 1
      val after =
        if (hasRoom) insert(current, nextValue, "none")
        else if (parks) {
          ...current,
          parkedPutters: pushParked(parkedPutters, nextValue),
          timedPutter: if (kind == 1) nextValue else timedPutter,
        }
        else current
      val accepted =
        if (kind == 2 or kind == 3) hasRoom
        else if (kind == 1 and hasRoom) true
        else lastOfferAccepted
      val act = if (kind == 3) ACT_LATE_RETRY else ACT_OTHER
      become(after, act, lastPolled, accepted, nextValue + 1, nextTaker),
    }
  }

  action takeOrPollTimeoutStep: bool = {
    nondet timed = Set(false, true).oneOf()
    all {
      quiescent,
      nextTaker < MaxTakers,
      not(timed) or timedTaker == -1,
      val hasItem = queue.length() > 0
      val after =
        if (hasItem) takeHead(current, nextTaker, "none")
        else {
          ...current,
          parkedTakers: pushParked(parkedTakers, nextTaker),
          timedTaker: if (timed) nextTaker else timedTaker,
        }
      val polled = if (timed and hasItem) queue[0] else lastPolled
      become(after, ACT_OTHER, polled, lastOfferAccepted, nextValue, nextTaker + 1),
    }
  }

  // Combines poll, removeElement, clear, drainAll, and drainOne into one transition.
  action drainOrRemoveStep: bool = {
    // 0: poll, 1: removeElement, 2: clear, 3: drainAll, 4: drainOne
    nondet mode = 0.to(4).oneOf()
    all {
      quiescent,
      mode < 2 or parkedPutters.length() <= 1,
      val hasItem = queue.length() > 0
      val isOne = mode == 4 and queue.length() == 2
      val nextQueue =
        if (mode == 0) (if (hasItem) popQ(queue) else queue)
        else if (mode == 1) (if (hasItem) dropLast(queue) else queue)
        else if (isOne) popQ(queue)
        else List()
      val base = { ...current, queue: nextQueue }
      val after =
        if (mode < 2) (if (hasItem) signalNotFull(base) else base)
        else if (mode == 2 or hasItem) signalAllNotFull(base)
        else base
      val polled = if (mode == 0) (if (hasItem) queue[0] else -1) else lastPolled
      val removed = if (mode == 1) hasItem else lastRemoved
      val drained =
        if (mode == 3) queue
        else if (mode == 4) (if (isOne) [queue[0]] else queue)
        else lastDrained
      val act =
        if (mode == 1) ACT_REMOVE_ELEMENT
        else if (mode >= 3) ACT_DRAIN_TO
        else ACT_OTHER
      becomeWith(after, act, polled, lastOfferAccepted, removed, lastPeeked, drained, nextValue, nextTaker),
    }
  }

  // Combines read-only operations (removeMissing, panickingRemove, peek, drainZero)
  // and outside condition signals into one transition.
  action observeOrSignalStep: bool = {
    // 0: removeMissing, 1: panickingRemove, 2: peek, 3: drainZero,
    // 4: signalNotFullFromOutside, 5: signalNotEmptyFromOutside
    nondet mode = 0.to(5).oneOf()
    all {
      quiescent,
      mode != 1 or queue.length() > 0,
      val hasItem = queue.length() > 0
      val after =
        if (mode == 4) signalNotFull(current)
        else if (mode == 5) signalNotEmpty(current)
        else current
      val removed = if (mode == 0) false else lastRemoved
      val peeked = if (mode == 2) (if (hasItem) queue[0] else -1) else lastPeeked
      val drained = if (mode == 3) List() else lastDrained
      val act =
        if (mode == 0) ACT_REMOVE_MISSING
        else if (mode == 1) ACT_PANICKING_REMOVE
        else if (mode == 2) ACT_PEEK
        else if (mode == 3) ACT_DRAIN_TO
        else ACT_OTHER
      becomeWith(after, act, lastPolled, lastOfferAccepted, removed, peeked, drained, nextValue, nextTaker),
    }
  }

  action timeoutExpiresStep: bool = {
    nondet isOffer = Set(true, false).oneOf()
    val canOffer = queue.length() == Capacity and timedPutter != -1 and containsItem(parkedPutters, timedPutter)
    val canPoll = queue.length() == 0 and timedTaker != -1 and containsItem(parkedTakers, timedTaker)
    all {
      quiescent,
      if (isOffer) canOffer else canPoll,
      val rest =
        if (isOffer) { ...current, parkedPutters: removeItem(parkedPutters, timedPutter), timedPutter: -1 }
        else { ...current, parkedTakers: removeItem(parkedTakers, timedTaker), timedTaker: -1 }
      val polled = if (isOffer) lastPolled else -1
      val accepted = if (isOffer) false else lastOfferAccepted
      become(rest, ACT_OTHER, polled, accepted, nextValue, nextTaker),
    }
  }

  action step: bool = any {
    enqueueStep,
    takeOrPollTimeoutStep,
    drainOrRemoveStep,
    observeOrSignalStep,
    timeoutExpiresStep,
    wakePutter,
    wakeTaker,
  }

  // --- Invariants ---

  val bounded: bool = queue.length() <= Capacity

  // No waiter sleeps through a change it waits for: once every caller has
  // returned or waits, a parked putter sees a full queue and a parked taker
  // an empty one.
  val noLostWakeup: bool =
    quiescent implies (
      (parkedPutters.length() > 0 implies queue.length() == Capacity)
        and (parkedTakers.length() > 0 implies queue.length() == 0)
    )

  // A woken waiter is the only one running: at most one is woken at a time.
  val oneWokenAtATime: bool = wokenPutters.length() + wokenTakers.length() <= 1

  // A late retry takes room exactly when the queue had room before it.
  val lateRetryTakesRoom: bool =
    lastAction == ACT_LATE_RETRY implies (lastOfferAccepted == (preQueue.length() < Capacity))

  // A removal whose equality panics leaves the elements as they were.
  val panickingRemoveKeepsElements: bool =
    lastAction == ACT_PANICKING_REMOVE implies queue == preQueue

  // peek() never mutates the queue and returns its head (or -1 when empty).
  val peekPreservesQueue: bool =
    lastAction == ACT_PEEK implies (
      queue == preQueue and lastPeeked == (if (preQueue.length() > 0) preQueue[0] else -1)
    )

  // drainTo moves a FIFO prefix out of the queue without losing or reordering elements.
  val drainMovesPrefix: bool =
    lastAction == ACT_DRAIN_TO implies (
      lastDrained.length() + queue.length() == preQueue.length()
        and (lastDrained.length() == 0 implies queue == preQueue)
        and (lastDrained.length() == 1 implies (lastDrained[0] == preQueue[0] and queue == popQ(preQueue)))
        and (lastDrained.length() == preQueue.length() implies lastDrained == preQueue)
    )

  // remove(e) reports whether an element was removed and changes length by at most 1.
  val removeResultMatches: bool =
    (lastAction == ACT_REMOVE_ELEMENT or lastAction == ACT_REMOVE_MISSING) implies (
      lastRemoved == (queue.length() + 1 == preQueue.length())
        and (not(lastRemoved) implies queue == preQueue)
    )

  val invariant: bool =
    bounded
      and noLostWakeup
      and oneWokenAtATime
      and lateRetryTakesRoom
      and panickingRemoveKeepsElements
      and peekPreservesQueue
      and drainMovesPrefix
      and removeResultMatches

  // --- Runs ---

  run putThenTakeTest =
    init
      .then(putElement)
      .then(putElement)
      .then(takeElement)
      .then(takeElement)
      .expect(queue == List() and received == Map(0 -> 0, 1 -> 1) and invariant)

  // Spec :124 (put blocks until the backing queue has space).
  run putBlocksUntilTakeTest =
    init
      .then(putElement)
      .then(putElement)
      .then(putElement)
      .expect(parkedPutters == List(2) and invariant)
      .then(takeElement)
      .then(wakePutter)
      .expect(queue == List(1, 2) and parkedPutters == List() and invariant)

  // Spec :201 (take blocks until the backing queue is non-empty).
  run takeBlocksUntilPutTest =
    init
      .then(takeElement)
      .expect(parkedTakers == List(0) and invariant)
      .then(putElement)
      .then(wakeTaker)
      .expect(received == Map(0 -> 0) and queue == List() and invariant)

  // Spec :254 (offer does not block if the queue is full).
  run offerRefusesWhenFullTest =
    init
      .then(offer)
      .then(offer)
      .then(offer)
      .expect(not(lastOfferAccepted) and queue == List(0, 1) and invariant)
      .then(pollElement)
      .expect(lastPolled == 0 and invariant)
      .then(pollElement)
      .then(pollElement)
      .expect(lastPolled == -1 and invariant)

  run pollWakesPutterTest =
    init
      .then(putElement)
      .then(putElement)
      .then(putElement)
      .then(pollElement)
      .then(wakePutter)
      .expect(lastPolled == 0 and queue == List(1, 2) and invariant)

  // Spec :144 (put checks the backing queue size before offering).
  run wokenPutterChecksAgainTest =
    init
      .then(putElement)
      .then(putElement)
      .then(putElement)
      .then(signalNotFullFromOutside)
      .then(wakePutter)
      .expect(parkedPutters == List(2) and queue == List(0, 1) and invariant)

  // Spec :220 (take checks the backing queue size before polling).
  run wokenTakerChecksAgainTest =
    init
      .then(takeElement)
      .then(signalNotEmptyFromOutside)
      .then(wakeTaker)
      .expect(parkedTakers == List(0) and invariant)
      .then(putElement)
      .then(wakeTaker)
      .expect(received == Map(0 -> 0) and invariant)

  run clearWakesPutterTest =
    init
      .then(putElement)
      .then(putElement)
      .then(putElement)
      .then(clear)
      .then(wakePutter)
      .expect(queue == List(2) and parkedPutters == List() and invariant)

  // The putter that enrolled first is woken first.
  run puttersWakeInEnrolmentOrderTest =
    init
      .then(putElement)
      .then(putElement)
      .then(putElement)
      .then(putElement)
      .expect(parkedPutters == List(2, 3) and invariant)
      .then(takeElement)
      .then(wakePutter)
      .then(takeElement)
      .then(wakePutter)
      .expect(queue == List(2, 3) and received == Map(0 -> 0, 1 -> 1) and invariant)

  run takersWakeInEnrolmentOrderTest =
    init
      .then(takeElement)
      .then(takeElement)
      .then(putElement)
      .then(wakeTaker)
      .then(putElement)
      .then(wakeTaker)
      .expect(received == Map(0 -> 0, 1 -> 1) and parkedTakers == List() and invariant)

  // A sender whose time is up still takes the room a take made.
  run lateRetryTakesRoomTest =
    init
      .then(putElement)
      .then(putElement)
      .then(takeElement)
      .then(lateRetry)
      .expect(lastOfferAccepted and queue == List(1, 2) and invariant)

  run lateRetryGivesUpWhenFullTest =
    init
      .then(putElement)
      .then(putElement)
      .then(lateRetry)
      .expect(not(lastOfferAccepted) and queue == List(0, 1) and invariant)

  run panickingRemoveKeepsElementsTest =
    init
      .then(putElement)
      .then(putElement)
      .then(panickingRemove)
      .expect(queue == List(0, 1) and invariant)
      .then(takeElement)
      .expect(received == Map(0 -> 0) and invariant)

  // Spec :276-286 (offer with timeout does not block if not full and signals notEmpty).
  run offerTimeoutAcceptsAndWakesTakerTest =
    init
      .then(takeElement)
      .then(offerTimeout)
      .then(wakeTaker)
      .expect(lastOfferAccepted and received == Map(0 -> 0) and queue == List() and invariant)

  // Spec :310-315 (offer with timeout returns false if the timeout is exceeded).
  run offerTimeoutExpiresWhenFullTest =
    init
      .then(putElement)
      .then(putElement)
      .then(offerTimeout)
      .expect(parkedPutters == List(2) and invariant)
      .then(offerTimeoutExpires)
      .expect(not(lastOfferAccepted) and parkedPutters == List() and queue == List(0, 1) and invariant)

  // A timed offer parked behind an unbounded put expires on its own deadline
  // without removing the earlier waiter.
  run offerTimeoutExpiresBehindPutTest =
    init
      .then(putElement)
      .then(putElement)
      .then(putElement)
      .then(offerTimeout)
      .expect(parkedPutters == List(2, 3) and invariant)
      .then(offerTimeoutExpires)
      .expect(not(lastOfferAccepted) and parkedPutters == List(2) and queue == List(0, 1) and invariant)
      .then(takeElement)
      .then(wakePutter)
      .expect(queue == List(1, 2) and parkedPutters == List() and invariant)

  // Spec :317-365 (offer with timeout rechecks size on spurious wake, then inserts when room opens).
  run offerTimeoutWakesOnRoomTest =
    init
      .then(putElement)
      .then(putElement)
      .then(offerTimeout)
      .then(signalNotFullFromOutside)
      .then(wakePutter)
      .expect(parkedPutters == List(2) and queue == List(0, 1) and invariant)
      .then(takeElement)
      .then(wakePutter)
      .expect(lastOfferAccepted and parkedPutters == List() and queue == List(1, 2) and invariant)

  // Spec :396-409 (poll with timeout does not block if non-empty and signals notFull).
  run pollTimeoutTakesAndWakesPutterTest =
    init
      .then(putElement)
      .then(putElement)
      .then(putElement)
      .then(pollTimeout)
      .then(wakePutter)
      .expect(lastPolled == 0 and received == Map(0 -> 0) and queue == List(1, 2) and invariant)

  // Spec :438-442 (poll with timeout returns null if the timeout is exceeded).
  run pollTimeoutExpiresWhenEmptyTest =
    init
      .then(pollTimeout)
      .expect(parkedTakers == List(0) and invariant)
      .then(pollTimeoutExpires)
      .expect(lastPolled == -1 and parkedTakers == List() and received == Map() and invariant)

  // A timed poll parked behind an unbounded take expires on its own deadline
  // without removing the earlier waiter.
  run pollTimeoutExpiresBehindTakeTest =
    init
      .then(takeElement)
      .then(pollTimeout)
      .expect(parkedTakers == List(0, 1) and invariant)
      .then(pollTimeoutExpires)
      .expect(lastPolled == -1 and parkedTakers == List(0) and received == Map() and invariant)
      .then(putElement)
      .then(wakeTaker)
      .expect(received == Map(0 -> 0) and parkedTakers == List() and queue == List() and invariant)

  // Spec :444-464 (poll with timeout wakes and takes when the queue becomes non-empty).
  run pollTimeoutWakesOnPutTest =
    init
      .then(pollTimeout)
      .then(signalNotEmptyFromOutside)
      .then(wakeTaker)
      .expect(parkedTakers == List(0) and invariant)
      .then(putElement)
      .then(wakeTaker)
      .expect(lastPolled == 0 and received == Map(0 -> 0) and parkedTakers == List() and invariant)

  // Spec :468-490 (remove returns false on empty/missing, true on hit and signals notFull).
  run removeWakesPutterAndHandlesMissingTest =
    init
      .then(removeMissing)
      .expect(not(lastRemoved) and queue == List() and invariant)
      .then(putElement)
      .then(putElement)
      .then(removeMissing)
      .expect(not(lastRemoved) and queue == List(0, 1) and invariant)
      .then(putElement)
      .then(removeElement)
      .then(wakePutter)
      .expect(lastRemoved and queue == List(0, 2) and parkedPutters == List() and invariant)

  // Spec :521-534 (peek returns the head without removing it, or null when empty).
  run peekPreservesQueueTest =
    init
      .then(peekElement)
      .expect(lastPeeked == -1 and queue == List() and invariant)
      .then(putElement)
      .then(putElement)
      .then(peekElement)
      .expect(lastPeeked == 0 and queue == List(0, 1) and invariant)

  // Spec :558-574 (drainTo moves elements in FIFO order and wakes parked putters).
  run drainToMovesFifoAndWakesPutterTest =
    init
      .then(putElement)
      .then(putElement)
      .then(drainZero)
      .expect(lastDrained == List() and queue == List(0, 1) and invariant)
      .then(drainOne)
      .expect(lastDrained == List(0) and queue == List(1) and invariant)
      .then(putElement)
      .then(putElement)
      .expect(parkedPutters == List(3) and queue == List(1, 2) and invariant)
      .then(drainAll)
      .then(wakePutter)
      .expect(lastDrained == List(1, 2) and queue == List(3) and parkedPutters == List() and invariant)

  // --- Negative controls (the invariant is not vacuous) ---

  run bugSignalDroppedTest =
    init
      .then(putElement)
      .then(putElement)
      .then(putElement)
      .then(takeWith("signal_dropped"))
      .expect(parkedPutters == List(2) and not(noLostWakeup) and not(invariant))

  run bugPollNoSignalTest =
    init
      .then(putElement)
      .then(putElement)
      .then(putElement)
      .then(pollWith("poll_no_signal"))
      .expect(parkedPutters == List(2) and not(noLostWakeup) and not(invariant))

  run bugPutNoSignalTest =
    init
      .then(takeElement)
      .then(putWith("put_no_signal"))
      .expect(parkedTakers == List(0) and not(noLostWakeup) and not(invariant))

  run bugNoRecheckTest =
    init
      .then(putElement)
      .then(putElement)
      .then(putElement)
      .then(signalNotFullFromOutside)
      .then(wakePutterWith("no_recheck"))
      .expect(queue.length() == 3 and not(bounded) and not(invariant))

  run bugGivesUpAtDeadlineTest =
    init
      .then(putElement)
      .then(putElement)
      .then(takeElement)
      .then(lateRetryWith("gives_up_at_deadline"))
      .expect(not(lastOfferAccepted) and not(lateRetryTakesRoom) and not(invariant))

  run bugPanicEmptiesTest =
    init
      .then(putElement)
      .then(putElement)
      .then(panickingRemoveWith("panic_empties"))
      .expect(queue == List() and not(panickingRemoveKeepsElements) and not(invariant))

  run bugOfferTimeoutNoSignalTest =
    init
      .then(takeElement)
      .then(offerTimeoutWith("offer_timeout_no_signal"))
      .expect(parkedTakers == List(0) and not(noLostWakeup) and not(invariant))

  run bugPollTimeoutNoSignalTest =
    init
      .then(putElement)
      .then(putElement)
      .then(putElement)
      .then(pollTimeoutWith("poll_timeout_no_signal"))
      .expect(parkedPutters == List(2) and not(noLostWakeup) and not(invariant))

  run bugRemoveNoSignalTest =
    init
      .then(putElement)
      .then(putElement)
      .then(putElement)
      .then(removePresentWith("remove_no_signal"))
      .expect(parkedPutters == List(2) and not(noLostWakeup) and not(invariant))

  run bugPeekRemovesTest =
    init
      .then(putElement)
      .then(peekWith("peek_removes"))
      .expect(queue == List() and not(peekPreservesQueue) and not(invariant))

  run bugDrainNoSignalTest =
    init
      .then(putElement)
      .then(putElement)
      .then(putElement)
      .then(drainToWith(Capacity, "drain_no_signal"))
      .expect(parkedPutters == List(2) and not(noLostWakeup) and not(invariant))
}
