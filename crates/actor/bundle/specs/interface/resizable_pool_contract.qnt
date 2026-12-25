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


// A pool router with a resizer (#1357).
//
// Pekko v2.0.0:
// - ResizablePoolCell.preSuperStart runs the initial resize, after the
//   nrOfInstances routees and before the head starts, with message counter 0
//   (routing/Resizer.scala:295-300, routing/RoutedActorCell.scala:114-128).
// - ResizablePoolCell.sendMessage takes the next counter only for a message
//   that is not a management message, and sends Resize to the head before the
//   message when the resizer says it is time and no resize is in progress
//   (compareAndSet) (routing/Resizer.scala:302-309). A Resize that the head's
//   full bounded mailbox refuses goes to dead letters and the flag stays set,
//   so the pool resizes no more: only handling a Resize clears the flag.
// - ResizablePoolActor handles Resize by resizing when a resize is in
//   progress and then clears the flag (routing/Resizer.scala:311-325, 356-358).
// - ResizablePoolActor clamps AdjustPoolSize to the resizer's bounds
//   (routing/Resizer.scala:359-372).
// - A pool with a resizer does not stop when its routees are gone
//   (Pool.stopRouterWhenAllRouteesRemoved = resizer.isEmpty,
//   routing/RouterConfig.scala:249).
// - The initial resize creates its routees with the head's actorOf, so one
//   refused by its configuration throws out of RoutedActorCell.start and the
//   router is not created (routing/RoutedActorCell.scala:114-130,
//   ActorRefProvider.scala:745-762). A resizer that throws in the initial
//   resize throws out of the same start, with the same outcome.
// - A pool made from a deployment section through FromConfig keeps the
//   section's resizer, so its initial resize grows the section's
//   nr-of-instances (1 by default) to the lower bound
//   (ActorRefProvider.scala:728-731, ResizerSpec.scala:144-158, #1771).
// - While a pool starts its routees and runs its initial resize, normal
//   messages sent to it are held until start returns and then routed in
//   order, as the original's UnstartedCell queues them until replaceWith
//   (RepointableActorRef.scala:112-133).
//
// The resizer is the replay's: it resizes every second message, and asks for
// the lower bound when the pool is below it, one more routee below the upper
// bound, and nothing at the upper bound. Its clamp is DefaultResizer's.
//
// The modes other than Fixed break one of the original's rules:
//   ManagementCounts : a management message takes a counter too.
//   FlagNeverCleared : handling Resize leaves the flag set.
//   NoClamp          : AdjustPoolSize ignores the bounds (the pool without a
//                      resizer: grows freely, shrinks to one).
//   StopsWhenEmpty   : the head stops when its routees are gone.
//   NoInitialResize  : the pool starts without the initial resize.
//   SectionResizerDropped : a pool made from a deployment section loses the
//                      section's resizer, so it never resizes (#1771).
//   ClearsRefusedFlag : a refused Resize clears the flag.
//   KeepsRefusedPool : a pool whose initial resize is refused runs with the
//                      routees it made.
//   RoutesWhileStarting : a normal message sent during the initial resize is
//                      routed before the routees exist and misses them.
module resizable_pool {
  type Mode =
    Fixed | ManagementCounts | FlagNeverCleared | NoClamp | StopsWhenEmpty | NoInitialResize | SectionResizerDropped
    | ClearsRefusedFlag | KeepsRefusedPool | RoutesWhileStarting

  pure val lowerBound = 2
  pure val upperBound = 4
  pure val messagesPerResize = 2
  pure val adjustment = 3
  pure val maxMessages = 8
  // nr-of-instances of a deployment section that does not set it.
  pure val sectionInstances = 1

  pure def isTimeForResize(counter: int): bool = counter % messagesPerResize == 0

  pure def resize(routees: int): int =
    if (routees < lowerBound) lowerBound - routees
    else if (routees < upperBound) 1
    else 0

  pure def clamp(proposed: int): int =
    if (proposed < lowerBound) lowerBound else if (proposed > upperBound) upperBound else proposed

  type Pool = {
    // resizeCounter: the next message counter.
    counter: int,
    // resizeInProgress.
    inProgress: bool,
    // Whether a Resize waits in the head's mailbox.
    pending: bool,
    // The routees the head keeps.
    routees: int,
    headAlive: bool,
    // The normal messages sent so far.
    sent: int,
    // Whether every routee stopped and no resize has run since.
    emptied: bool,
    // Whether the head refused a Resize that no later Resize followed.
    resizeRefused: bool,
    // Whether the initial resize could not create a routee.
    refusedAtStart: bool,
    // The normal messages delivered to a routee.
    delivered: int,
    // The normal messages sent to a live pool with no routees.
    sentWhileEmpty: int,
    mode: Mode,
  }

  var pool: Pool
  var lastAction: str

  pure def hasResizer(mode: Mode): bool = mode != SectionResizerDropped

  // The pool after preSuperStart: `instances` routees, then the initial
  // resize, which a pool without a resizer does not run.
  pure def startedWith(mode: Mode, instances: int): Pool = {
    val initial =
      if (mode == NoInitialResize or not(hasResizer(mode))) instances else instances + resize(instances)
    {
      counter: 1, inProgress: false, pending: false, routees: initial, headAlive: true,
      sent: 0, emptied: false, resizeRefused: false, refusedAtStart: false,
      delivered: 0, sentWhileEmpty: 0, mode: mode,
    }
  }

  pure def started(mode: Mode): Pool = startedWith(mode, 0)

  action initWith(mode: Mode): bool = all { pool' = started(mode), lastAction' = "init" }
  action init = initWith(Fixed)
  action initManagementCounts = initWith(ManagementCounts)
  action initFlagNeverCleared = initWith(FlagNeverCleared)
  action initNoClamp = initWith(NoClamp)
  action initStopsWhenEmpty = initWith(StopsWhenEmpty)
  action initNoInitialResize = initWith(NoInitialResize)

  // A pool made through FromConfig from a section with a resizer and no
  // nr-of-instances.
  action initSectionWith(mode: Mode): bool =
    all { pool' = startedWith(mode, sectionInstances), lastAction' = "initFromSection" }
  action initFromSection = initSectionWith(Fixed)
  action initSectionResizerDropped = initSectionWith(SectionResizerDropped)

  // A pool of no routees whose initial resize asks for a routee that its
  // configuration refuses: the router is not created.
  action initRefusedWith(mode: Mode): bool = all {
    pool' = {
      ...started(mode),
      routees: 0,
      headAlive: mode == KeepsRefusedPool,
      refusedAtStart: true,
    },
    lastAction' = "initRefusedAtStart",
  }
  action initRefusedAtStart = initRefusedWith(Fixed)
  action initKeepsRefusedPool = initRefusedWith(KeepsRefusedPool)
  // A pool whose resizer throws in the initial resize.
  action initThrowingResizer = initRefusedAtStart

  // A child pool created synchronously whose initial resize sends one normal
  // message to the pool before returning the routees to add.
  action initSendingAtStartWith(mode: Mode): bool = all {
    pool' = {
      ...started(mode),
      counter: 2,
      sent: 1,
      delivered: if (mode == RoutesWhileStarting) 0 else 1,
    },
    lastAction' = "initSendingAtStart",
  }
  action initSendingAtStart = initSendingAtStartWith(Fixed)
  action initRoutesWhileStarting = initSendingAtStartWith(RoutesWhileStarting)

  // A message that is not a management message reaches the pool.
  // A message to a stopped head goes to dead letters and changes nothing.
  action send = all {
    pool.sent < maxMessages,
    val triggers = hasResizer(pool.mode) and isTimeForResize(pool.counter) and not(pool.inProgress)
    pool' = if (not(pool.headAlive)) pool else {
      ...pool,
      counter: pool.counter + 1,
      sent: pool.sent + 1,
      inProgress: pool.inProgress or triggers,
      pending: pool.pending or triggers,
      delivered: if (pool.routees > 0) pool.delivered + 1 else pool.delivered,
      sentWhileEmpty: if (pool.routees == 0) pool.sentWhileEmpty + 1 else pool.sentWhileEmpty,
    },
    lastAction' = "send",
  }

  // A normal message reaches the pool while a management message fills the
  // head's bounded mailbox, so a Resize it starts is refused.
  action sendWhileHeadFull = all {
    pool.sent < maxMessages,
    pool.headAlive,
    not(pool.pending),
    val triggers = hasResizer(pool.mode) and isTimeForResize(pool.counter) and not(pool.inProgress)
    pool' = {
      ...pool,
      counter: pool.counter + 1,
      sent: pool.sent + 1,
      inProgress: pool.inProgress or (triggers and pool.mode != ClearsRefusedFlag),
      resizeRefused: pool.resizeRefused or triggers,
      delivered: if (pool.routees > 0) pool.delivered + 1 else pool.delivered,
      sentWhileEmpty: if (pool.routees == 0) pool.sentWhileEmpty + 1 else pool.sentWhileEmpty,
    },
    lastAction' = "sendWhileHeadFull",
  }

  // A management message reaches the pool.
  action sendManagement = all {
    pool.sent < maxMessages,
    pool' = if (not(pool.headAlive)) pool
      else { ...pool, counter: if (pool.mode == ManagementCounts) pool.counter + 1 else pool.counter },
    lastAction' = "sendManagement",
  }

  // The head handles everything in its mailbox: the Resize, if one waits.
  action drain = all {
    val resized = pool.pending and pool.inProgress
    val routees = if (resized) pool.routees + resize(pool.routees) else pool.routees
    pool' = if (not(pool.headAlive)) pool else {
      ...pool,
      routees: routees,
      pending: false,
      inProgress: if (pool.pending and pool.mode != FlagNeverCleared) false else pool.inProgress,
      emptied: pool.emptied and routees == 0,
    },
    lastAction' = "drain",
  }

  pure def adjusted(state: Pool, change: int): int =
    if (state.mode == NoClamp) {
      if (change > 0) state.routees + change
      else if (state.routees > 1) {
        val kept = state.routees + change
        if (kept < 1) 1 else kept
      } else state.routees
    } else clamp(state.routees + change)

  action adjustWith(change: int, name: str): bool = all {
    pool.headAlive,
    not(pool.pending),
    val routees = adjusted(pool, change)
    pool' = { ...pool, routees: routees, emptied: pool.emptied and routees == 0 },
    lastAction' = name,
  }

  action adjustUp = adjustWith(adjustment, "adjustUp")
  action adjustDown = adjustWith(-adjustment, "adjustDown")

  // Every routee stops.
  action stopAll = all {
    pool.headAlive,
    not(pool.pending),
    pool.routees > 0,
    pool' = { ...pool, routees: 0, emptied: true, headAlive: pool.mode != StopsWhenEmpty },
    lastAction' = "stopAll",
  }

  action step = any { send, sendWhileHeadFull, sendManagement, drain, adjustUp, adjustDown, stopAll }

  val counterCountsNormalMessages = pool.counter == 1 + pool.sent
  val flagMatchesPendingResize = pool.inProgress == (pool.pending or pool.resizeRefused)
  val withinUpperBound = pool.routees <= upperBound
  val headStaysAlive = pool.headAlive or pool.refusedAtStart
  val startsAtLowerBound = pool.emptied or pool.refusedAtStart or pool.routees >= lowerBound
  val refusedPoolIsNotCreated = pool.refusedAtStart implies (not(pool.headAlive) and pool.routees == 0)
  val messagesDeliveredWhenRoutable = pool.delivered + pool.sentWhileEmpty == pool.sent

  val invariant = all {
    counterCountsNormalMessages,
    flagMatchesPendingResize,
    withinUpperBound,
    headStaysAlive,
    startsAtLowerBound,
    refusedPoolIsNotCreated,
    messagesDeliveredWhenRoutable,
  }

  run resizeEveryOtherMessageTest =
    init.expect(invariant and pool.routees == 2)
      .then(send).expect(invariant and not(pool.pending))
      .then(send).expect(invariant and pool.pending)
      .then(drain).expect(invariant and pool.routees == 3)
      .then(sendManagement).expect(invariant and pool.counter == 3)
      .then(send).expect(invariant and not(pool.pending))
      .then(drain).expect(invariant and pool.routees == 3)
      .then(send).expect(invariant and pool.pending)
      .then(drain).expect(invariant and pool.routees == 4)

  run coalescedResizesTest =
    init
      .then(send)
      .then(send).expect(invariant and pool.pending)
      .then(send)
      .then(send).expect(invariant and pool.counter == 5 and pool.pending)
      .then(drain).expect(invariant and pool.routees == 3)
      .then(send)
      .then(send).expect(invariant and pool.pending)
      .then(drain).expect(invariant and pool.routees == 4)

  run clampAdjustPoolSizeTest =
    init
      .then(adjustUp).expect(invariant and pool.routees == 4)
      .then(adjustDown).expect(invariant and pool.routees == 2)

  run notTerminateWhenEmptyTest =
    init
      .then(stopAll).expect(invariant and pool.routees == 0 and pool.headAlive)
      .then(send)
      .then(send).expect(invariant and pool.pending)
      .then(drain).expect(invariant and pool.routees == 2 and not(pool.emptied))

  run allActionsReachableTest =
    init
      .then(sendManagement)
      .then(send)
      .then(send)
      .then(drain)
      .then(adjustUp)
      .then(adjustDown)
      .then(stopAll)
      .then(send)
      .then(send)
      .then(drain).expect(invariant and pool.routees == 2 and lastAction == "drain")

  run sectionPoolStartsAtLowerBoundTest =
    initFromSection.expect(invariant and pool.routees == lowerBound)
      .then(send)
      .then(drain).expect(invariant and pool.routees == lowerBound and not(pool.pending))

  run refusedResizeLeavesTheFlagTest =
    init
      .then(send)
      .then(sendWhileHeadFull).expect(invariant and pool.inProgress and not(pool.pending))
      .then(drain).expect(invariant and pool.routees == 2)
      .then(send)
      .then(send).expect(invariant and not(pool.pending))
      .then(drain).expect(invariant and pool.routees == 2 and pool.inProgress)

  run refusedInitialResizeTest =
    initRefusedAtStart.expect(invariant and not(pool.headAlive) and pool.routees == 0)

  run resizerThrowingAtStartTest =
    initThrowingResizer.expect(invariant and not(pool.headAlive) and pool.routees == 0)

  run heldMessageAtStartReachesRouteeTest =
    initSendingAtStart.expect(invariant and pool.routees == 2 and pool.delivered == 1)
      .then(send).expect(invariant and pool.pending and pool.delivered == 2)
      .then(drain).expect(invariant and pool.routees == 3 and pool.delivered == 2)

  run bugManagementCountsTest =
    initManagementCounts
      .then(sendManagement).expect(not(invariant) and not(counterCountsNormalMessages))

  run bugFlagNeverClearedTest =
    initFlagNeverCleared
      .then(send)
      .then(send)
      .then(drain).expect(not(invariant) and not(flagMatchesPendingResize))

  run bugNoClampTest =
    initNoClamp
      .then(adjustUp).expect(not(invariant) and pool.routees == 5)

  run bugStopsWhenEmptyTest =
    initStopsWhenEmpty
      .then(stopAll).expect(not(invariant) and not(pool.headAlive))

  run bugNoInitialResizeTest =
    initNoInitialResize.expect(not(invariant) and pool.routees == 0)

  run bugSectionResizerDroppedTest =
    initSectionResizerDropped.expect(not(invariant) and pool.routees == sectionInstances)

  run bugClearsRefusedFlagTest =
    initWith(ClearsRefusedFlag)
      .then(send)
      .then(sendWhileHeadFull).expect(not(invariant) and not(flagMatchesPendingResize))

  run bugKeepsRefusedPoolTest =
    initKeepsRefusedPool.expect(not(invariant) and not(refusedPoolIsNotCreated))

  run bugRoutesWhileStartingTest =
    initRoutesWhileStarting.expect(not(invariant) and not(messagesDeliveredWhenRoutable) and pool.delivered == 0)
}
