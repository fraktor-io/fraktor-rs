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

// Pool router AdjustPoolSize sizing, duplicate shrink, and delayed child stop (#145, #146, #147).
//
// Pekko v2.0.0:
// - RouterPoolActor.receive handles AdjustPoolSize(change)
//   (routing/RoutedActorCell.scala:203-216): effectiveChange is
//   `math.max(1, currentSize + change) - currentSize`. On an empty pool
//   (currentSize == 0), even a zero or negative change yields effectiveChange = 1
//   and spawns one routee (#145). When shrinking, it selects the trailing entries
//   `abandon = currentRoutees.drop(length + effectiveChange)` and calls
//   `cell.removeRoutees(abandon, stopChild = true)`.
// - RoutedActorCell.removeRoutees (routing/RoutedActorCell.scala:82-89) removes
//   every entry equal to each abandoned routee via `filterNot(_ == x)`, unwatches
//   each abandoned routee, and calls `stopIfChild` on each abandoned routee (#146).
// - RoutedActorCell.stopIfChild (routing/RoutedActorCell.scala:101-112) schedules
//   PoisonPill 100 ms later only when the routee is a direct child of the router
//   head, so in-flight messages reach the child during the grace period (#147);
//   external routees added via AddRoutee are never stopped.
// - removeRoutees does not call stopIfAllRouteesRemoved, and unwatch precedes
//   stopIfChild, so the router head remains alive even when removing duplicate
//   entries empties the routee list.
//
// The modes other than Fixed are negative controls:
//   PositionalKeepPrefix : pre-#146 bug; keeps the prefix slice current[..keep_len],
//                          leaving earlier duplicates in the routee list and skipping
//                          unwatch/stop.
//   StopExternalRoutee   : stops an abandoned non-child routee instead of limiting
//                          PoisonPill to direct children.
//   SkipEmptyPoolGrowth  : pre-#145 bug; ignores AdjustPoolSize(<=0) on an empty pool
//                          instead of growing to 1 routee.
//   ImmediateStop        : pre-#147 bug; stops abandoned direct children synchronously
//                          instead of scheduling PoisonPill after the 100 ms grace period.
module router_management {
  type Mode =
    | Fixed
    | PositionalKeepPrefix
    | StopExternalRoutee
    | SkipEmptyPoolGrowth
    | ImmediateStop

  pure val maxRoutees = 5

  pure def isChild(routee: str): bool =
    routee == "A" or routee == "B" or routee == "C"

  pure def listToSet(xs: List[str]): Set[str] =
    xs.foldl(Set(), (acc, x) => acc.union(Set(x)))

  pure def effectiveChange(current: int, change: int): int =
    (if (current + change > 1) current + change else 1) - current

  type Pool = {
    routees: List[str],
    pendingStop: Set[str],
    stopped: Set[str],
    lastAbandoned: Set[str],
    stoppedBeforeAdjust: Set[str],
    lastEffectiveChange: int,
    headAlive: bool,
    mode: Mode,
  }

  var pool: Pool

  pure def started(initial: List[str], mode: Mode): Pool = {
    routees: initial,
    pendingStop: Set(),
    stopped: Set(),
    lastAbandoned: Set(),
    stoppedBeforeAdjust: Set(),
    lastEffectiveChange: 0,
    headAlive: true,
    mode: mode,
  }

  pure def nextChild(used: Set[str]): str =
    if (not(used.contains("A"))) "A"
    else if (not(used.contains("B"))) "B"
    else "C"

  action initWith(initial: List[str], mode: Mode): bool =
    pool' = started(initial, mode)

  action init = {
    nondet initial = Set(["A", "B"], ["A"], []).oneOf()
    pool' = started(initial, Fixed)
  }

  action initPair = initWith(["A", "B"], Fixed)
  action initSingle = initWith(["A"], Fixed)
  action initEmpty = initWith([], Fixed)
  action initPositional = initWith(["A", "B"], PositionalKeepPrefix)
  action initStopExternal = initWith(["A", "B"], StopExternalRoutee)
  action initSkipEmptyGrowth = initWith([], SkipEmptyPoolGrowth)
  action initImmediateStop = initWith(["A", "B"], ImmediateStop)

  action addRoutee(routee: str): bool = all {
    pool.routees.length() < maxRoutees,
    not(pool.stopped.contains(routee)),
    not(pool.pendingStop.contains(routee)),
    pool' = {
      ...pool,
      routees: pool.routees.append(routee),
      lastAbandoned: Set(),
      stoppedBeforeAdjust: pool.stopped,
      lastEffectiveChange: 0,
    },
  }

  action addA = addRoutee("A")
  action addB = addRoutee("B")
  action addExternal = addRoutee("E")

  action adjust(change: int): bool = {
    val count = pool.routees.length()
    val eff = effectiveChange(count, change)
    val used = pool.stopped.union(pool.pendingStop).union(listToSet(pool.routees))
    val spawned = nextChild(used)
    if (eff > 0) all {
      count + eff <= maxRoutees,
      eff == 1,
      not(pool.stopped.contains(spawned)),
      not(pool.pendingStop.contains(spawned)),
      val nextRoutees = match pool.mode {
        | SkipEmptyPoolGrowth => if (count == 0 and change <= 0) pool.routees else pool.routees.append(spawned)
        | _ => pool.routees.append(spawned)
      }
      pool' = {
        ...pool,
        routees: nextRoutees,
        lastAbandoned: Set(),
        stoppedBeforeAdjust: pool.stopped,
        lastEffectiveChange: eff,
      },
    } else if (eff == 0) {
      pool' = {
        ...pool,
        lastAbandoned: Set(),
        stoppedBeforeAdjust: pool.stopped,
        lastEffectiveChange: 0,
      }
    } else {
      val keepLen = count + eff
      val kept = pool.routees.slice(0, keepLen)
      val abandon = pool.routees.slice(keepLen, count)
      val keptSet = listToSet(kept)
      val abandonSet = listToSet(abandon)
      val nextRoutees = match pool.mode {
        | PositionalKeepPrefix => kept
        | _ => pool.routees.select(r => not(abandonSet.contains(r)))
      }
      val toStop = match pool.mode {
        | PositionalKeepPrefix => abandonSet.filter(r => not(keptSet.contains(r)) and isChild(r))
        | StopExternalRoutee => abandonSet
        | _ => abandonSet.filter(r => isChild(r))
      }
      val nextPending = match pool.mode {
        | ImmediateStop => pool.pendingStop
        | _ => pool.pendingStop.union(toStop.filter(r => not(pool.stopped.contains(r))))
      }
      val nextStopped = match pool.mode {
        | ImmediateStop => pool.stopped.union(toStop)
        | _ => pool.stopped
      }
      pool' = {
        ...pool,
        routees: nextRoutees,
        pendingStop: nextPending,
        stopped: nextStopped,
        lastAbandoned: abandonSet,
        stoppedBeforeAdjust: pool.stopped,
        lastEffectiveChange: eff,
      }
    }
  }

  action adjustZero = adjust(0)
  action shrinkOne = adjust(-1)
  action shrinkTen = adjust(-10)

  action advanceGracePeriod: bool = all {
    pool.pendingStop != Set(),
    pool' = {
      ...pool,
      pendingStop: Set(),
      stopped: pool.stopped.union(pool.pendingStop),
      lastAbandoned: Set(),
      stoppedBeforeAdjust: pool.stopped,
      lastEffectiveChange: 0,
    },
  }

  action step = any {
    addA,
    addB,
    addExternal,
    adjustZero,
    shrinkOne,
    shrinkTen,
    advanceGracePeriod,
  }

  val headStaysAlive = pool.headAlive

  val externalNeverStopped =
    not(pool.stopped.contains("E")) and not(pool.pendingStop.contains("E"))

  val abandonedAllRemoved =
    pool.routees.foldl(true, (ok, r) => ok and not(pool.lastAbandoned.contains(r)))

  val abandonedChildrenScheduledOrStopped =
    pool.lastAbandoned.forall(r => not(isChild(r)) or pool.pendingStop.contains(r) or pool.stopped.contains(r))

  val noStoppedOrPendingRouteeActive =
    pool.routees.foldl(true, (ok, r) => ok and not(pool.stopped.contains(r)) and not(pool.pendingStop.contains(r)))

  val keepsOneRoutee =
    pool.lastEffectiveChange <= 0 or pool.routees.length() >= 1

  val gracePeriodRespected =
    pool.lastAbandoned.forall(r =>
      not(isChild(r)) or not(pool.stopped.contains(r)) or pool.stoppedBeforeAdjust.contains(r)
    )

  val invariant =
    headStaysAlive
      and externalNeverStopped
      and abandonedAllRemoved
      and abandonedChildrenScheduledOrStopped
      and noStoppedOrPendingRouteeActive
      and keepsOneRoutee
      and gracePeriodRespected

  // [A, B] -> [A, B, A] -> AdjustPoolSize(-1) -> [B], A pending stop -> grace period -> A stopped.
  run duplicateChildShrinkTest =
    initPair
      .then(addA)
      .then(shrinkOne)
      .expect(
        pool.routees == ["B"]
          and pool.pendingStop == Set("A")
          and pool.stopped == Set()
          and pool.headAlive
          and invariant
      )
      .then(advanceGracePeriod)
      .expect(
        pool.routees == ["B"]
          and pool.pendingStop == Set()
          and pool.stopped == Set("A")
          and pool.headAlive
          and invariant
      )

  // [A] -> [A, A, A] -> AdjustPoolSize(-1) -> [], A pending stop -> grace period -> A stopped, head alive.
  run singleDuplicatedChildShrinkTest =
    initSingle
      .then(addA)
      .then(addA)
      .then(shrinkOne)
      .expect(
        pool.routees == []
          and pool.pendingStop == Set("A")
          and pool.stopped == Set()
          and pool.headAlive
          and invariant
      )
      .then(advanceGracePeriod)
      .expect(
        pool.routees == []
          and pool.pendingStop == Set()
          and pool.stopped == Set("A")
          and pool.headAlive
          and invariant
      )

  // [A, B] -> [A, B, E, E] -> AdjustPoolSize(-1) -> [A, B], E not pending or stopped.
  run duplicateExternalShrinkTest =
    initPair
      .then(addExternal)
      .then(addExternal)
      .then(shrinkOne)
      .expect(
        pool.routees == ["A", "B"]
          and pool.pendingStop == Set()
          and pool.stopped == Set()
          and pool.headAlive
          and invariant
      )

  // [A, B] -> [A, B, B] -> AdjustPoolSize(-10) -> [A], B pending stop -> grace period -> B stopped.
  run shrinkClampToOneTest =
    initPair
      .then(addB)
      .then(shrinkTen)
      .expect(
        pool.routees == ["A"]
          and pool.pendingStop == Set("B")
          and pool.stopped == Set()
          and pool.headAlive
          and invariant
      )
      .then(advanceGracePeriod)
      .expect(
        pool.routees == ["A"]
          and pool.pendingStop == Set()
          and pool.stopped == Set("B")
          and pool.headAlive
          and invariant
      )

  // [] -> AdjustPoolSize(0) -> [A] (#145).
  run emptyPoolZeroChangeTest =
    initEmpty
      .then(adjustZero)
      .expect(
        pool.routees == ["A"]
          and pool.pendingStop == Set()
          and pool.stopped == Set()
          and pool.headAlive
          and invariant
      )

  // [] -> AdjustPoolSize(-1) -> [A] (#145).
  run emptyPoolNegativeChangeTest =
    initEmpty
      .then(shrinkOne)
      .expect(
        pool.routees == ["A"]
          and pool.pendingStop == Set()
          and pool.stopped == Set()
          and pool.headAlive
          and invariant
      )

  // Negative control (#146): pre-fix positional slice keeps prefix A and skips stopping A.
  run positionalKeepPrefixTest =
    initPositional
      .then(addA)
      .then(shrinkOne)
      .expect(
        pool.routees == ["A", "B"]
          and pool.pendingStop == Set()
          and pool.stopped == Set()
          and not(invariant)
      )

  // Negative control (#146): stopping an abandoned external routee violates externalNeverStopped.
  run stopExternalRouteeTest =
    initStopExternal
      .then(addExternal)
      .then(addExternal)
      .then(shrinkOne)
      .expect(
        pool.routees == ["A", "B"]
          and pool.pendingStop == Set("E")
          and not(invariant)
      )
      .then(advanceGracePeriod)
      .expect(
        pool.routees == ["A", "B"]
          and pool.stopped == Set("E")
          and not(invariant)
      )

  // Negative control (#145): skipping empty-pool growth leaves 0 routees and violates keepsOneRoutee.
  run skipEmptyPoolGrowthTest =
    initSkipEmptyGrowth
      .then(shrinkOne)
      .expect(
        pool.routees == []
          and not(invariant)
      )

  // Negative control (#147): stopping an abandoned child synchronously violates gracePeriodRespected.
  run immediateStopTest =
    initImmediateStop
      .then(shrinkOne)
      .expect(
        pool.routees == ["A"]
          and pool.pendingStop == Set()
          and pool.stopped == Set("B")
          and not(invariant)
      )
}
