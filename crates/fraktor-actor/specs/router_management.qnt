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

// Pool router AdjustPoolSize shrink semantics with duplicate routees (#146).
//
// Pekko v2.0.0:
// - RouterPoolActor.receive handles AdjustPoolSize(change)
//   (routing/RoutedActorCell.scala:205-215): when shrinking, effectiveChange
//   clamps the target count at 1 (`math.max(1, currentSize + change) - currentSize`),
//   selects the trailing entries `abandon = currentRoutees.drop(length + effectiveChange)`,
//   and calls `cell.removeRoutees(abandon, stopChild = true)`.
// - RoutedActorCell.removeRoutees (routing/RoutedActorCell.scala:82-89) removes
//   every entry equal to each abandoned routee via `filterNot(_ == x)`, unwatches
//   each abandoned routee, and calls `stopIfChild` on each abandoned routee.
// - RoutedActorCell.stopIfChild (routing/RoutedActorCell.scala:101-112) sends
//   PoisonPill only when the routee is a direct child of the router head; external
//   routees added via AddRoutee are removed from the table without being stopped.
// - removeRoutees does not call stopIfAllRouteesRemoved, and unwatch precedes
//   stopIfChild, so the router head remains alive even when removing duplicate
//   entries empties the routee list.
//
// The modes other than Fixed are negative controls:
//   PositionalKeepPrefix : pre-#146 bug in routing.rs:257-273; keeps the prefix
//                          slice current[..keep_len], leaving earlier duplicates
//                          in the routee list and skipping unwatch/stop.
//   StopExternalRoutee   : stops an abandoned non-child routee instead of
//                          limiting PoisonPill to direct children.
module router_management {
  type Mode =
    | Fixed
    | PositionalKeepPrefix
    | StopExternalRoutee

  pure val maxRoutees = 5

  pure def isChild(routee: str): bool =
    routee == "A" or routee == "B"

  pure def listToSet(xs: List[str]): Set[str] =
    xs.foldl(Set(), (acc, x) => acc.union(Set(x)))

  type Pool = {
    routees: List[str],
    stopped: Set[str],
    lastAbandoned: Set[str],
    headAlive: bool,
    mode: Mode,
  }

  var pool: Pool

  pure def started(initial: List[str], mode: Mode): Pool = {
    routees: initial,
    stopped: Set(),
    lastAbandoned: Set(),
    headAlive: true,
    mode: mode,
  }

  action initWith(initial: List[str], mode: Mode): bool =
    pool' = started(initial, mode)

  action init = {
    nondet initial = Set(["A", "B"], ["A"]).oneOf()
    pool' = started(initial, Fixed)
  }

  action initPair = initWith(["A", "B"], Fixed)
  action initSingle = initWith(["A"], Fixed)
  action initPositional = initWith(["A", "B"], PositionalKeepPrefix)
  action initStopExternal = initWith(["A", "B"], StopExternalRoutee)

  action addRoutee(routee: str): bool = all {
    pool.routees.length() < maxRoutees,
    not(pool.stopped.contains(routee)),
    pool' = {
      ...pool,
      routees: pool.routees.append(routee),
      lastAbandoned: Set(),
    },
  }

  action addA = addRoutee("A")
  action addB = addRoutee("B")
  action addExternal = addRoutee("E")

  action shrinkBy(delta: int): bool = all {
    delta > 0,
    val count = pool.routees.length()
    if (count <= 1) {
      pool' = { ...pool, lastAbandoned: Set() }
    } else {
      val keepLen = if (count - delta > 1) count - delta else 1
      val kept = pool.routees.slice(0, keepLen)
      val abandon = pool.routees.slice(keepLen, count)
      val keptSet = listToSet(kept)
      val abandonSet = listToSet(abandon)
      val nextRoutees = match pool.mode {
        | PositionalKeepPrefix => kept
        | _ => pool.routees.select(r => not(abandonSet.contains(r)))
      }
      val newlyStopped = match pool.mode {
        | PositionalKeepPrefix => abandonSet.filter(r => not(keptSet.contains(r)) and isChild(r))
        | StopExternalRoutee => abandonSet
        | Fixed => abandonSet.filter(r => isChild(r))
      }
      pool' = {
        ...pool,
        routees: nextRoutees,
        stopped: pool.stopped.union(newlyStopped),
        lastAbandoned: abandonSet,
      }
    },
  }

  action shrinkOne = shrinkBy(1)
  action shrinkTen = shrinkBy(10)

  action step = any {
    addA,
    addB,
    addExternal,
    shrinkOne,
    shrinkTen,
  }

  val headStaysAlive = pool.headAlive

  val externalNeverStopped = not(pool.stopped.contains("E"))

  val abandonedAllRemoved =
    pool.routees.foldl(true, (ok, r) => ok and not(pool.lastAbandoned.contains(r)))

  val abandonedChildrenStopped =
    pool.lastAbandoned.forall(r => not(isChild(r)) or pool.stopped.contains(r))

  val noStoppedRouteeActive =
    pool.routees.foldl(true, (ok, r) => ok and not(pool.stopped.contains(r)))

  val invariant =
    headStaysAlive
      and externalNeverStopped
      and abandonedAllRemoved
      and abandonedChildrenStopped
      and noStoppedRouteeActive

  // [A, B] -> [A, B, A] -> AdjustPoolSize(-1) -> [B], A stopped.
  run duplicateChildShrinkTest =
    initPair
      .then(addA)
      .then(shrinkOne)
      .expect(pool.routees == ["B"] and pool.stopped == Set("A") and pool.headAlive and invariant)

  // [A] -> [A, A, A] -> AdjustPoolSize(-1) -> [], A stopped, head stays alive.
  run singleDuplicatedChildShrinkTest =
    initSingle
      .then(addA)
      .then(addA)
      .then(shrinkOne)
      .expect(pool.routees == [] and pool.stopped == Set("A") and pool.headAlive and invariant)

  // [A, B] -> [A, B, E, E] -> AdjustPoolSize(-1) -> [A, B], E not stopped.
  run duplicateExternalShrinkTest =
    initPair
      .then(addExternal)
      .then(addExternal)
      .then(shrinkOne)
      .expect(pool.routees == ["A", "B"] and pool.stopped == Set() and pool.headAlive and invariant)

  // [A, B] -> [A, B, B] -> AdjustPoolSize(-10) -> [A], B stopped.
  run shrinkClampToOneTest =
    initPair
      .then(addB)
      .then(shrinkTen)
      .expect(pool.routees == ["A"] and pool.stopped == Set("B") and pool.headAlive and invariant)

  // Negative control: pre-#146 positional slice keeps prefix A and skips stopping A.
  run positionalKeepPrefixTest =
    initPositional
      .then(addA)
      .then(shrinkOne)
      .expect(pool.routees == ["A", "B"] and pool.stopped == Set() and not(invariant))

  // Negative control: stopping an abandoned external routee violates externalNeverStopped.
  run stopExternalRouteeTest =
    initStopExternal
      .then(addExternal)
      .then(addExternal)
      .then(shrinkOne)
      .expect(pool.routees == ["A", "B"] and pool.stopped == Set("E") and not(invariant))
}
