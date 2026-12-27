// SPDX-License-Identifier: Apache-2.0
// spec-kind: boundary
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
//
// What a cell that watches on the thread of its caller promises: the watch is in place when the call
// returns. So nobody finds a pool whose first routees are not watched or whose start is not over, a pool that does not start leaves no
// notices behind, whenever its routees end, and a watch that conflicts with `watchWith` fails the caller
// and not the actor.
//
// Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f
// impl: actor/src/main/scala/org/apache/pekko/routing/RoutedActorCell.scala:69-73, actor/src/main/scala/org/apache/pekko/routing/RoutedActorCell.scala:114-130, actor/src/main/scala/org/apache/pekko/actor/RepointableActorRef.scala:112-134, actor/src/main/scala/org/apache/pekko/actor/RepointableActorRef.scala:292-303, actor/src/main/scala/org/apache/pekko/actor/dungeon/Children.scala:316-348, actor/src/main/scala/org/apache/pekko/actor/dungeon/DeathWatch.scala:36-80, actor/src/main/scala/org/apache/pekko/actor/dungeon/DeathWatch.scala:126-132, testkit/src/main/scala/org/apache/pekko/testkit/TestActorRef.scala:142, testkit/src/main/scala/org/apache/pekko/testkit/TestActorRef.scala:151
// spec: actor-tests/src/test/scala/org/apache/pekko/actor/DeathWatchSpec.scala:256-302
// Differences: none.
module pool_cell_watch_rules {
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/actor/dungeon/DeathWatch.scala:36-50
  // What has gone wrong so far.
  type Contract = {
    // Others found a pool whose routees were not watched, or whose start was not over.
    foundUnready: bool,
    // An actor ended before the watch that was asked for had reached it.
    missedEnd: bool,
    // Notices of routees that reached the dead letters, because the head never ran.
    strayNotices: int,
    // Messages to a starting pool that went to the dead letters.
    lostMessages: int,
    // Direct calls that returned before the subject knew of them.
    lateCalls: int,
    // Failures of the watching actor by a call of somebody else.
    watcherFailures: int,
  }

  // fraktor-added: nothing has gone wrong yet.
  pure val initial: Contract = {
    foundUnready: false,
    missedEnd: false,
    strayNotices: 0,
    lostMessages: 0,
    lateCalls: 0,
    watcherFailures: 0,
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/routing/RoutedActorCell.scala:114-130
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/actor/dungeon/Children.scala:321-348
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/actor/RepointableActorRef.scala:130-131
  // The pool can be found or not. `ready`: its routees are watched, its head has started and what it kept is routed.
  pure def poolSeen(c: Contract, found: bool, ready: bool): Contract =
    { ...c, foundUnready: c.foundUnready or (found and not(ready)) }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/actor/dungeon/DeathWatch.scala:134-143
  // An actor ended that its watcher asked to watch. `reached`: the watch had reached it.
  pure def ended(c: Contract, reached: bool): Contract = { ...c, missedEnd: c.missedEnd or not(reached) }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/actor/RepointableActorRef.scala:292-303
  // `notices` of the routees of a pool that did not start reached the dead letters.
  pure def noticesLeft(c: Contract, notices: int): Contract = { ...c, strayNotices: c.strayNotices + notices }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/actor/RepointableActorRef.scala:224-250
  pure def messageLost(c: Contract): Contract = { ...c, lostMessages: c.lostMessages + 1 }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f testkit/src/main/scala/org/apache/pekko/testkit/TestActorRef.scala:142-151
  // A direct call returned. `inPlace`: the subject knows what the call asked for.
  pure def returned(c: Contract, inPlace: bool): Contract =
    if (inPlace) c else { ...c, lateCalls: c.lateCalls + 1 }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/actor/dungeon/DeathWatch.scala:126-132
  pure def watcherFailed(c: Contract): Contract = { ...c, watcherFailures: c.watcherFailures + 1 }

  // fraktor-added: nothing has gone wrong.
  pure def contractHolds(c: Contract): bool = c == initial
}
