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
// What a watcher promises when a remote node is declared dead: it is a subscriber of the topic
// exactly while a remote reference watches it or is watched by it, each of its watches ends with
// at most one `Terminated`, and it tells no watcher on the dead node that it has ended.
//
// Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f
// impl: actor/src/main/scala/org/apache/pekko/actor/dungeon/DeathWatch.scala:36-264, actor/src/main/scala/org/apache/pekko/actor/ActorRef.scala:868-1110, actor/src/main/scala/org/apache/pekko/event/AddressTerminatedTopic.scala:51-71
// spec: actor-tests/src/test/scala/org/apache/pekko/event/AddressTerminatedTopicBenchSpec.scala:39-64
// Differences: none.
module address_terminated_rules {
  // `owed` counts the watches of the remote reference that may still give a `Terminated`.
  // fraktor-added: what a watcher shows outside.
  type Contract = { remote: bool, subscribed: bool, owed: int, isFarDead: bool, isBroken: bool }

  // fraktor-added: a watcher without a watch.
  pure val initial: Contract = { remote: false, subscribed: false, owed: 0, isFarDead: false, isBroken: false }

  // Whether there are remote references now, and whether the topic has the watcher.
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/actor/dungeon/DeathWatch.scala:236-260
  pure def refers(c: Contract, remote: bool, subscribed: bool): Contract =
    { ...c, remote: remote, subscribed: subscribed }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/actor/dungeon/DeathWatch.scala:36-50
  pure def watches(c: Contract): Contract = { ...c, owed: c.owed + 1 }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/actor/dungeon/DeathWatch.scala:68-80
  pure def unwatches(c: Contract): Contract = { ...c, owed: 0 }

  // The end of a watch by a dead node. Only that of a child is confirmed.
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/actor/dungeon/DeathWatch.scala:224-233
  pure def reports(c: Contract, isChild: bool, confirmed: bool): Contract =
    { ...c, isBroken: c.isBroken or confirmed != isChild }

  // An actor gets a `Terminated` for one watch.
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/actor/dungeon/DeathWatch.scala:82-95
  pure def tellsActor(c: Contract): Contract =
    { ...c, owed: c.owed - 1, isBroken: c.isBroken or c.owed == 0 }

  // A function reference goes on watching until it unwatches.
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/actor/ActorRef.scala:1032-1047
  pure def tellsFunction(c: Contract): Contract = { ...c, isBroken: c.isBroken or c.owed == 0 }

  // The node of the remote reference is dead, and so is the watcher there.
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/actor/dungeon/DeathWatch.scala:219-222
  pure def farDies(c: Contract): Contract = { ...c, isFarDead: true }

  // fraktor-added: the remote reference watches, so its node is there.
  pure def farWatches(c: Contract): Contract = { ...c, isFarDead: false }

  // The watcher ends and tells those who watch it.
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/actor/dungeon/DeathWatch.scala:134-164
  pure def ends(c: Contract, tellsFar: bool): Contract =
    { ...c, owed: 0, isBroken: c.isBroken or (tellsFar and c.isFarDead) }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/actor/dungeon/DeathWatch.scala:236-260
  pure def contractHolds(c: Contract): bool = and {
    c.subscribed == c.remote,
    not(c.isBroken),
  }
}
