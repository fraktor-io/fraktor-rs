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
// Contract between a file store and the dispatchers that run its file work: once the threads rest, a call
// is without an answer only while the thread that has to run it is busy. It says nothing about which calls
// a dispatcher can refuse.
//
// Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f
// impl: actor/src/main/scala/org/apache/pekko/dispatch/Dispatcher.scala:103-118, persistence/src/main/scala/org/apache/pekko/persistence/journal/leveldb/LeveldbRecovery.scala:36-45, persistence/src/main/scala/org/apache/pekko/persistence/journal/leveldb/LeveldbStore.scala:86-90
// spec: no counterpart.
// Differences: none.
//
// A dispatcher whose executor rejects a task twice throws, and `Future.apply` of the Scala library turns the
// throw into a failed `Future`: a refused task is an answer. A journal replay is such a `Future`. A journal
// write ends inside the call of the journal actor, so it waits only for the actor's thread.
module persistence_file_store_refused_rules {
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/dispatch/Dispatcher.scala:103-118
  // `lost`: some call waited for an answer that no thread was going to give.
  type Contract = { lost: bool }

  // fraktor-added: no call yet.
  pure val initial: Contract = { lost: false }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/dispatch/Dispatcher.scala:103-118
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f persistence/src/main/scala/org/apache/pekko/persistence/journal/leveldb/LeveldbStore.scala:86-90
  // The threads rest, and `unanswered` calls have no answer. `threadBusy`: the thread that runs them is busy.
  pure def rests(c: Contract, unanswered: int, threadBusy: bool): Contract =
    { lost: c.lost or (unanswered > 0 and not(threadBusy)) }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/dispatch/Dispatcher.scala:103-118
  pure def contractHolds(c: Contract): bool = not(c.lost)
}
