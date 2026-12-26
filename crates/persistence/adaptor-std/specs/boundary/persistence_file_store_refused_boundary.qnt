// SPDX-License-Identifier: Apache-2.0
// spec-kind: boundary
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

// Contract between a file store and the dispatchers that run its file work, from Apache Pekko v2.0.0:
// - `actor/src/main/scala/org/apache/pekko/dispatch/Dispatcher.scala:103-118`
//   (a dispatcher whose executor rejects a task twice throws, and `Future.apply` of the Scala library turns
//   the throw into a failed `Future`: a refused task is an answer)
// - `persistence/src/main/scala/org/apache/pekko/persistence/journal/leveldb/LeveldbRecovery.scala:36-45`
//   (a journal replay is such a `Future`)
// - `persistence/src/main/scala/org/apache/pekko/persistence/journal/leveldb/LeveldbStore.scala:86-90`
//   (a journal write ends inside the call of the journal actor, so it waits only for the actor's thread)
//
// The contract: once the threads rest, a call is without an answer only while the thread that has to run
// it is busy. It says nothing about which calls a dispatcher can refuse.
module persistence_file_store_refused_rules {
  type Contract = {
    // Some call waited for an answer that no thread was going to give.
    lost: bool,
  }

  pure val fresh: Contract = { lost: false }

  // The threads rest, and `unanswered` calls have no answer. `threadBusy`: the thread that runs them is busy.
  pure def rests(c: Contract, unanswered: int, threadBusy: bool): Contract =
    { lost: c.lost or (unanswered > 0 and not(threadBusy)) }

  pure def contractHolds(c: Contract): bool = not(c.lost)
}
