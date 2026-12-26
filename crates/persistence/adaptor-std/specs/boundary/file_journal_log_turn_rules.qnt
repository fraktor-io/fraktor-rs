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

// What the turns for the logs of a `FileJournal` promise to callers that overlap their writes and deletes:
// no change of a log runs next to another change of it, and none waits for a log that nobody changes.
//
// The journal actor of Pekko makes one change after the other (`LeveldbStore.scala:86-151`), so its store
// needs no turns. `JournalPort` lets callers without an actor overlap their calls (#3062).
//
// Pekko: no counterpart.
module file_journal_log_turn_rules {
  // fraktor-added: the two broken promises, kept once they are broken.
  type Contract = {
    // A change ran while another one had the turn of the same log.
    overlapped: bool,
    // A change waited for a log that nobody was changing, once the threads rested.
    stranded: bool,
  }

  // fraktor-added: no promise is broken yet.
  pure val initial: Contract = { overlapped: false, stranded: false }

  // fraktor-added: a change of a log runs. `held`: another change has the turn of that log.
  pure def runs(c: Contract, held: bool): Contract = { ...c, overlapped: c.overlapped or held }

  // fraktor-added: the threads rest, and `waiting` changes of a log have not run. `held`: another change has its turn.
  pure def rests(c: Contract, held: bool, waiting: int): Contract =
    { ...c, stranded: c.stranded or (waiting > 0 and not(held)) }

  // fraktor-added: both promises are kept.
  pure def contractHolds(c: Contract): bool = not(c.overlapped) and not(c.stranded)
}
