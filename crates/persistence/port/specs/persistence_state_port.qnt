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

// spec-kind: interface
// One ID, one completed call per step. The test store records a tombstone
// at the next revision on deletion. A proposal of -1 means unchecked delete.
// The port forwards this choice. Storage policy and scheduling are external.
module persistence_state_port {
  // The last action with its arguments, so that a replay can repeat it.
  type Action = Init | Read | Upsert({ rev: int, value: str }) | Delete({ rev: int })

  var lastAction: Action
  var revision: int
  var tag: str
  var result: str
  var proposed: int
  var inputTag: str
  var expected: int

  action init = all {
    lastAction' = Init,
    revision' = 0, tag' = "", result' = "idle",
    proposed' = 0, inputTag' = "", expected' = 0,
  }

  action read = all {
    lastAction' = Read,
    revision' = revision, tag' = tag,
    result' = if (tag != "") "found" else if (revision == 0) "missing" else "deleted",
    proposed' = 0, inputTag' = "", expected' = 0,
  }

  action change(rev: int, value: str, allowed: bool): bool = all {
    proposed' = rev, inputTag' = value,
    revision' = if (allowed) revision + 1 else revision,
    tag' = if (allowed) value else tag,
    result' = if (allowed) "ok" else "conflict",
    expected' = if (allowed) 0 else revision + 1,
  }

  action upsert(rev: int, value: str): bool = all {
    lastAction' = Upsert({ rev: rev, value: value }),
    change(rev, value, rev == revision + 1),
  }

  action delete(rev: int): bool = all {
    lastAction' = Delete({ rev: rev }),
    change(rev, "", rev == -1 or rev == revision + 1),
  }

  action step = any {
    read, upsert(1, "red"), upsert(1, "blue"), upsert(2, "blue"), upsert(3, "red"),
    delete(1), delete(2), delete(-1),
  }

  val conflictPreservesRevision = (result == "conflict") implies
    (expected == revision + 1 and proposed != expected and proposed != -1)
  val storesTag = (result == "ok") implies (tag == inputTag)
  val retainedRevision = (result == "deleted") implies (revision > 0 and tag == "")
  val absentOnlyAtZero = (result == "missing") implies (revision == 0 and tag == "")
  val writesNext = (result == "ok" and proposed != -1) implies (revision == proposed)
  val invariant = conflictPreservesRevision and storesTag and retainedRevision and absentOnlyAtZero and writesNext

  run taggedTest = init.then(read).expect(result == "missing")
    .then(upsert(1, "red")).then(upsert(2, "blue")).then(read)
    .expect(result == "found" and tag == "blue" and revision == 2)
  run staleTest = init.then(upsert(1, "red")).then(upsert(1, "blue"))
    .expect(result == "conflict" and expected == 2).then(read).expect(tag == "red" and revision == 1)
  run gapTest = init.then(upsert(2, "blue")).expect(result == "conflict" and expected == 1)
    .then(read).expect(result == "missing")
  run checkedTest = init.then(upsert(1, "red")).then(delete(1))
    .expect(result == "conflict" and tag == "red").then(delete(2)).then(read)
    .expect(result == "deleted" and revision == 2)
  run uncheckedTest = init.then(upsert(1, "red")).then(delete(-1)).then(read)
    .expect(result == "deleted" and revision == 2)
  run recreateTest = init.then(upsert(1, "red")).then(delete(2))
    .then(upsert(1, "blue")).expect(result == "conflict" and expected == 3)
    .then(upsert(3, "red")).then(read).expect(result == "found" and revision == 3)
}
