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
// The test plugin has three ordered events for one ID, three sorted IDs and
// three changes (revision two deletes). Offset zero denotes no cursor.
// Each page is a separate call. The driver can abandon a pending tag query.
// A later wake cannot deliver rows, even if no destructor acknowledged it.
module persistence_read_journal_port {
  // The last action with its arguments, so that a replay can repeat it.
  type Action = Init | Cancel | Late | Page({ kind: str, low: int, high: int, cap: int })

  var lastAction: Action
  var query: str
  var start: int
  var end: int
  var limit: int
  var firstOffset: int
  var secondOffset: int
  var emitted: int
  var result: str

  action empty(kind: str, count: int): bool = all {
    query' = kind, start' = 0, end' = 0, limit' = 0,
    firstOffset' = 0, secondOffset' = 0, emitted' = count, result' = "idle",
  }

  action init = all { lastAction' = Init, empty("init", 0) }
  action cancel = all { lastAction' = Cancel, empty("cancel", 0) }
  action late = all { query == "cancel", lastAction' = Late, empty("late", 0) }

  // A sequence range includes its lower bound. Other cursors resume after it.
  action page(kind: str, low: int, high: int, cap: int): bool = {
    val lower = if (kind == "id") low else low + 1
    val available = if (high < lower) 0 else high - lower + 1
    val count = if (kind == "invalid") 0 else if (cap < available) cap else available
    all {
      lastAction' = Page({ kind: kind, low: low, high: high, cap: cap }),
      query' = kind, start' = low, end' = high, limit' = cap,
      firstOffset' = if (count > 0) lower else 0,
      secondOffset' = if (count > 1) lower + 1 else 0,
      emitted' = count, result' = if (kind == "invalid") "invalid" else "ok",
    }
  }

  action step = any {
    page("id", 2, 2, 2), page("id", 1, 3, 0),
    page("tag", 0, 3, 1), page("tag", 1, 3, 2), page("tag", 3, 3, 1),
    page("ids", 0, 3, 2), page("ids", 2, 3, 2), page("ids", 3, 3, 2),
    page("changes", 1, 3, 1), page("changes", 2, 3, 2),
    page("invalid", 3, 3, 2), cancel, late,
  }

  val bounded = emitted >= 0 and emitted <= limit and emitted <= 2
  val ordered = if (emitted == 2) secondOffset == firstOffset + 1 and secondOffset <= end else secondOffset == 0
  val cursor = if (emitted == 0) firstOffset == 0 else
    firstOffset <= end and (if (query == "id") firstOffset == start else firstOffset > start)
  val noDelivery = (result != "ok") implies (emitted == 0)
  val invariant = bounded and ordered and cursor and noDelivery

  run rangeTest = init.then(page("id", 2, 2, 2)).expect(firstOffset == 2 and emitted == 1)
    .then(page("id", 1, 3, 0)).expect(emitted == 0)
  run tagTest = init.then(page("tag", 0, 3, 1)).expect(emitted == 1)
    .then(page("tag", 1, 3, 2)).expect(firstOffset == 2 and secondOffset == 3)
    .then(page("tag", 3, 3, 1)).expect(result == "ok" and emitted == 0)
  run idsTest = init.then(page("ids", 0, 3, 2)).expect(firstOffset == 1 and secondOffset == 2)
    .then(page("ids", 2, 3, 2)).expect(firstOffset == 3)
    .then(page("ids", 3, 3, 2)).expect(emitted == 0)
  run changesTest = init.then(page("changes", 1, 3, 1)).expect(firstOffset == 2)
    .then(page("changes", 2, 3, 2)).expect(firstOffset == 3)
  run invalidTest = init.then(page("invalid", 3, 3, 2)).expect(result == "invalid")
  run cancelTest = init.then(cancel).then(late).expect(emitted == 0)
    .then(page("tag", 0, 3, 1)).expect(emitted == 1)
}
