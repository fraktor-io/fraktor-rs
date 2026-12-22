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
// One call per step. The fixed range contains a deletion marker and two
// writers at the upper bound. Row 3 lies outside the range. A read fault
// occurs after n rows (-1 means success). The persistence_port_future model
// covers polling and interruption.
module persistence_journal_port {
  pure val rows = ["1/A/deleted", "2/A", "2/B"]
  // The last action with its arguments, so that a replay can repeat it.
  type Action = Init | Write | Outage | Highest | Delete | Read({ start: int, count: int, after: int })

  var lastAction: Action
  var offset: int
  var limit: int
  var fault: int
  var rawRows: List[str]
  var prefix: List[str]
  var batchResults: List[str]
  var status: str

  action response(result: str): bool = all {
    offset' = 0, limit' = 0, fault' = -1,
    rawRows' = [], prefix' = [], status' = result,
  }

  action init = all { lastAction' = Init, response("idle"), batchResults' = [] }
  action write = all {
    lastAction' = Write,
    response("written"), batchResults' = ["ok", "rejected", "ok", "ok"],
  }
  action outage = all { lastAction' = Outage, response("unavailable"), batchResults' = [] }
  action highest = all { lastAction' = Highest, response("highest 3"), batchResults' = [] }
  action delete = all { lastAction' = Delete, response("deleted"), batchResults' = [] }

  pure def page(start: int, count: int): List[str] =
    rows.slice(start, if (start + count > rows.length()) rows.length() else start + count)

  action read(start: int, count: int, after: int): bool = all {
    lastAction' = Read({ start: start, count: count, after: after }),
    offset' = start, limit' = count, fault' = after,
    batchResults' = [],
    rawRows' = if (after < 0) page(start, count) else [],
    prefix' = if (after < 0) [] else page(start, after),
    status' = if (after < 0) "page" else "io failure",
  }

  action step = any {
    write, outage, highest, delete,
    read(0, 2, -1), read(2, 2, -1), read(3, 2, -1), read(0, 0, -1),
    read(0, 2, 0), read(2, 1, 1),
  }

  val bounded = rawRows.length() + prefix.length() <= limit
  val preservesTie = (status == "page" and offset == 2) implies rawRows == ["2/B"]
  val preservesPrefix = (fault == 1) implies prefix == ["2/B"]
  val orderedDecisions = if (status == "written")
    batchResults == ["ok", "rejected", "ok", "ok"] else batchResults == []
  val failureIsDistinct = (fault >= 0) == (status == "io failure")
  val invariant = bounded and preservesTie and preservesPrefix and orderedDecisions and failureIsDistinct

  run writeTest = init.then(write).expect(orderedDecisions)
    .then(outage).expect(status == "unavailable" and batchResults == [])
  run metadataTest = init.then(delete).then(highest).expect(status == "highest 3")
  run pagesTest = init.then(read(0, 2, -1)).expect(rawRows == ["1/A/deleted", "2/A"])
    .then(read(2, 2, -1)).expect(preservesTie)
    .then(read(3, 2, -1)).expect(rawRows == [])
  run zeroTest = init.then(read(0, 0, -1)).expect(rawRows == [] and status == "page")
  run emptyFailureTest = init.then(read(0, 2, 0)).expect(prefix == [] and status == "io failure")
  run prefixTest = init.then(read(0, 2, -1)).then(read(2, 1, 1))
    .expect(preservesPrefix and status == "io failure")
}
