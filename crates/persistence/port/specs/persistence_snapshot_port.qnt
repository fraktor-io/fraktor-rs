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
// A store starts with 2@10 and 2@20 for one ID. Saving adds 3@30.
// Each call observes the result and remaining records. The owner retains a timed-out load
// and finishes it while the second load is pending. Only the second result belongs to restart.
// Actor recovery and backend durability are outside this interface.
module persistence_snapshot_port {
  type Rows = { early: bool, late: bool, saved: bool }
  // The last action with its arguments, so that a replay can repeat it.
  type Action = Init | Save | Exact | Sequence | Criteria | Load({ which: str }) | Timeout | Restart

  var lastAction: Action
  var rows: Rows
  var result: str
  var request: str
  var accepted: bool

  pure def newest(r: Rows): str =
    if (r.saved) "3@30" else if (r.late) "2@20" else if (r.early) "2@10" else "missing"

  pure def selected(r: Rows, which: str): str =
    if (which == "fault") "io failure"
    else if (which == "none") "missing"
    else if (which == "bounded") (if (r.late) "2@20" else "missing")
    else newest(r)

  action observe(nextRows: Rows, op: str, output: str): bool = all {
    rows' = nextRows, request' = op, result' = output, accepted' = false,
  }

  action init = all {
    lastAction' = Init, observe({ early: true, late: true, saved: false }, "init", "idle"),
  }
  action save = all { not(rows.saved), lastAction' = Save, observe(rows.with("saved", true), "save", "ok") }
  action exact = all {
    lastAction' = Exact, observe(rows.with("late", false), "exact", "ok"),
  }
  action sequence = all {
    lastAction' = Sequence, observe(rows.with("early", false).with("late", false), "sequence", "ok"),
  }
  // Inclusive sequence 2..3 and time 20..30.
  action criteria = all {
    lastAction' = Criteria, observe(rows.with("late", false).with("saved", false), "criteria", "ok"),
  }
  action load(which: str): bool = all {
    lastAction' = Load({ which: which }), observe(rows, which, selected(rows, which)),
  }
  action timeout = all { request == "init", lastAction' = Timeout, observe(rows, "timeout", "interrupted") }
  action restart = all {
    request == "timeout",
    lastAction' = Restart,
    rows' = rows, request' = "restart", result' = "missing", accepted' = false,
  }

  action step = any {
    restart,
    all {
      request != "timeout",
      any {
        save, exact, sequence, criteria, timeout,
        load("latest"), load("bounded"), load("none"), load("fault"),
      },
    },
  }

  val failureIsDistinct = (request == "fault") == (result == "io failure")
  val newestMatch = (request == "latest") implies (result == newest(rows))
  val boundedMatch = (request == "bounded") implies (result == (if (rows.late) "2@20" else "missing"))
  val removedMatches = (request == "criteria") implies (not(rows.late) and not(rows.saved))
  val noStaleResult = (request == "restart") implies (not(accepted) and result == "missing")
  val invariant = failureIsDistinct and newestMatch and boundedMatch and removedMatches and noStaleResult

  run newestTest = init.then(load("latest")).expect(result == "2@20")
    .then(save).then(load("latest")).expect(result == "3@30")
    .then(load("bounded")).expect(result == "2@20")
  run exactTest = init.then(exact).then(load("bounded")).expect(result == "missing")
    .then(load("latest")).expect(result == "2@10")
  run sequenceTest = init.then(sequence).then(load("latest")).expect(result == "missing")
  run criteriaTest = init.then(save).then(criteria).then(load("latest")).expect(result == "2@10")
  run failureTest = init.then(load("none")).expect(result == "missing")
    .then(load("fault")).expect(result == "io failure")
  run restartTest = init.then(timeout).then(restart).expect(noStaleResult)
}
