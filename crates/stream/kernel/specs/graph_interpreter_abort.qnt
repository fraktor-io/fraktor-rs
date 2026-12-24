// SPDX-License-Identifier: Apache-2.0
//
// Licensed to the Apache Software Foundation (ASF) under one or more
// license agreements; and to You under the Apache License, version 2.0:
//
//   https://www.apache.org/licenses/LICENSE-2.0
//
// This file is part of the Apache Pekko project, which was derived from Akka.
//
// Copyright (C) 2015-2022 Lightbend Inc. <https://www.lightbend.com>
//
// Licensed under the Apache License, Version 2.0. See LICENSE-APACHE and NOTICE
// at the repository root.
//
// This file has been modified from the Apache Pekko original.

// spec-kind: protocol
// What an abrupt termination does to the stages of one island: `source ~> recover ~> output`.
//
// Pekko v2.0.0: `impl/fusing/ActorGraphInterpreter.scala:887-942` (`tryAbort`), `:259-272`
// (`receiveError`, `onInternalError`) and `impl/fusing/Ops.scala:279-318` (`Recover`).
//
// Deliberate differences from Pekko:
// - `recoverSaw` stands for every stage behind the input: with `recovers` false, `recover` passes
//   the failure on.
// Not here, but in the unit tests of the boundary stages: the upstream's cancellation. In the test
// of the interpreter: the limit of the events that an abort runs.
module graph_interpreter_abort {
  // The input buffer of the island.
  pure val BUFFER = 2

  // The last action with its arguments, so that a replay can repeat it.
  type Action = Init({ boundary: bool, recovers: bool }) | Send | Complete | Ask | Abort

  var lastAction: Action
  // Whether the source runs on another island, so that this one has an input boundary.
  var boundary: bool
  // Whether `recover` replaces the failure with an element, or passes it on.
  var recovers: bool
  var asked: bool
  var buffered: int
  var upstreamDone: bool
  // Whether an abort found the island running.
  var aborted: bool
  // What the replay compares. "failed" came through the stages, "aborted" to the output directly.
  var received: int
  var recoverSaw: bool
  var ends: List[str]
  var stops: int

  val running = stops == 0

  action keep = all { boundary' = boundary, recovers' = recovers }

  action flow(wants: bool, holds: int, done: bool, got: int, end: List[str]): bool = all {
    asked' = wants, buffered' = holds, upstreamDone' = done, received' = got, ends' = end,
    stops' = if (end == List()) 0 else 1, aborted' = false, recoverSaw' = false,
  }

  action begin(outside: bool, replaces: bool): bool = all {
    lastAction' = Init({ boundary: outside, recovers: replaces }), boundary' = outside, recovers' = replaces,
    flow(false, 0, false, 0, List()),
  }

  action init = {
    nondet outside = oneOf(Bool)
    nondet replaces = oneOf(Bool)
    begin(outside, replaces)
  }

  action send: bool = all {
    running, not(upstreamDone), asked or (boundary and buffered < BUFFER), keep, lastAction' = Send,
    if (asked) flow(false, buffered, false, received + 1, List())
    else flow(false, buffered + 1, false, received, List()),
  }

  action complete: bool = all {
    running, not(upstreamDone), keep, lastAction' = Complete,
    flow(asked, buffered, true, received, if (buffered == 0) ["completed"] else List()),
  }

  action ask: bool = all {
    running, not(asked), keep, lastAction' = Ask,
    if (buffered > 0)
      flow(false, buffered - 1, upstreamDone, received + 1,
        if (upstreamDone and buffered == 1) ["completed"] else List())
    else flow(true, 0, upstreamDone, received, List()),
  }

  // What the stages make of the failure of the input. A replacement that the output did not ask for
  // is never delivered.
  def throughStages: List[str] =
    if (not(recovers)) ["failed"] else if (asked) ["completed"] else List()

  // The output fails directly only if no end came through the stages.
  pure def endOutput(end: List[str]): List[str] = if (end == List()) ["aborted"] else end

  def inputFails: bool = boundary

  action abort: bool = all {
    keep, lastAction' = Abort, upstreamDone' = upstreamDone, stops' = 1,
    if (running) all {
      aborted' = true, asked' = false, buffered' = 0,
      recoverSaw' = inputFails,
      received' = received + (if (inputFails and recovers and asked) 1 else 0),
      ends' = endOutput(if (inputFails) throughStages else List()),
    } else all {
      aborted' = aborted, asked' = asked, buffered' = buffered, recoverSaw' = recoverSaw,
      received' = received, ends' = ends,
    },
  }

  action step = any { send, complete, ask, abort }

  // The stages behind an input boundary see the abort, and only they do.
  val stagesSeeTheAbort = recoverSaw == (aborted and boundary)
  val outputEndsOnce = ends.length() == stops
  val invariant = stagesSeeTheAbort and outputEndsOnce

  run failsThroughTheStagesTest = begin(true, false).then(ask).then(send).then(abort)
    .expect(ends == ["failed"] and received == 1)
  run fullBufferIsDroppedTest = begin(true, false).then(send).then(send).then(abort)
    .expect(ends == ["failed"] and received == 0)
  run completedUpstreamTest = begin(true, false).then(send).then(complete).then(abort)
    .expect(ends == ["failed"] and received == 0)
  run recoverReplacesTest = begin(true, true).then(ask).then(abort).expect(ends == ["completed"] and received == 1)
  run recoverWithoutDemandTest = begin(true, true).then(abort).expect(ends == ["aborted"] and received == 0)
  run noInputBoundaryTest = begin(false, true).then(ask).then(abort)
    .expect(ends == ["aborted"] and not(recoverSaw) and received == 0)
  run endedIslandTest = begin(true, true).then(send).then(complete).then(ask).then(abort)
    .expect(ends == ["completed"] and not(recoverSaw))
}
