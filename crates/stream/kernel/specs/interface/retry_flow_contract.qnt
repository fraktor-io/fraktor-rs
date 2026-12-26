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
// What the four neighbours of the coordinator of `RetryFlow.withBackoff` see: the sender, the
// receiver, and the inner flow with its input and its output.
//
// Pekko v2.0.0 (commit 9fbd2283b1cf701c90a1223bf621942c191db61f):
//   - tests: stream-tests/src/test/scala/org/apache/pekko/stream/scaladsl/RetryFlowSpec.scala
//   - coordinator: stream/src/main/scala/org/apache/pekko/stream/impl/RetryFlowCoordinator.scala:45-161
//   - wait before a retry: actor/src/main/scala/org/apache/pekko/pattern/RetrySupport.scala:404-415
//
// The receiver and the input of the inner flow always ask for more. One unit of time is `minBackoff`,
// and the random factor is 0. Not covered: a cancellation of the input of the inner flow for a failure.
module retry_flow {
  pure val MAX_RETRIES = 2
  pure val MAX_WAIT = 4
  pure val MOST_ELEMENTS = 2

  type Action =
    | Begin
    | SenderGives
    | SenderCompletes
    | SenderFails
    | InnerAnswers
    | InnerAnswersForRetry
    | InnerCompletes
    | InnerFails
    | InnerLeaves
    | ReceiverLeaves
    | TimePasses
    | Idle

  type Seen = {
    asked: bool,
    // "sending", "completed" or "failed" by itself, or "cancelled".
    sender: str,
    // How many elements the inner flow has got.
    pushed: int,
    // The input of the inner flow: "open", "left" by itself, or it has got "completed" or "failed".
    input: str,
    // Its output: "open", "completed" or "failed" by itself, or "cancelled".
    output: str,
    results: int,
    // "receiving", "left" by itself, or it has got "completed" or "failed".
    receiver: str,
  }

  type World = {
    seen: Seen,
    over: bool,
    inProgress: bool,
    retryNo: int,
    // Time until the retry, or 0.
    toWait: int,
    // For the invariants.
    given: int,
    waited: int,
    earlyRetry: bool,
    droppedAtCompletion: bool,
  }

  var lastAction: Action
  var w: World

  // RetrySupport.scala:404-415
  pure def waitBefore(retryNo: int): int = if (retryNo == 0) 1 else if (retryNo == 1) 2 else MAX_WAIT

  // completeStage, cancelStage and failStage close whatever is still open.
  pure def stopped(x: World, how: str): World = { ...x, over: true, toWait: 0,
    seen: { ...x.seen, asked: false,
      sender: if (x.seen.sender == "sending") "cancelled" else x.seen.sender,
      input: if (x.seen.input == "open") how else x.seen.input,
      output: if (x.seen.output == "open") "cancelled" else x.seen.output,
      receiver: if (x.seen.receiver == "receiving") how else x.seen.receiver } }

  // RetryFlowCoordinator.scala:70-75
  pure def gave(x: World): World = { ...x, given: x.given + 1, inProgress: true, retryNo: 0,
    seen: { ...x.seen, asked: false, pushed: x.seen.pushed + 1 } }

  // RetryFlowCoordinator.scala:77-80
  pure def senderCompleted(x: World): World = {
    val y = { ...x, seen: { ...x.seen, sender: "completed", asked: false } }
    if (not(x.inProgress)) stopped(y, "completed") else y
  }

  // RetryFlowCoordinator.scala:136-144
  pure def passedOn(x: World): World = {
    val y = { ...x, inProgress: false, seen: { ...x.seen, results: x.seen.results + 1 } }
    if (x.seen.sender == "completed") stopped(y, "completed")
    else { ...y, seen: { ...y.seen, asked: x.seen.input == "open" } }
  }

  // RetryFlowCoordinator.scala:146-152
  pure def planned(x: World): World =
    { ...x, retryNo: x.retryNo + 1, toWait: waitBefore(x.retryNo), waited: 0 }

  // RetryFlowCoordinator.scala:108-122
  pure def answered(x: World, again: bool): World =
    if (not(x.inProgress)) stopped(x, "failed")
    else if (again and x.retryNo != MAX_RETRIES) planned(x)
    else passedOn(x)

  // RetryFlowCoordinator.scala:91-98
  pure def innerLeft(x: World): World = {
    val y = { ...x, seen: { ...x.seen, input: "left", asked: false } }
    if (not(x.inProgress)) stopped(y, "completed") else y
  }

  // RetryFlowCoordinator.scala:154. Without an element, or with a closed port, the handler throws.
  pure def retried(x: World): World =
    if (not(x.inProgress) or x.seen.input != "open") stopped(x, "failed")
    else { ...x, seen: { ...x.seen, pushed: x.seen.pushed + 1 },
      earlyRetry: x.earlyRetry or x.waited < x.retryNo }

  pure def later(x: World): World = {
    val y = { ...x, waited: x.waited + 1, toWait: if (x.toWait > 0) x.toWait - 1 else 0 }
    if (x.toWait == 1) retried(y) else y
  }

  action begin: bool = all {
    lastAction' = Begin,
    w' = {
      seen: { asked: true, sender: "sending", pushed: 0, input: "open", output: "open", results: 0,
        receiver: "receiving" },
      over: false, inProgress: false, retryNo: 0, toWait: 0, given: 0, waited: 0,
      earlyRetry: false, droppedAtCompletion: false,
    },
  }

  action init = begin

  action goesTo(taken: Action, after: World): bool = all { lastAction' = taken, w' = after }

  action senderGives = all { w.seen.asked, w.given < MOST_ELEMENTS, goesTo(SenderGives, gave(w)) }
  action senderCompletes = all {
    w.seen.sender == "sending",
    val after = senderCompleted(w)
    goesTo(SenderCompletes, { ...after, droppedAtCompletion: after.over and after.inProgress }),
  }
  action senderFails = all {
    w.seen.sender == "sending",
    goesTo(SenderFails, stopped({ ...w, seen: { ...w.seen, sender: "failed" } }, "failed")),
  }
  action innerAnswers = all { not(w.over), goesTo(InnerAnswers, answered(w, false)) }
  action innerAnswersForRetry = all {
    not(w.over), goesTo(InnerAnswersForRetry, answered(w, true)),
  }
  action innerCompletes = all {
    not(w.over), goesTo(InnerCompletes, stopped({ ...w, seen: { ...w.seen, output: "completed" } }, "completed")),
  }
  action innerFails = all {
    not(w.over), goesTo(InnerFails, stopped({ ...w, seen: { ...w.seen, output: "failed" } }, "failed")),
  }
  action innerLeaves = all { not(w.over), w.seen.input == "open", goesTo(InnerLeaves, innerLeft(w)) }
  action receiverLeaves = all {
    not(w.over),
    goesTo(ReceiverLeaves, stopped({ ...w, seen: { ...w.seen, receiver: "left" } }, "completed")),
  }
  action timePasses = all { w.toWait > 0, goesTo(TimePasses, later(w)) }
  action idle = goesTo(Idle, w)

  action step: bool = any {
    senderGives, senderCompletes, senderFails, innerAnswers, innerAnswersForRetry, innerCompletes,
    innerFails, innerLeaves, receiverLeaves, timePasses, idle,
  }

  // --- Invariants ---

  val retriesHold = w.retryNo <= MAX_RETRIES
  val oneAtATime = w.seen.asked implies not(w.inProgress)
  val oneResultForEachElement = w.given == w.seen.results + (if (w.inProgress) 1 else 0)
  val completionWaitsForTheResult = not(w.droppedAtCompletion)
  // The n-th retry waits at least n times as long as the first.
  val retriesWait = not(w.earlyRetry)

  val invariant = and {
    retriesHold,
    oneAtATime,
    oneResultForEachElement,
    completionWaitsForTheResult,
    retriesWait,
  }

  // --- Runs ---

  // RetryFlowSpec.scala:74-86
  run elementsGoThroughTest =
    begin.then(senderGives).then(innerAnswers).then(senderGives).then(innerAnswers).then(senderCompletes)
      .expect(w.seen.results == 2 and w.seen.pushed == 2 and w.seen.receiver == "completed")

  // RetryFlowSpec.scala:118-143 and :271-306
  run retriesEndAtTheLimitTest =
    begin.then(senderGives)
      .then(innerAnswersForRetry).then(timePasses).expect(w.seen.pushed == 2)
      .then(innerAnswersForRetry).then(timePasses).expect(w.seen.pushed == 2)
      .then(timePasses).expect(w.seen.pushed == 3)
      .then(innerAnswersForRetry)
      .expect(w.seen.results == 1 and w.seen.asked)

  // RetryFlowSpec.scala:436-449, RetryFlowCoordinator.scala:77-80 and :139-140
  run completionWaitsForTheRetryTest =
    begin.then(senderGives).then(innerAnswersForRetry).then(senderCompletes)
      .expect(w.seen.receiver == "receiving")
      .then(timePasses).then(innerAnswers)
      .expect(w.seen.results == 1 and w.seen.receiver == "completed" and w.seen.input == "completed")

  // RetryFlowSpec.scala:309-333 and :383-395
  run failuresGoThroughAtOnceTest =
    begin.then(senderGives).then(senderFails)
      .expect(w.seen.receiver == "failed" and w.seen.input == "failed" and w.seen.results == 0)

  // RetryFlowSpec.scala:498-514
  run unexpectedAnswerFailsTest =
    begin.then(senderGives).then(innerAnswers).then(innerAnswers)
      .expect(w.seen.receiver == "failed" and w.seen.sender == "cancelled")

  // An answer during the wait takes the element that the retry needs.
  run answerDuringTheWaitFailsTheRetryTest =
    begin.then(senderGives).then(innerAnswersForRetry).then(innerAnswers).then(timePasses)
      .expect(w.seen.results == 1 and w.seen.receiver == "failed")

  // RetryFlowSpec.scala:347-360 and :397-409
  run innerFailureFailsTest =
    begin.then(senderGives).then(innerFails)
      .expect(w.seen.receiver == "failed" and w.seen.sender == "cancelled")

  run innerCompletionCompletesTest =
    begin.then(senderGives).then(innerCompletes)
      .expect(w.seen.receiver == "completed" and w.seen.sender == "cancelled")

  // RetryFlowCoordinator.scala:95-97
  run leavingInnerFlowStillAnswersTest =
    begin.then(senderGives).then(innerLeaves)
      .expect(not(w.over))
      .then(innerAnswers)
      .expect(w.seen.results == 1 and not(w.seen.asked))
      .then(innerCompletes)
      .expect(w.seen.receiver == "completed")

  run retryForAnInnerFlowThatLeftFailsTest =
    begin.then(senderGives).then(innerLeaves).then(innerAnswersForRetry).then(timePasses)
      .expect(w.seen.receiver == "failed")

  // RetryFlowSpec.scala:369-374
  run idleInnerFlowLeavesTest = begin.then(innerLeaves).expect(w.seen.receiver == "completed")

  // RetryFlowSpec.scala:411-421
  run receiverLeavesTest =
    begin.then(senderGives).then(receiverLeaves)
      .expect(w.seen.sender == "cancelled" and w.seen.input == "completed" and w.seen.output == "cancelled")
}
