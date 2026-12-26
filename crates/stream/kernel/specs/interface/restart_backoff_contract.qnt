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
// What the users of `RestartSource`, `RestartFlow` and `RestartSink` see: the sender before the
// operator, the receiver behind it, and the stream that the operator wraps.
//
// Pekko v2.0.0 (commit 9fbd2283b1cf701c90a1223bf621942c191db61f):
//   - tests: stream-tests/src/test/scala/org/apache/pekko/stream/scaladsl/RestartSpec.scala
//     :66-395 (source), :398-663 (sink), :729-1027 (flow)
//   - settings: stream/src/main/scala/org/apache/pekko/stream/RestartSettings.scala:25-148
//   - source: stream/.../scaladsl/RestartSource.scala:46-95, sink: RestartSink.scala:49-73
//   - flow and the shared logic: stream/.../scaladsl/RestartFlow.scala:86-143,148-332,346-384
//   - wait before a restart: actor/src/main/scala/org/apache/pekko/pattern/RetrySupport.scala:404-415
//
// One unit of time is the delay of a cancellation in a flow (`RestartWithBackoffFlow.Delay`).
// The random factor is 0, as in all but one of the tests. Not covered: the log of a restart.
module restart_backoff {
  pure val MIN_WAIT = 2
  pure val MAX_WAIT = 5
  // `maxRestartsWithin`
  pure val WITHIN = 3
  pure val CANCEL_DELAY = 1
  pure val MOST_STREAMS = 4
  pure val MOST_ELEMENTS = 3

  // `limit` is `maxRestarts`; no count ever equals -1, so it stands for "no limit".
  type Settings = { kind: str, onlyOnFailures: bool, limit: int }

  type Action =
    | Begin(Settings)
    | SenderGives
    | SenderCompletes
    | SenderFails
    | ReceiverAsks
    | ReceiverLeaves
    | WrappedAsks
    | WrappedGives
    | WrappedCompletes
    | WrappedFails
    | WrappedFailsForGood
    | WrappedCancels
    | WrappedCancelsForGood
    | TimePasses
    | Idle

  // What the users see. A side that the kind does not have is "none".
  type Seen = {
    // How many streams the factory has made.
    made: int,
    // The sender: "sending", "completed" or "failed" by itself, or "cancelled".
    sender: str,
    // The sender may give an element.
    asked: bool,
    // The receiver: "receiving", "left" by itself, or it has got "completed" or "failed".
    receiver: str,
    received: int,
    // The input of the newest wrapped stream: "open", "left" by itself, or it has got "completed" or
    // "failed".
    input: str,
    taken: int,
    // Its output: "open", "ended" by itself, or "cancelled".
    output: str,
    // The wrapped stream may give an element.
    wanted: bool,
  }

  type World = {
    settings: Settings,
    seen: Seen,
    // "running", "waiting" for the restart, or "over".
    phase: str,
    restarts: int,
    // Time since the newest stream was started, counted up to `WITHIN + 1`.
    age: int,
    waited: int,
    toWait: int,
    // The wrapped stream has asked for an element and has none yet.
    hungry: bool,
    // An element that came when the wrapped stream had not asked for it.
    held: bool,
    // Time until the operator hears of a cancellation, or 0.
    leaving: int,
    leavingForGood: bool,
    given: int,
    lost: int,
    sinceLeft: int,
    cancelledAfter: int,
    // For the invariants: how the last wait ended, the age when the limit stopped the operator, the
    // number of streams when a user ended the operator, and the restarts without a failure.
    earlyStart: bool,
    gaveUpAt: int,
    madeAtTheEnd: int,
    unfailedRestarts: int,
  }

  var lastAction: Action
  var w: World

  pure def least(a: int, b: int): int = if (a < b) a else b

  // RetrySupport.scala:404-415
  pure def waitBefore(restarts: int): int =
    if (restarts == 0) MIN_WAIT else if (restarts == 1) least(2 * MIN_WAIT, MAX_WAIT) else MAX_WAIT

  // RestartFlow.scala:155, set at :197, :292 and :296
  pure def finishing(x: World): bool =
    x.seen.sender.in(Set("completed", "failed")) or x.seen.receiver == "left"

  // RestartFlow.scala:307-310
  pure def forgiven(x: World): World = if (x.age > WITHIN) { ...x, restarts: 0 } else x

  // RestartFlow.scala:311
  pure def atTheLimit(x: World): bool = x.restarts == x.settings.limit

  // The wrapped stream sees a demand that the receiver still has (:109, RestartSource.scala:87).
  pure def withDemand(x: World, wants: bool): World =
    { ...x, seen: { ...x.seen, wanted: wants and x.seen.output == "open" } }

  // preStart and onTimer, RestartFlow.scala:325-331
  pure def started(x: World, wants: bool): World =
    withDemand({
      ...x, phase: "running", age: 0, toWait: 0, hungry: false, sinceLeft: 0,
      seen: { ...x.seen, made: x.seen.made + 1,
        input: if (x.settings.kind == "source") "none" else "open",
        output: if (x.settings.kind == "sink") "none" else "open" },
      earlyStart: x.earlyStart or x.waited < least(x.restarts * MIN_WAIT, MAX_WAIT),
    }, wants)

  // The stage stops when neither side is open any more.
  pure def closedIfDone(x: World): World =
    if (x.seen.sender == "sending" or x.seen.receiver == "receiving") x
    else { ...x, phase: "over", leaving: 0,
      seen: { ...x.seen, output: if (x.seen.output == "open") "cancelled" else x.seen.output, wanted: false } }

  // scheduleRestartTimer and backoff, RestartFlow.scala:315-322 and :121-140
  pure def restarting(x: World, failed: bool): World = {
    ...x, phase: "waiting", waited: 0, toWait: waitBefore(x.restarts), restarts: x.restarts + 1,
    leaving: 0, hungry: false,
    unfailedRestarts: x.unfailedRestarts + (if (failed) 0 else 1),
    seen: { ...x.seen,
      input: if (x.seen.input == "open") "completed" else x.seen.input,
      output: if (x.seen.output == "open") "cancelled" else x.seen.output,
      wanted: false },
  }

  // The operator goes on only if nothing forbids it.
  pure def goesOn(x: World, forbidden: bool): bool =
    not(finishing(x)) and not(forbidden) and not(atTheLimit(forgiven(x)))

  // What the operator has counted when it does not go on.
  pure def gaveUp(x: World, forbidden: bool): World =
    if (finishing(x)) x
    else if (forbidden) forgiven(x)
    else { ...forgiven(x), gaveUpAt: x.age }

  pure def receiverGets(x: World, end: str): World = closedIfDone({ ...x,
    seen: { ...x.seen, receiver: if (x.seen.receiver == "receiving") end else x.seen.receiver, wanted: false } })

  pure def senderIsCancelled(x: World): World = closedIfDone({ ...x,
    lost: x.lost + (if (x.held) 1 else 0), held: false,
    seen: { ...x.seen, sender: if (x.seen.sender == "sending") "cancelled" else x.seen.sender, asked: false } })

  // onUpstreamFinish and onUpstreamFailure of the inner inlet, RestartFlow.scala:180-203
  pure def outputEnded(x: World, failed: bool, forGood: bool): World = {
    val ended = { ...x, seen: { ...x.seen, output: "ended" } }
    val forbidden = if (failed) forGood else x.settings.onlyOnFailures
    if (goesOn(ended, forbidden)) restarting(forgiven(ended), failed)
    else receiverGets(gaveUp(ended, forbidden), if (failed) "failed" else "completed")
  }

  // onDownstreamFinish of the inner outlet, RestartFlow.scala:273-279
  pure def inputLeft(x: World): World = {
    val left = { ...x, leaving: 0 }
    val forbidden = x.settings.onlyOnFailures or x.leavingForGood
    if (goesOn(left, forbidden)) restarting(forgiven(left), x.leavingForGood)
    else senderIsCancelled({ ...gaveUp(left, forbidden), cancelledAfter: x.sinceLeft })
  }

  // A flow hears of the cancellation later (RestartFlow.scala:105, :346-384), a sink at once.
  pure def cancelledInput(x: World, forGood: bool): World = {
    val left = { ...x, leavingForGood: forGood, seen: { ...x.seen, input: "left" } }
    if (x.settings.kind == "flow") { ...left, leaving: CANCEL_DELAY } else inputLeft(left)
  }

  // onPush, RestartFlow.scala:288-290. During the wait the element stays in the port (:122).
  // An element that a leaving stream had asked for is ignored (:366).
  pure def gave(x: World): World = {
    val y = { ...x, given: x.given + 1, seen: { ...x.seen, asked: false } }
    if (not(x.hungry)) { ...y, held: true }
    else if (x.seen.input == "open") { ...y, hungry: false, seen: { ...y.seen, taken: y.seen.taken + 1 } }
    else { ...y, hungry: false, lost: y.lost + 1 }
  }

  // A handler of the operator throws: both sides and the wrapped stream fail (GraphStage.scala:1666).
  pure def broken(x: World): World = closedIfDone({ ...x, leaving: 0, hungry: false,
    seen: { ...x.seen, input: if (x.seen.input == "open") "failed" else x.seen.input,
      receiver: if (x.seen.receiver == "receiving") "failed" else x.seen.receiver } })

  // onPull of the inner outlet, RestartFlow.scala:258-265. A flow whose sender was cancelled may
  // restart when its other side fails, and then pulls a closed port (GraphStage.scala:745).
  pure def tookOrAsked(x: World): World =
    if (x.seen.sender == "cancelled") broken(x)
    else if (x.held) { ...x, held: false, seen: { ...x.seen, taken: x.seen.taken + 1 } }
    else { ...x, hungry: true, seen: { ...x.seen, asked: true } }

  pure def markedEnd(x: World): World =
    { ...x, madeAtTheEnd: if (x.madeAtTheEnd == 0) x.seen.made else x.madeAtTheEnd }

  // RestartFlow.scala:291-298, and EagerTerminateInput during the wait (:122)
  pure def senderEnded(x: World, how: str): World = {
    val y = markedEnd({ ...x, lost: x.lost + (if (x.held) 1 else 0), held: false, leaving: 0,
      seen: { ...x.seen, sender: how, asked: false,
        input: if (x.seen.input == "open" and x.phase == "running") how else x.seen.input } })
    if (x.phase == "waiting") receiverGets(y, how) else closedIfDone(y)
  }

  // RestartFlow.scala:209-212, and EagerTerminateOutput during the wait (:123)
  pure def receiverLeft(x: World): World = {
    val y = markedEnd({ ...x, seen: { ...x.seen, receiver: "left", wanted: false,
      output: if (x.seen.output == "open") "cancelled" else x.seen.output } })
    if (x.phase == "waiting") senderIsCancelled(y) else closedIfDone(y)
  }

  pure def aged(x: World): World =
    { ...x, age: least(x.age + 1, WITHIN + 1), sinceLeft: if (x.seen.input == "left") least(x.sinceLeft + 1, 2) else 0 }

  // `wants` is whether the receiver still waits for an element that it has asked for.
  pure def later(x: World, wants: bool): World =
    if (x.phase == "waiting") {
      val y = { ...x, waited: x.waited + 1, toWait: x.toWait - 1 }
      if (y.toWait == 0) started(y, wants) else y
    } else if (x.leaving == 1) inputLeft(aged(x))
    else { ...aged(x), leaving: if (x.leaving > 1) x.leaving - 1 else 0 }

  pure def begun(settings: Settings): World = started({
    settings: settings,
    seen: { made: 0, sender: if (settings.kind == "source") "none" else "sending", asked: false,
      receiver: if (settings.kind == "sink") "none" else "receiving", received: 0,
      input: "none", taken: 0, output: "none", wanted: false },
    phase: "waiting", restarts: 0, age: 0, waited: 0, toWait: 0, hungry: false, held: false,
    leaving: 0, leavingForGood: false, given: 0, lost: 0, sinceLeft: 0, cancelledAfter: CANCEL_DELAY,
    earlyStart: false, gaveUpAt: 0, madeAtTheEnd: 0, unfailedRestarts: 0,
  }, false)

  // The receiver has asked for an element that has not come yet.
  var wants: bool

  action begin(settings: Settings): bool = all {
    lastAction' = Begin(settings), w' = begun(settings), wants' = false,
  }

  action init: bool = {
    nondet kind = oneOf(Set("source", "flow", "sink"))
    nondet onlyOnFailures = oneOf(Set(false, true))
    nondet limit = oneOf(Set(-1, 1, 2))
    all {
      // RestartSink has no `onFailuresWithBackoff`.
      kind != "sink" or not(onlyOnFailures),
      begin({ kind: kind, onlyOnFailures: onlyOnFailures, limit: limit }),
    }
  }

  action goesTo(taken: Action, after: World): bool = all { lastAction' = taken, w' = after, wants' = wants }

  val running = w.phase == "running"
  val inputOpen = running and w.seen.input == "open"
  val outputOpen = running and w.seen.output == "open"
  val mayRestart = w.seen.made < MOST_STREAMS

  action senderGives = all { w.seen.asked, w.given < MOST_ELEMENTS, goesTo(SenderGives, gave(w)) }
  action senderCompletes = all { w.seen.sender == "sending", goesTo(SenderCompletes, senderEnded(w, "completed")) }
  action senderFails = all { w.seen.sender == "sending", goesTo(SenderFails, senderEnded(w, "failed")) }
  action receiverAsks = all {
    w.seen.receiver == "receiving", not(wants),
    lastAction' = ReceiverAsks, w' = withDemand(w, running), wants' = true,
  }
  action receiverLeaves = all { w.seen.receiver == "receiving", goesTo(ReceiverLeaves, receiverLeft(w)) }
  action wrappedAsks = all { inputOpen, not(w.hungry), goesTo(WrappedAsks, tookOrAsked(w)) }
  action wrappedGives = all {
    w.seen.wanted, w.seen.received < MOST_ELEMENTS,
    lastAction' = WrappedGives, wants' = false,
    w' = { ...w, seen: { ...w.seen, received: w.seen.received + 1, wanted: false } },
  }
  action wrappedCompletes = all { outputOpen, mayRestart, goesTo(WrappedCompletes, outputEnded(w, false, false)) }
  action wrappedFails = all { outputOpen, mayRestart, goesTo(WrappedFails, outputEnded(w, true, false)) }
  action wrappedFailsForGood = all { outputOpen, goesTo(WrappedFailsForGood, outputEnded(w, true, true)) }
  action wrappedCancels = all { inputOpen, mayRestart, goesTo(WrappedCancels, cancelledInput(w, false)) }
  action wrappedCancelsForGood = all { inputOpen, goesTo(WrappedCancelsForGood, cancelledInput(w, true)) }
  action timePasses = all { w.phase != "over", goesTo(TimePasses, later(w, wants and w.seen.receiver == "receiving")) }
  action idle = goesTo(Idle, w)

  action step: bool = any {
    senderGives, senderCompletes, senderFails, receiverAsks, receiverLeaves, wrappedAsks, wrappedGives,
    wrappedCompletes, wrappedFails, wrappedFailsForGood, wrappedCancels, wrappedCancelsForGood,
    timePasses, idle,
  }

  // --- Invariants ---

  val limitHolds = w.settings.limit < 0 or w.restarts <= w.settings.limit
  // The n-th wait in a row takes at least n times the shortest one, up to the longest.
  val waitsLongEnough = not(w.earlyStart)
  // A stream that ran longer than `WITHIN` does not count the restarts before it.
  val givesUpOnlyWithinTheWindow = w.gaveUpAt <= WITHIN
  val noStreamAfterTheEnd = w.madeAtTheEnd == 0 or w.seen.made == w.madeAtTheEnd
  val oldStreamIsClosed =
    w.phase == "waiting" implies (w.seen.input != "open" and w.seen.output != "open")
  val nothingIsForgotten =
    w.given == w.seen.taken + w.lost + (if (w.held) 1 else 0)
  val losesNothingBeforeAnEnd =
    (w.settings.kind == "sink" and w.seen.sender == "sending") implies w.lost == 0
  val onlyFailuresRestart = w.settings.onlyOnFailures implies w.unfailedRestarts == 0
  // A failure that follows the cancellation closely still counts (RestartSpec.scala:969-987).
  val flowIsNotCancelledAtOnce = w.settings.kind == "flow" implies w.cancelledAfter >= CANCEL_DELAY

  val invariant = and {
    limitHolds,
    waitsLongEnough,
    givesUpOnlyWithinTheWindow,
    noStreamAfterTheEnd,
    oldStreamIsClosed,
    nothingIsForgotten,
    losesNothingBeforeAnEnd,
    onlyFailuresRestart,
    flowIsNotCancelledAtOnce,
  }

  // --- Runs ---

  pure def restartOf(kind: str): Settings = { kind: kind, onlyOnFailures: false, limit: -1 }

  // RestartSpec.scala:66-84, :86-106 and :197-217
  run sourceGoesOnAfterCompletionTest =
    begin(restartOf("source"))
      .then(receiverAsks).then(wrappedGives)
      .then(receiverAsks).then(wrappedCompletes)
      .expect(w.seen.receiver == "receiving" and not(w.seen.wanted))
      .then(timePasses).then(timePasses)
      .expect(w.seen.made == 2 and w.seen.wanted)
      .then(wrappedGives)
      .then(receiverLeaves)
      .expect(w.seen.output == "cancelled" and w.phase == "over")

  // RestartSpec.scala:139-161 and :163-195
  run waitsGrowUntilAQuietTimeTest =
    begin(restartOf("source"))
      .then(wrappedFails).then(2.reps(_ => timePasses)).expect(w.seen.made == 2)
      .then(wrappedFails).then(3.reps(_ => timePasses)).expect(w.seen.made == 2)
      .then(timePasses).expect(w.seen.made == 3)
      .then(4.reps(_ => timePasses))
      .then(wrappedFails).then(timePasses).expect(w.seen.made == 3)
      .then(timePasses).expect(w.seen.made == 4)

  // RestartSpec.scala:219-236
  run receiverLeavesDuringTheWaitTest =
    begin(restartOf("source"))
      .then(receiverAsks).then(wrappedCompletes).then(timePasses).then(receiverLeaves)
      .expect(w.phase == "over" and w.seen.made == 1)

  // RestartSpec.scala:238-261 and :263-285
  run onlyFailuresRestartASourceTest =
    begin({ kind: "source", onlyOnFailures: true, limit: -1 })
      .then(wrappedFails).then(2.reps(_ => timePasses))
      .then(receiverAsks).then(wrappedGives).then(wrappedCompletes)
      .expect(w.seen.receiver == "completed" and w.seen.made == 2)

  // RestartSpec.scala:287-303
  run limitEndsASourceTest =
    begin({ kind: "source", onlyOnFailures: false, limit: 1 })
      .then(wrappedCompletes).then(2.reps(_ => timePasses))
      .then(3.reps(_ => timePasses)).then(wrappedCompletes)
      .expect(w.seen.receiver == "completed" and w.seen.made == 2)

  // RestartSpec.scala:305-330 and :332-354
  run quietTimeResetsTheLimitTest =
    begin({ kind: "source", onlyOnFailures: false, limit: 1 })
      .then(wrappedFails).then(2.reps(_ => timePasses))
      .then(4.reps(_ => timePasses)).then(wrappedFails)
      .expect(w.seen.receiver == "receiving")
      .then(2.reps(_ => timePasses))
      .expect(w.seen.made == 3)
      .then(wrappedFails)
      .expect(w.seen.receiver == "failed")

  // RestartSpec.scala:373-394
  run refusedFailureEndsASourceTest =
    begin(restartOf("source"))
      .then(receiverAsks).then(wrappedFailsForGood)
      .expect(w.seen.receiver == "failed" and w.seen.made == 1)

  // RestartSpec.scala:398-415, :417-440 and :442-466
  run sinkGetsTheNextElementAfterTheWaitTest =
    begin(restartOf("sink"))
      .then(wrappedAsks).then(senderGives).then(wrappedAsks).then(wrappedCancels)
      .expect(w.seen.sender == "sending" and w.seen.taken == 1)
      .then(timePasses).then(senderGives)
      .expect(w.held and not(w.seen.asked))
      .then(timePasses).then(wrappedAsks)
      .expect(w.seen.taken == 2 and w.seen.made == 2 and not(w.seen.asked))
      .then(wrappedAsks).then(senderCompletes)
      .expect(w.seen.input == "completed" and w.phase == "over")

  // An element that comes after the restart, before the new stream has asked for one.
  run sinkKeepsAnElementUntilItIsAskedForTest =
    begin(restartOf("sink"))
      .then(wrappedAsks).then(wrappedCancels).then(2.reps(_ => timePasses))
      .then(senderGives).then(wrappedAsks)
      .expect(w.seen.taken == 1 and not(w.seen.asked))

  // RestartSpec.scala:510-532
  run senderCompletesDuringTheWaitTest =
    begin(restartOf("sink"))
      .then(wrappedCancels).then(senderCompletes)
      .expect(w.phase == "over" and w.seen.made == 1)

  // RestartSpec.scala:534-555
  run limitCancelsTheSenderOfASinkTest =
    begin({ kind: "sink", onlyOnFailures: false, limit: 1 })
      .then(wrappedCancels).then(2.reps(_ => timePasses)).then(wrappedCancels)
      .expect(w.seen.sender == "cancelled" and w.seen.made == 2)

  // RestartSpec.scala:641-663
  run refusedCancellationEndsASinkTest =
    begin(restartOf("sink")).then(wrappedCancelsForGood)
      .expect(w.seen.sender == "cancelled")

  // RestartSpec.scala:749-767 and :818-839
  run flowRestartsOnCancellationTest =
    begin(restartOf("flow"))
      .then(receiverAsks).then(wrappedGives).then(receiverAsks).then(wrappedCancels)
      .expect(w.seen.output == "open")
      .then(timePasses)
      .expect(w.seen.output == "cancelled" and w.seen.sender == "sending")
      .then(2.reps(_ => timePasses))
      .expect(w.seen.made == 2 and w.seen.wanted)

  // RestartSpec.scala:793-816 and :945-967
  run flowRestartsOnFailureTest =
    begin({ kind: "flow", onlyOnFailures: true, limit: 2 })
      .then(wrappedAsks).then(wrappedCancels).then(wrappedFails)
      .expect(w.seen.sender == "sending")
      .then(senderGives).then(2.reps(_ => timePasses)).then(wrappedAsks)
      .expect(w.seen.made == 2 and w.seen.taken == 1)

  // An element for a stream that has just left is gone (RestartFlow.scala:366).
  run leavingFlowLosesWhatItAskedForTest =
    begin(restartOf("flow"))
      .then(wrappedAsks).then(wrappedCancels).then(senderGives).then(3.reps(_ => timePasses)).then(wrappedAsks)
      .expect(w.seen.taken == 0 and w.seen.asked and w.lost == 1)

  // RestartSpec.scala:841-863
  run flowGoesOnAfterTheSenderCompletedTest =
    begin(restartOf("flow"))
      .then(senderCompletes)
      .expect(w.seen.input == "completed" and w.seen.output == "open")
      .then(receiverAsks).then(wrappedGives).then(wrappedCompletes)
      .expect(w.seen.receiver == "completed" and w.phase == "over" and w.seen.made == 1)

  run flowPassesOnTheFailureOfTheSenderTest =
    begin(restartOf("flow"))
      .then(senderFails).expect(w.seen.input == "failed")
      .then(wrappedFails).expect(w.seen.receiver == "failed" and w.seen.made == 1)

  run senderFailsDuringTheWaitTest =
    begin(restartOf("flow"))
      .then(wrappedFails).then(senderFails)
      .expect(w.seen.receiver == "failed" and w.phase == "over")

  // RestartSpec.scala:865-886
  run flowGoesOnAfterTheReceiverLeftTest =
    begin(restartOf("flow"))
      .then(receiverLeaves).then(wrappedAsks).then(senderGives)
      .expect(w.seen.taken == 1)
      .then(wrappedCancels).expect(w.seen.sender == "sending")
      .then(timePasses).expect(w.seen.sender == "cancelled" and w.seen.made == 1)

  // RestartSpec.scala:769-791 and :888-907
  run limitEndsOneSideOfAFlowTest =
    begin({ kind: "flow", onlyOnFailures: false, limit: 1 })
      .then(wrappedCompletes).then(2.reps(_ => timePasses)).then(wrappedCompletes)
      .expect(w.seen.receiver == "completed" and w.seen.sender == "sending" and w.seen.input == "open")
      .then(wrappedAsks).then(senderGives).then(wrappedCancels).then(timePasses)
      .expect(w.seen.sender == "cancelled" and w.phase == "over")

  run restartedFlowWithoutASenderFailsTest =
    begin({ kind: "flow", onlyOnFailures: true, limit: -1 })
      .then(wrappedCancels).then(timePasses).then(wrappedFails).then(2.reps(_ => timePasses))
      .expect(w.seen.made == 2 and w.seen.input == "open")
      .then(wrappedAsks)
      .expect(w.seen.receiver == "failed" and w.seen.input == "failed" and w.phase == "over")

  // RestartSpec.scala:909-926 and :928-943
  run onlyFailuresRestartAFlowTest =
    begin({ kind: "flow", onlyOnFailures: true, limit: -1 })
      .then(wrappedCancels).then(timePasses)
      .expect(w.seen.sender == "cancelled" and w.seen.receiver == "receiving")
      .then(wrappedCompletes)
      .expect(w.seen.receiver == "completed" and w.phase == "over")
}

// The proof: `isGood` holds at the start, and each step from any world in which it holds keeps it.
module restart_backoff_induction {
  import restart_backoff as stage

  pure val KINDS = Set("source", "flow", "sink")
  pure val LIMITS = Set(-1, 1, 2)
  pure val SENDERS = Set("none", "sending", "completed", "failed", "cancelled")
  pure val RECEIVERS = Set("none", "receiving", "left", "completed", "failed")
  pure val INPUTS = Set("none", "open", "left", "completed", "failed")
  pure val OUTPUTS = Set("none", "open", "ended", "cancelled")
  pure val PHASES = Set("running", "waiting", "over")

  // `anyWorld` gives each world with these values, so a step must not leave them.
  pure def isInRange(x: stage::World): bool = and {
    x.settings.kind.in(KINDS), x.settings.limit.in(LIMITS),
    x.phase.in(PHASES),
    x.seen.sender.in(SENDERS), x.seen.receiver.in(RECEIVERS),
    x.seen.input.in(INPUTS), x.seen.output.in(OUTPUTS),
    x.seen.made >= 1, x.seen.made <= stage::MOST_STREAMS,
    x.seen.received >= 0, x.seen.received <= stage::MOST_ELEMENTS,
    x.seen.taken >= 0, x.lost >= 0, x.given <= stage::MOST_ELEMENTS,
    x.restarts >= 0, x.restarts <= stage::MOST_STREAMS,
    x.unfailedRestarts >= 0, x.unfailedRestarts <= stage::MOST_STREAMS,
    x.age >= 0, x.age <= stage::WITHIN + 1,
    x.waited >= 0, x.waited <= stage::MAX_WAIT,
    x.toWait >= 0, x.toWait <= stage::MAX_WAIT,
    x.leaving >= 0, x.leaving <= stage::CANCEL_DELAY,
    x.sinceLeft >= 0, x.sinceLeft <= 2,
    x.cancelledAfter >= 0, x.cancelledAfter <= 2,
    x.gaveUpAt >= 0,
  }

  // A side that the kind does not have never does anything.
  pure def fitsTheKind(x: stage::World, wants: bool): bool = and {
    (x.settings.kind == "source") iff (x.seen.sender == "none"),
    (x.settings.kind == "source") iff (x.seen.input == "none"),
    (x.settings.kind == "sink") iff (x.seen.receiver == "none"),
    (x.settings.kind == "sink") iff (x.seen.output == "none"),
    x.settings.kind == "source" implies (x.given == 0 and not(x.hungry)),
    x.settings.kind == "sink" implies (x.seen.received == 0 and not(wants) and not(x.settings.onlyOnFailures)),
  }

  pure def looksRight(x: stage::World, wants: bool): bool = and {
    isInRange(x),
    fitsTheKind(x, wants),
    (x.phase == "over") iff (x.seen.sender != "sending" and x.seen.receiver != "receiving"),
    // Each restart but the one under way has made a stream.
    x.phase == "running" implies (x.restarts < x.seen.made and x.unfailedRestarts < x.seen.made),
    x.restarts <= x.seen.made, x.unfailedRestarts <= x.seen.made,
    x.phase == "waiting" implies and {
      x.restarts >= 1, x.toWait >= 1, x.waited + x.toWait == stage::waitBefore(x.restarts - 1),
      not(stage::finishing(x)), not(x.hungry), x.seen.made < stage::MOST_STREAMS,
    },
    // Only a user who has ended the operator sets the mark.
    x.madeAtTheEnd == (if (stage::finishing(x)) x.seen.made else 0),
    // An element is asked for, or kept, or neither.
    x.seen.asked implies (x.seen.sender == "sending" and not(x.held)),
    x.held implies x.seen.sender == "sending",
    x.seen.wanted implies (wants and x.phase == "running" and x.seen.output == "open"
      and x.seen.receiver == "receiving"),
    // The operator still has to hear of a cancellation.
    x.leaving > 0 implies (x.settings.kind == "flow" and x.phase == "running" and x.seen.input == "left"
      and (x.leavingForGood or x.seen.made < stage::MOST_STREAMS)),
    // The wrapped stream has got the end of the sender.
    x.seen.sender.in(Set("completed", "failed")) implies x.seen.input != "open",
    // A sink hears of it at once.
    (x.settings.kind == "sink" and x.phase == "running") implies x.seen.input == "open",
  }

  val isGood = stage::invariant and looksRight(stage::w, stage::wants)

  action anyWorld = {
    nondet kind = KINDS.oneOf()
    nondet onlyOnFailures = Bool.oneOf()
    nondet limit = LIMITS.oneOf()
    nondet phase = PHASES.oneOf()
    nondet sender = SENDERS.oneOf()
    nondet receiver = RECEIVERS.oneOf()
    nondet input = INPUTS.oneOf()
    nondet output = OUTPUTS.oneOf()
    nondet made = 1.to(stage::MOST_STREAMS).oneOf()
    nondet asked = Bool.oneOf()
    nondet wanted = Bool.oneOf()
    nondet wants = Bool.oneOf()
    nondet received = 0.to(stage::MOST_ELEMENTS).oneOf()
    nondet taken = 0.to(stage::MOST_ELEMENTS).oneOf()
    nondet lost = 0.to(stage::MOST_ELEMENTS).oneOf()
    nondet hungry = Bool.oneOf()
    nondet held = Bool.oneOf()
    nondet restarts = 0.to(stage::MOST_STREAMS).oneOf()
    nondet unfailedRestarts = 0.to(stage::MOST_STREAMS).oneOf()
    nondet age = 0.to(stage::WITHIN + 1).oneOf()
    nondet waited = 0.to(stage::MAX_WAIT).oneOf()
    nondet toWait = 0.to(stage::MAX_WAIT).oneOf()
    nondet leaving = 0.to(stage::CANCEL_DELAY).oneOf()
    nondet leavingForGood = Bool.oneOf()
    nondet sinceLeft = 0.to(2).oneOf()
    nondet cancelledAfter = 0.to(2).oneOf()
    nondet gaveUpAt = 0.to(stage::WITHIN).oneOf()
    val ended = sender.in(Set("completed", "failed")) or receiver == "left"
    all {
      // No step reads the last action.
      stage::lastAction' = stage::Idle,
      stage::wants' = wants,
      stage::w' = {
        settings: { kind: kind, onlyOnFailures: onlyOnFailures, limit: limit },
        seen: { made: made, sender: sender, asked: asked, receiver: receiver, received: received,
          input: input, taken: taken, output: output, wanted: wanted },
        phase: phase, restarts: restarts, age: age, waited: waited, toWait: toWait,
        hungry: hungry, held: held, leaving: leaving, leavingForGood: leavingForGood,
        // `isGood` leaves no other value for these three.
        given: taken + lost + (if (held) 1 else 0), earlyStart: false,
        madeAtTheEnd: if (ended) made else 0,
        lost: lost, sinceLeft: sinceLeft, cancelledAfter: cancelledAfter, gaveUpAt: gaveUpAt,
        unfailedRestarts: unfailedRestarts,
      },
    }
  }

  // Whether this is the free start of a step.
  var isAnywhere: bool
  action init = any {
    all { isAnywhere' = false, stage::init },
    all { isAnywhere' = true, anyWorld },
  }
  action step = all { isAnywhere, isGood, isAnywhere' = false, stage::step }
  // The checker takes the parts of a `forall` one by one.
  val invariant = (if (isAnywhere) Set() else Set(true)).forall(_ => isGood)
}
