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
// Supervised storage calls whose Tokio runtime stops (#2585).
//
// Pekko v2.0.0 sources:
// - persistence/src/main/resources/reference.conf:108, 188 (the plugins run on a dispatcher that Pekko owns)
// - actor/src/main/scala/org/apache/pekko/dispatch/AbstractDispatcher.scala:208-305 and Dispatcher.scala:52-55, 135-138
//   (that dispatcher does not shut down while it has work, and creates its executor again for later work)
// - actor/src/main/scala/org/apache/pekko/pattern/CircuitBreaker.scala:804-857 (every call through the
//   circuit breaker ends for its caller, at the latest at its limit)
// - persistence/src/main/scala/org/apache/pekko/persistence/journal/AsyncWriteJournal.scala:355-358 and
//   Eventsourced.scala:810-818 (a replay does not go through the circuit breaker and ends at the recovery limit of
//   the actor)
//
// Deliberate differences:
// - The calls run on the runtime of the application, which can stop while they are open. They then fail for the
//   caller at once. In Pekko they go on. #2586 moves the calls to a runtime that fraktor owns.
// - A caller can cancel a call. Pekko has no such request.
//
// The replies have no order here, as with write-response-global-order = off (reference.conf:160-173).
// persistence_supervised_overlap.qnt covers a runtime that stops while the replies to writes keep their order.
//
// Not covered: stores that block every thread of the runtime forever. The runtime then cannot drop its tasks, so no
// reply is sent.
module persistence_supervised_runtime_stop {
  type Action =
    | Init
    | Submit({ id: str })
    // The runtime polls its tasks until each of them waits or has ended.
    | RunTasks
    // The store answers all open and later calls.
    | AnswerAll
    | Cancel({ id: str })
    | StopRuntime

  var lastAction: Action
  // "queued" calls wait for their first poll, and "open" calls wait for the store.
  var phases: str -> str
  // The number of replies to each call.
  var replies: str -> int
  // The calls that the caller cancelled before their task ran again.
  var cancels: Set[str]
  var storeAnswers: bool
  var stopped: bool

  pure val IDS = Set("a", "b", "c")
  pure val ENDED = Set("answered", "cancelled", "runtimeStopped")

  // The requests arrive in the order "a", "b", "c". The IDs have no other meaning, so no case is lost.
  val nextId = if (phases.get("a") == "none") "a" else if (phases.get("b") == "none") "b" else "c"

  def isWaiting(id: str): bool = phases.get(id).in(Set("queued", "open"))

  // A call that ends gets its one reply in the same step.
  def repliesAfter(after: str -> str): str -> int =
    IDS.mapBy(id => replies.get(id) + if (after.get(id).in(ENDED) and not(phases.get(id).in(ENDED))) 1 else 0)

  action init = all {
    lastAction' = Init,
    phases' = IDS.mapBy(_ => "none"),
    replies' = IDS.mapBy(_ => 0),
    cancels' = Set(),
    storeAnswers' = false,
    stopped' = false,
  }

  action change(taken: Action, nextPhases: str -> str): bool = all {
    lastAction' = taken,
    phases' = nextPhases,
    replies' = repliesAfter(nextPhases),
  }

  action submit(id: str): bool = all {
    id == nextId and phases.get(id) == "none",
    // A stopped runtime drops a new task at once.
    change(Submit({ id: id }), phases.set(id, if (stopped) "runtimeStopped" else "queued")),
    cancels' = cancels,
    storeAnswers' = storeAnswers,
    stopped' = stopped,
  }

  action runTasks: bool = all {
    not(stopped),
    change(RunTasks, IDS.mapBy(id =>
      if (not(isWaiting(id))) phases.get(id)
      else if (id.in(cancels)) "cancelled"
      else if (storeAnswers) "answered"
      else "open"
    )),
    cancels' = Set(),
    storeAnswers' = storeAnswers,
    stopped' = stopped,
  }

  action answerAll: bool = all {
    not(storeAnswers),
    change(AnswerAll, phases),
    cancels' = cancels,
    storeAnswers' = true,
    stopped' = stopped,
  }

  action cancel(id: str): bool = all {
    isWaiting(id),
    change(Cancel({ id: id }), phases),
    cancels' = cancels.union(Set(id)),
    storeAnswers' = storeAnswers,
    stopped' = stopped,
  }

  // The runtime drops every task, also the tasks that it has never polled.
  action stopRuntime: bool = all {
    not(stopped),
    change(StopRuntime, IDS.mapBy(id => if (isWaiting(id)) "runtimeStopped" else phases.get(id))),
    cancels' = Set(),
    storeAnswers' = storeAnswers,
    stopped' = true,
  }

  action step = {
    nondet id = IDS.oneOf()
    any {
      submit(nextId),
      runTasks,
      answerAll,
      cancel(id),
      stopRuntime,
    }
  }

  val stoppedRuntimeLeavesNoWaitingCall = stopped implies IDS.forall(id => not(isWaiting(id)))
  val everyEndedCallHasOneReply = IDS.forall(id => replies.get(id) == (if (phases.get(id).in(ENDED)) 1 else 0))

  val invariant = and {
    stoppedRuntimeLeavesNoWaitingCall,
    everyEndedCallHasOneReply,
  }

  run answerTest = init
    .then(submit("a")).then(submit("b")).then(cancel("b")).then(runTasks)
    .expect(phases == Map("a" -> "open", "b" -> "cancelled", "c" -> "none"))
    .then(answerAll).then(runTasks)
    .expect(phases.get("a") == "answered" and replies == Map("a" -> 1, "b" -> 1, "c" -> 0))

  // "a" has its reply, "b" waits for the store, and the runtime has never polled "c".
  run stopTest = init
    .then(submit("a")).then(cancel("a")).then(runTasks)
    .then(submit("b")).then(runTasks).then(submit("c"))
    .expect(phases == Map("a" -> "cancelled", "b" -> "open", "c" -> "queued"))
    .then(stopRuntime)
    .expect(phases == Map("a" -> "cancelled", "b" -> "runtimeStopped", "c" -> "runtimeStopped"))
    .expect(replies == Map("a" -> 1, "b" -> 1, "c" -> 1))

  run stoppedBeforeTheResultTest = init
    .then(submit("a")).then(submit("b")).then(runTasks)
    .then(answerAll).then(cancel("b")).then(stopRuntime)
    .expect(phases == Map("a" -> "runtimeStopped", "b" -> "runtimeStopped", "c" -> "none"))

  run submitAfterStopTest = init
    .then(stopRuntime).then(submit("a"))
    .expect(phases.get("a") == "runtimeStopped" and replies.get("a") == 1)
}
