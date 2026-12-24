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
// What a panic of the user's code does to `mapAsync(2)` and `mapAsyncUnordered(2)`.
//
// Pekko v2.0.0: `impl/fusing/Ops.scala:1415-1451` (`MapAsync.onPush`), `:1400-1411` (`futureCB`),
// `:1458-1488` (`pushNextIfPossible`), `:1329-1339` (`supervisionDirectiveFor`), `:1554-1573`
// (`MapAsyncUnordered.futureCompleted`) and `:1577-1590` (`MapAsyncUnordered.onPush`).
//
// Deliberate differences from Pekko:
// - A thrown exception is a Rust panic. A Scala future whose body throws is a failed future, so a
//   panic while the stage polls the future is that future's failure.
// - The future runs when the stage polls it, not on an execution context: `Push("panicsAtOnce")`
//   panics in the first poll and `Wake("panics")` in a later one.
// - Downstream always has demand, so a result never waits for a pull. The waits for demand are in
//   `async_callback_map.qnt`.
module map_async_user_panic {
  // `state` is "pending", "ready", or "dropped" for a failure the decider resumed.
  type Slot = { id: int, state: str }
  // The last action with its arguments, so that a replay can repeat it.
  type Action = Init({ ordered: bool, stops: bool }) | Push({ how: str }) | Wake({ id: int, how: str }) | Finish

  pure val PARALLELISM = 2
  pure val ELEMENTS = 4

  var lastAction: Action
  // The stage under test and its decider's answer.
  var ordered: bool
  var stops: bool
  var open: bool
  var slots: List[Slot]
  var nextId: int
  var panics: int
  var dropped: Set[int]
  // What the replay compares.
  var emitted: List[int]
  var decided: int
  // Whether the stage waits for the next element of its upstream.
  var pulled: bool
  // "running", "completed", or the message of the failure.
  var outcome: str

  // The slots that stay, and what is emitted: `mapAsync` stops at the oldest pending slot, and
  // `mapAsyncUnordered` keeps only the pending ones.
  pure def drained(inOrder: bool, held: List[Slot], out: List[int]): { held: List[Slot], out: List[int] } =
    held.foldl({ held: List(), out: out }, (acc, slot) =>
      if (slot.state == "pending" or (inOrder and acc.held.length() > 0)) acc.with("held", acc.held.append(slot))
      else if (slot.state == "ready") acc.with("out", acc.out.append(slot.id))
      else acc)

  action settle(held: List[Slot], stillOpen: bool): bool = {
    val after = drained(ordered, held, emitted)
    all {
      slots' = after.held,
      emitted' = after.out,
      outcome' = if (not(stillOpen) and after.held.length() == 0) "completed" else "running",
      pulled' = (stillOpen and after.held.length() < PARALLELISM),
    }
  }

  action failWith(message: str): bool = all {
    slots' = List(), emitted' = emitted, outcome' = message, pulled' = false,
  }

  // The decider answers for one panic: it stops the stage, or the element is dropped.
  action supervise(id: int, held: List[Slot], stillOpen: bool, message: str): bool = all {
    panics' = panics + 1,
    decided' = decided + 1,
    dropped' = dropped.union(Set(id)),
    if (stops) failWith(message) else settle(held, stillOpen),
  }

  action succeed(held: List[Slot], stillOpen: bool): bool = all {
    panics' = panics, decided' = decided, dropped' = dropped, settle(held, stillOpen),
  }

  action start(inOrder: bool, stopping: bool): bool = all {
    lastAction' = Init({ ordered: inOrder, stops: stopping }),
    ordered' = inOrder, stops' = stopping, open' = true, slots' = List(), nextId' = 1, panics' = 0, dropped' = Set(),
    emitted' = List(), decided' = 0, pulled' = true, outcome' = "running",
  }

  action init = {
    nondet inOrder = oneOf(Bool)
    nondet stopping = oneOf(Bool)
    start(inOrder, stopping)
  }

  // Upstream pushes the next element. `f` panics, or it returns a future that is ready, panics in
  // its first poll, or is pending.
  action push(how: str): bool = all {
    outcome == "running", pulled, nextId <= ELEMENTS,
    lastAction' = Push({ how: how }), nextId' = nextId + 1, open' = open, ordered' = ordered, stops' = stops,
    if (how == "callPanics") supervise(nextId, slots, open, "call panicked")
    else if (how == "panicsAtOnce")
      supervise(nextId, slots.append({ id: nextId, state: "dropped" }), open, "future panicked")
    else succeed(slots.append({ id: nextId, state: if (how == "ready") "ready" else "pending" }), open),
  }

  pure def marked(held: List[Slot], id: int, state: str): List[Slot] =
    held.foldl(List(), (acc, slot) => acc.append(if (slot.id == id) slot.with("state", state) else slot))

  // The pending future of `id` wakes the stage, which polls it again.
  action wake(id: int, how: str): bool = all {
    slots.select(slot => slot.id == id and slot.state == "pending").length() > 0,
    lastAction' = Wake({ id: id, how: how }), nextId' = nextId, open' = open, ordered' = ordered, stops' = stops,
    if (how == "panics") supervise(id, marked(slots, id, "dropped"), open, "future panicked")
    else succeed(marked(slots, id, "ready"), open),
  }

  action finish = all {
    outcome == "running", open,
    lastAction' = Finish, nextId' = nextId, open' = false, ordered' = ordered, stops' = stops,
    succeed(slots, false),
  }

  action step = any {
    { nondet how = oneOf(Set("ready", "pending", "callPanics", "panicsAtOnce")) push(how) },
    {
      nondet id = oneOf(1.to(ELEMENTS))
      nondet how = oneOf(Set("ready", "panics"))
      wake(id, how)
    },
    finish,
  }

  val panicIsDecidedOnce = decided == panics
  val stopFailsTheStage = (stops and panics > 0) implies outcome.in(Set("call panicked", "future panicked"))
  val resumeKeepsTheStage = not(stops) implies outcome.in(Set("running", "completed"))
  // A panic that was resumed frees its place, so the stage goes on asking for elements.
  val freePlaceIsPulled = (outcome == "running" and open and slots.length() < PARALLELISM) implies pulled
  val drainedStageCompletes = (not(open) and slots.length() == 0) implies outcome != "running"
  val onlyPanicsAreLost = outcome.in(Set("running", "completed")) implies 1.to(nextId - 1).forall(id =>
    emitted.indices().exists(i => emitted[i] == id) or dropped.contains(id) or slots.indices().exists(i => slots[i].id == id))
  val panickedFutureIsReleased = slots.indices().forall(i => slots[i].state == "pending" implies not(dropped.contains(slots[i].id)))
  val mapAsyncKeepsOrder = ordered implies
    emitted.indices().forall(i => i == 0 or emitted[i - 1] < emitted[i])
  val invariant = panicIsDecidedOnce and stopFailsTheStage and resumeKeepsTheStage and freePlaceIsPulled
    and drainedStageCompletes and onlyPanicsAreLost and panickedFutureIsReleased and mapAsyncKeepsOrder

  run orderedResumeTest = start(true, false).then(push("ready")).then(push("callPanics")).then(push("pending"))
    .then(push("panicsAtOnce")).expect(emitted == [1] and not(pulled))
    .then(wake(3, "ready")).expect(emitted == [1, 3] and decided == 2 and pulled)
    .then(finish).expect(outcome == "completed")
  run unorderedResumeTest = start(false, false).then(push("ready")).then(push("callPanics")).then(push("pending"))
    .then(push("panicsAtOnce")).expect(emitted == [1] and pulled)
    .then(wake(3, "ready")).expect(emitted == [1, 3] and decided == 2 and pulled)
    .then(finish).expect(outcome == "completed")
  run orderedLatePanicTest = start(true, false).then(push("pending")).then(push("pending"))
    .then(wake(1, "panics")).expect(decided == 1 and pulled)
    .then(finish).then(wake(2, "panics")).expect(decided == 2 and outcome == "completed")
  run unorderedLatePanicTest = start(false, false).then(push("pending")).then(push("pending"))
    .then(wake(2, "panics")).expect(decided == 1 and pulled)
    .then(finish).then(wake(1, "panics")).expect(decided == 2 and outcome == "completed")
  // The place of the dropped element is free again, so the stage still pulls with one element pending.
  run droppedElementFreesItsPlaceTest = start(true, false).then(push("callPanics")).then(push("pending"))
    .expect(decided == 1 and pulled)
  run orderedCallStopTest = start(true, true).then(push("callPanics")).expect(outcome == "call panicked")
  run unorderedCallStopTest = start(false, true).then(push("callPanics")).expect(outcome == "call panicked")
  run orderedFutureStopTest = start(true, true).then(push("panicsAtOnce")).expect(outcome == "future panicked")
  run unorderedFutureStopTest = start(false, true).then(push("panicsAtOnce")).expect(outcome == "future panicked")
  run orderedLateStopTest = start(true, true).then(push("pending")).then(push("pending"))
    .then(wake(2, "panics")).expect(outcome == "future panicked" and decided == 1)
  run unorderedLateStopTest = start(false, true).then(push("pending")).then(push("pending"))
    .then(wake(2, "panics")).expect(outcome == "future panicked" and decided == 1)
}
