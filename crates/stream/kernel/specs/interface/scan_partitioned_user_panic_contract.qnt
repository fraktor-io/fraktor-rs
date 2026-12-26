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
// What a panic of user code does to `scanAsync` and `mapAsyncPartitioned(2)`.
//
// Pekko v2.0.0:
// - `impl/fusing/Ops.scala:528-575` (`ScanAsync.doSupervision`, `futureCB`, `onPush`)
// - `MapAsyncPartitioned.scala:139-148` (`futureCB`), `:157-202` (`onPush`, `processElement`)
//
// Deliberate differences from Pekko:
// - A thrown exception is a Rust panic; a Scala future whose body throws is a failed future, so a
//   panic while polling the future is that future's failure.
// - Downstream always has demand; backpressure waits are covered by `async_callback_map.qnt`.
module scan_partitioned_user_panic_contract {
  // The place of one element in the stage, as the `mapAsync` user-panic contract defines it.
  import map_async_user_panic.Slot from "./map_async_user_panic_contract"

  // Stage mode: "scan" for ScanAsync, "partitioned" for MapAsyncPartitioned(2) with distinct keys.
  type Action =
    | Init({ mode: str, stops: bool })
    | Push({ how: str })
    | Wake({ id: int, how: str })
    | Finish

  pure val ELEMENTS = 4

  var lastAction: Action
  var mode: str
  var stops: bool
  var open: bool
  var slots: List[Slot]
  var nextId: int
  var panics: int
  var dropped: Set[int]
  var emitted: List[int]
  var decided: int
  var pulled: bool
  var outcome: str

  pure def cap(m: str): int = if (m == "scan") 1 else 2

  pure def drained(held: List[Slot], out: List[int]): { held: List[Slot], out: List[int] } =
    held.foldl({ held: List(), out: out }, (acc, slot) =>
      if (slot.state == "pending" or acc.held.length() > 0) acc.with("held", acc.held.append(slot))
      else if (slot.state == "ready") acc.with("out", acc.out.append(slot.id))
      else acc)

  action settle(held: List[Slot], stillOpen: bool): bool = {
    val after = drained(held, emitted)
    all {
      slots' = after.held,
      emitted' = after.out,
      outcome' = if (not(stillOpen) and after.held.length() == 0) "completed" else "running",
      pulled' = (stillOpen and after.held.length() < cap(mode)),
    }
  }

  action failWith(message: str): bool = all {
    slots' = List(),
    emitted' = emitted,
    outcome' = message,
    pulled' = false,
  }

  action supervise(id: int, held: List[Slot], stillOpen: bool, message: str): bool = all {
    panics' = panics + 1,
    decided' = decided + 1,
    dropped' = dropped.union(Set(id)),
    if (stops) failWith(message) else settle(held, stillOpen),
  }

  action succeed(held: List[Slot], stillOpen: bool): bool = all {
    panics' = panics,
    decided' = decided,
    dropped' = dropped,
    settle(held, stillOpen),
  }

  action start(m: str, stopping: bool): bool = all {
    lastAction' = Init({ mode: m, stops: stopping }),
    mode' = m,
    stops' = stopping,
    open' = true,
    slots' = List(),
    nextId' = 1,
    panics' = 0,
    dropped' = Set(),
    emitted' = if (m == "scan") List(0) else List(),
    decided' = 0,
    pulled' = true,
    outcome' = "running",
  }

  action init = {
    nondet m = oneOf(Set("scan", "partitioned"))
    nondet stopping = oneOf(Bool)
    start(m, stopping)
  }

  action push(how: str): bool = all {
    outcome == "running",
    pulled,
    nextId <= ELEMENTS,
    how != "partitionerPanics" or mode == "partitioned",
    lastAction' = Push({ how: how }),
    nextId' = nextId + 1,
    open' = open,
    mode' = mode,
    stops' = stops,
    if (how == "partitionerPanics") supervise(nextId, slots, open, "partitioner panicked")
    else if (how == "callPanics") supervise(nextId, slots, open, "call panicked")
    else if (how == "panicsAtOnce")
      supervise(nextId, slots.append({ id: nextId, state: "dropped" }), open, "future panicked")
    else succeed(slots.append({ id: nextId, state: if (how == "ready") "ready" else "pending" }), open),
  }

  pure def marked(held: List[Slot], id: int, state: str): List[Slot] =
    held.foldl(List(), (acc, slot) => acc.append(if (slot.id == id) slot.with("state", state) else slot))

  action wake(id: int, how: str): bool = all {
    slots.select(slot => slot.id == id and slot.state == "pending").length() > 0,
    lastAction' = Wake({ id: id, how: how }),
    nextId' = nextId,
    open' = open,
    mode' = mode,
    stops' = stops,
    if (how == "panics") supervise(id, marked(slots, id, "dropped"), open, "future panicked")
    else succeed(marked(slots, id, "ready"), open),
  }

  action finish = all {
    outcome == "running",
    open,
    lastAction' = Finish,
    nextId' = nextId,
    open' = false,
    mode' = mode,
    stops' = stops,
    succeed(slots, false),
  }

  action step = any {
    {
      nondet how = oneOf(Set("ready", "pending", "callPanics", "panicsAtOnce", "partitionerPanics"))
      push(how)
    },
    {
      nondet id = oneOf(1.to(ELEMENTS))
      nondet how = oneOf(Set("ready", "panics"))
      wake(id, how)
    },
    finish,
  }

  val panicIsDecidedOnce = decided == panics
  val stopFailsTheStage =
    (stops and panics > 0) implies outcome.in(Set("call panicked", "future panicked", "partitioner panicked"))
  val resumeKeepsTheStage = not(stops) implies outcome.in(Set("running", "completed"))
  val freePlaceIsPulled = (outcome == "running" and open and slots.length() < cap(mode)) implies pulled
  val drainedStageCompletes = (not(open) and slots.length() == 0) implies outcome != "running"
  val invariant =
    panicIsDecidedOnce and stopFailsTheStage and resumeKeepsTheStage and freePlaceIsPulled and drainedStageCompletes

  run scanResumeCallAndFutureTest =
    start("scan", false)
      .then(push("ready"))
      .then(push("callPanics"))
      .then(push("panicsAtOnce"))
      .then(push("pending"))
      .then(wake(4, "panics"))
      .then(finish)
      .expect(emitted == [0, 1] and decided == 3 and outcome == "completed")

  run scanResumeCallTest =
    start("scan", false).then(push("callPanics")).expect(emitted == [0] and decided == 1 and outcome == "running")

  run partitionedResumeFuturesTest =
    start("partitioned", false)
      .then(push("pending"))
      .then(push("pending"))
      .then(wake(1, "panics"))
      .expect(emitted == [] and decided == 1 and outcome == "running")

  run scanStopCallTest =
    start("scan", true).then(push("callPanics")).expect(outcome == "call panicked" and decided == 1)

  run scanStopFutureTest =
    start("scan", true).then(push("pending")).then(wake(1, "panics")).expect(outcome == "future panicked" and decided == 1)

  run partitionedResumeAllPanicsTest =
    start("partitioned", false)
      .then(push("partitionerPanics"))
      .then(push("callPanics"))
      .then(push("pending"))
      .then(push("panicsAtOnce"))
      .then(wake(3, "ready"))
      .then(finish)
      .expect(emitted == [3] and decided == 3 and outcome == "completed")

  run partitionedStopPartitionerTest =
    start("partitioned", true)
      .then(push("partitionerPanics"))
      .expect(outcome == "partitioner panicked" and decided == 1)

  run partitionedStopFutureTest =
    start("partitioned", true)
      .then(push("pending"))
      .then(wake(1, "panics"))
      .expect(outcome == "future panicked" and decided == 1)
}
