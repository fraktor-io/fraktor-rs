// SPDX-License-Identifier: Apache-2.0
// spec-kind: impl
// spec-version: 0.2.0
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

// The lease between a persistence plugin and the executor that backs its Tokio tasks.
// Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f
// impl: persistence/src/main/scala/org/apache/pekko/persistence/journal/AsyncWriteJournal.scala:238-316, persistence/src/main/resources/reference.conf:108, persistence/src/main/resources/reference.conf:188, actor/src/main/scala/org/apache/pekko/dispatch/AbstractDispatcher.scala:208-305, actor/src/main/scala/org/apache/pekko/dispatch/AbstractDispatcher.scala:597-626, actor/src/main/scala/org/apache/pekko/dispatch/Dispatcher.scala:135-138
// spec: actor-tests/src/test/scala/org/apache/pekko/dispatch/DispatcherShutdownSpec.scala:30-52
// Differences: none.
module tokio_plugin_executor_impl {
  import tokio_plugin_executor_rules as contract from "../boundary/tokio_plugin_executor_boundary"

  // fraktor-added: release of the owner and the end of the last task can occur separately.
  type Phase = Active | Draining | Stopped

  // fraktor-added: a port call may lose its caller before or after the worker starts.
  type PortCall = Unused | Reserved | Running | Detached | Released | Completed

  // fraktor-added: one actor write may overlap the independently controlled port future.
  type Request = Unsent | Waiting | Answered

  // fraktor-added: pending counts leases, including a worker without a reply receiver.
  type State = {
    phase: Phase, port: PortCall, request: Request, pending: int, cancelled: bool,
    finished: int, panicked: int, appStopped: bool, refused: bool, externalAlive: bool,
    stopped: bool, seen: contract::Contract,
  }

  // fraktor-added: one executor and its outstanding work.
  var state: State

  // fraktor-added: application and plugin workers are running.
  pure val initial: State = {
    phase: Active, port: Unused, request: Unsent, pending: 0, cancelled: false,
    finished: 0, panicked: 0, appStopped: false, refused: false, externalAlive: true,
    stopped: false, seen: contract::initial,
  }

  // fraktor-added: a never-polled reservation ends without a storage result.
  pure def ended(s: State): int = s.finished + s.panicked + (if (s.port == Released) 1 else 0)

  // fraktor-added: one fresh executor per walk.
  action init: bool = state' = initial

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f persistence/src/main/scala/org/apache/pekko/persistence/journal/AsyncWriteJournal.scala:238-316
  action supervisedWrite: bool = all {
    state.phase == Active, state.request == Unsent, not(state.appStopped),
    state' = { ...state, request: Waiting, pending: state.pending + 1, seen: contract::submit(state.seen) },
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f persistence/src/main/scala/org/apache/pekko/persistence/journal/AsyncWriteJournal.scala:238-316
  action supervisedReply: bool = all {
    state.request == Waiting,
    state' = { ...state, request: Answered, pending: state.pending - 1, finished: state.finished + 1 },
  }

  // fraktor-added: constructing the port future acquires a lease without polling it.
  action reserve: bool = all {
    state.phase == Active, state.port == Unused,
    state' = { ...state, port: Reserved, pending: state.pending + 1, seen: contract::submit(state.seen) },
  }

  // fraktor-added: the worker takes the existing lease, even while draining.
  action firstPoll: bool = all {
    state.port == Reserved, state' = { ...state, port: Running },
  }

  // fraktor-added: before polling, the caller is the sole holder.
  action unpolledDrop: bool = all {
    state.port == Reserved, state' = { ...state, port: Released, pending: state.pending - 1 },
  }

  // fraktor-added: after polling, the worker retains the lease without its reply receiver.
  action replyDrop: bool = all {
    state.port == Running, state' = { ...state, port: Detached },
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/dispatch/AbstractDispatcher.scala:262
  action workerComplete: bool = all {
    state.port == Running or state.port == Detached,
    state' = { ...state, port: Completed, pending: state.pending - 1, finished: state.finished + 1 },
  }

  // fraktor-added: a panic during polling also releases the lease.
  action unwind: bool = all {
    state.port == Running,
    state' = { ...state, port: Completed, pending: state.pending - 1, panicked: state.panicked + 1 },
  }

  // fraktor-added: stopping the application leaves the owned timers and tasks intact.
  action stopApplication: bool = all {
    state.pending > 0, not(state.appStopped),
    state' = { ...state, appStopped: true },
  }

  // fraktor-added: close admission, try another call and probe a separately supplied executor.
  action dropOwner: bool = all {
    state.phase == Active,
    state' = { ...state, phase: Draining, refused: true, seen: contract::close(state.seen, true, state.externalAlive) },
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/dispatch/AbstractDispatcher.scala:287-305
  action awaitStop: bool = all {
    state.phase == Draining, state.pending == 0,
    state' = { ...state, phase: Stopped, stopped: true },
  }

  // fraktor-added: a terminated executor stays closed.
  action retry: bool = all { state.phase == Stopped, state' = state }

  // fraktor-added: interleave an actor write with the port future lifecycle.
  action step: bool = any {
    supervisedWrite, supervisedReply, reserve, firstPoll, unpolledDrop, replyDrop, workerComplete,
    unwind, stopApplication, dropOwner, awaitStop, retry,
  }

  // fraktor-added: derive the outstanding leases independently from the two callers.
  val leasesHeld: bool = state.pending == (
    (if (state.request == Waiting) 1 else 0) +
    (if (state.port == Reserved or state.port == Running or state.port == Detached) 1 else 0)
  )

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/dispatch/AbstractDispatcher.scala:208-218
  val invariant: bool = and {
    contract::contractHolds(state.seen, ended(state), state.stopped),
    state.pending + ended(state) == state.seen.accepted,
    leasesHeld,
    state.refused == (state.phase != Active),
    state.stopped == (state.phase == Stopped),
    state.externalAlive,
    not(state.cancelled),
  }

  // fraktor-added: actor and worker survive both shutdowns.
  run drainTest = init.then(supervisedWrite).then(reserve).then(stopApplication).then(dropOwner)
    .expect(state.pending == 2 and state.refused and invariant)
    .then(firstPoll).then(unwind).then(supervisedReply).then(awaitStop)
    .expect(state.finished == 1 and state.panicked == 1 and state.stopped and invariant)

  // fraktor-added: no task is left to release an unpolled reservation.
  run unpolledReleaseTest = init.then(reserve).then(dropOwner).then(unpolledDrop)
    .expect(state.pending == 0 and invariant).then(awaitStop).expect(state.stopped and invariant)

  // fraktor-added: closing the receiver still leaves a live worker during drain.
  run detachedWorkerTest = init.then(reserve).then(firstPoll).then(replyDrop).then(dropOwner)
    .expect(state.pending == 1 and not(state.stopped) and invariant)
    .then(workerComplete).then(awaitStop).expect(state.finished == 1 and state.stopped and invariant)

  // fraktor-added: no work to drain.
  run idleTest = init.then(dropOwner).then(awaitStop).then(retry).expect(state.stopped and invariant)
}
