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
// impl: persistence/src/main/resources/reference.conf:108, persistence/src/main/resources/reference.conf:188, actor/src/main/scala/org/apache/pekko/dispatch/AbstractDispatcher.scala:208-305, actor/src/main/scala/org/apache/pekko/dispatch/AbstractDispatcher.scala:597-626, actor/src/main/scala/org/apache/pekko/dispatch/Dispatcher.scala:135-138
// spec: actor-tests/src/test/scala/org/apache/pekko/dispatch/DispatcherShutdownSpec.scala:30-52
// Differences: none.
module tokio_plugin_executor_impl {
  import tokio_plugin_executor_rules as contract from "../boundary/tokio_plugin_executor_boundary"

  // fraktor-added: release of the owner and the end of the last task can occur separately.
  type Phase = Active | Draining | Stopped

  // fraktor-added: bound each walk to two overlapping writes and their replies.
  type State = {
    phase: Phase, pending: int, cancelled: bool, finished: int, panicked: int, appStopped: bool,
    refused: bool, externalAlive: bool, stopped: bool, seen: contract::Contract,
  }

  // fraktor-added: one executor and its outstanding work.
  var state: State

  // fraktor-added: application and plugin workers are running.
  pure val initial: State = {
    phase: Active, pending: 0, cancelled: false, finished: 0, panicked: 0, appStopped: false,
    refused: false, externalAlive: true, stopped: false, seen: contract::initial,
  }

  // fraktor-added: one fresh executor per walk.
  action init: bool = state' = initial

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/dispatch/AbstractDispatcher.scala:208-218
  action start: bool = all {
    state.phase == Active, state.seen.accepted < 2, not(state.appStopped),
    state' = { ...state, pending: state.pending + 1, seen: contract::submit(state.seen) },
  }

  // fraktor-added: stopping the application leaves the owned timers and tasks intact.
  action stopApplication: bool = all {
    state.pending > 0, not(state.appStopped),
    state' = { ...state, appStopped: true },
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/dispatch/AbstractDispatcher.scala:262
  action finish: bool = all {
    state.pending > 0,
    state' = { ...state, pending: state.pending - 1, finished: state.finished + 1 },
  }

  // fraktor-added: a panic during polling also releases the lease.
  action unwind: bool = all {
    state.pending > 0,
    state' = { ...state, pending: state.pending - 1, panicked: state.panicked + 1 },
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

  // fraktor-added: all orderings of submission, shutdown, and task cleanup.
  action step: bool = any { start, stopApplication, finish, unwind, dropOwner, awaitStop, retry }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/dispatch/AbstractDispatcher.scala:208-218
  val invariant: bool = and {
    contract::contractHolds(state.seen, state.finished + state.panicked, state.stopped),
    state.pending + state.finished + state.panicked == state.seen.accepted,
    state.refused == (state.phase != Active),
    state.stopped == (state.phase == Stopped),
    state.externalAlive,
    not(state.cancelled),
  }

  // fraktor-added: two calls outlive both owners and release their leases independently.
  run drainTest = init.then(start).then(start).then(stopApplication).then(dropOwner)
    .expect(state.pending == 2 and state.refused and invariant)
    .then(unwind).then(finish).then(awaitStop).expect(state.finished == 1 and state.stopped and invariant)

  // fraktor-added: no work to drain.
  run idleTest = init.then(dropOwner).then(awaitStop).then(retry).expect(state.stopped and invariant)
}
