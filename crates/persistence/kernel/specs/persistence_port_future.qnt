// SPDX-License-Identifier: Apache-2.0
// spec-kind: interface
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

// Rust Future polling has no Pekko counterpart. For one operation on a
// synchronous worker, the host latches notifications and decides when a
// deadline or shutdown interrupts a wait.
// No storage, thread scheduler or assumption about Drop running is needed.
//
// Pekko v2.0.0 source: none. In Pekko the plugin returns a Scala Future, for example
// persistence/src/main/scala/org/apache/pekko/persistence/journal/AsyncRecovery.scala:57-58, and
// no thread waits for it.
//
// Deliberate differences: every state variable (`phase`, `polls`, `waits`, `notified`,
// `terminalCount`) is new. A Rust future runs only while it is polled, so a synchronous host has
// to poll it, sleep until a wake, and end the wait at a deadline or shutdown.
module persistence_port_future {
  // The last action with its arguments, so that a replay can repeat it.
  type Action = Init | Pending | Wait | Wake | Resume | Ready | Interrupt({ reason: str })

  var lastAction: Action
  var phase: str
  var polls: int
  var waits: int
  var notified: bool
  var terminalCount: int

  action init = all {
    lastAction' = Init,
    phase' = "pollable", polls' = 0, waits' = 0,
    notified' = false, terminalCount' = 0,
  }

  action pending = all {
    lastAction' = Pending,
    phase == "pollable",
    phase' = "pending", polls' = polls + 1, waits' = waits,
    notified' = notified, terminalCount' = terminalCount,
  }

  action wait = all {
    lastAction' = Wait,
    phase == "pending",
    phase' = "waiting", polls' = polls, waits' = waits + 1,
    notified' = notified, terminalCount' = terminalCount,
  }

  // A wake can race entry to wait, repeat, or arrive after the result.
  action wake = all {
    lastAction' = Wake,
    phase != "pollable",
    phase' = phase, polls' = polls, waits' = waits,
    notified' = true, terminalCount' = terminalCount,
  }

  action resume = all {
    lastAction' = Resume,
    phase == "waiting" and notified,
    phase' = "pollable", polls' = polls, waits' = waits,
    notified' = false, terminalCount' = terminalCount,
  }

  action ready = all {
    lastAction' = Ready,
    phase == "pollable",
    phase' = "ready", polls' = polls + 1, waits' = waits,
    notified' = notified, terminalCount' = terminalCount + 1,
  }

  action interrupt(reason: str): bool = all {
    lastAction' = Interrupt({ reason: reason }),
    phase == "waiting",
    phase' = reason, polls' = polls, waits' = waits,
    notified' = notified, terminalCount' = terminalCount + 1,
  }

  action shutdown = interrupt("shutdown")
  action timeout = interrupt("timeout")

  action step = any { pending, wake, wait, resume, ready, shutdown, timeout }

  val terminal = Set("ready", "shutdown", "timeout").contains(phase)
  val onlyTerminalCompletes = terminalCount == (if (terminal) 1 else 0)
  val oneWaitPerPending = polls == waits + (if (phase == "pending" or phase == "ready") 1 else 0)
  val resumeConsumesWake = phase == "pollable" implies not(notified)
  val invariant = onlyTerminalCompletes and oneWaitPerPending and resumeConsumesWake

  run immediateTest = init.then(ready).expect(invariant and polls == 1)
  run wakeBeforeWaitTest = init.then(pending).then(wake).then(wake)
    .expect(invariant and notified and terminalCount == 0)
    .then(wait).then(resume).then(ready).then(wake)
    .expect(invariant and polls == 2 and terminalCount == 1)
  run delayedWakeTest = init.then(pending).then(wait).then(wake).then(resume)
    .then(pending).then(wait).then(wake).then(resume).then(ready)
    .expect(invariant and waits == 2 and terminalCount == 1)
  run shutdownTest = init.then(pending).then(wait).then(shutdown).then(wake)
    .expect(invariant and phase == "shutdown" and polls == 1)
  run timeoutTest = init.then(pending).then(wake).then(wait).then(timeout)
    .expect(invariant and phase == "timeout" and polls == 1)
}
