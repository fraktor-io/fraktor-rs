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

// What the caller of a bundle learns when an actor stops (#2400).
//
// Pekko v2.0.0 source:
//   persistence/src/main/scala/org/apache/pekko/persistence/Eventsourced.scala
//     716-727, 806-819  a failed recovery and a recovery that takes too long stop the actor
//     901-908           a failed write stops the actor
//   persistence/src/main/scala/org/apache/pekko/persistence/journal/AsyncWriteJournal.scala
//     257-258           a write that takes too long is a failed write
//   persistence-typed/src/main/scala/org/apache/pekko/persistence/typed/internal/
//     EventSourcedBehaviorImpl.scala:253, 299-301   the typed actor can restart after a failure
//
// Deliberate differences from Pekko:
//   - Pekko stops the actor itself, and a watcher is told. A bundle does not own the actor, so it
//     returns the failure and the command to stop or to wait.
//   - A caller can shut the driver down, or drop the future of the Tokio bundle. Pekko has no such
//     calls. Nobody receives the result of a dropped future: the next call says that the actor
//     stopped or waits.
//
// `persistence_write_failure` (kernel) models the actor itself.
module persistence_bundle_stop {
  // The last action with its arguments, so that a replay can repeat it.
  type Action =
    | Start({ bundle: str, restarts: bool })
    | Recover
    | InterruptRecovery({ at: str, by: str })
    | Persist
    | InterruptPersist({ by: str })
    | DropRecovery({ at: str })
    | DropPersist
    | Restart
    | RequestStop

  var lastAction: Action
  var bundle: str
  var restarts: bool
  var stored: int
  // What a replay compares: the actor, and what the last call returned.
  var phase: str
  var result: str
  var failure: str
  var command: str

  type Answer = { result: str, failure: str, command: str }

  pure def answer(result: str): Answer = { result: result, failure: "none", command: "none" }

  pure def commandIn(p: str): str = if (p == "waiting") "wait" else "stop"

  // The answer of a call that ended early, for an actor that is now in `after`.
  pure def interrupted(b: str, by: str, failure: str, after: str): Answer =
    if (b == "std") { result: by, failure: failure, command: commandIn(after) }
    else { result: by, failure: failure, command: commandIn(after) }

  pure def refusal(p: str): Answer = if (p == "waiting") answer("restartPending") else answer("stopped")

  action start(b: str, r: bool): bool = all {
    lastAction' = Start({ bundle: b, restarts: r }),
    bundle' = b,
    restarts' = r,
    stored' = 0,
    phase' = "new",
    result' = "started",
    failure' = "none",
    command' = "none",
  }

  action init = {
    nondet b = Set("std", "tokio").oneOf()
    nondet r = Set(false, true).oneOf()
    start(b, r)
  }

  action become(by: Action, after: str, rows: int, told: Answer): bool = all {
    lastAction' = by,
    bundle' = bundle,
    restarts' = restarts,
    stored' = rows,
    phase' = after,
    result' = told.result,
    failure' = told.failure,
    command' = told.command,
  }

  val recovers = phase == "new" or phase == "waiting"
  val refuses = phase == "waiting" or phase == "stopped"
  val afterWriteFailure = if (restarts) "waiting" else "stopped"

  // A recovery reads the snapshot, then the highest number, then the events, if there are any.
  def reaches(at: str): bool = at != "replay" or stored > 0

  action recover = all {
    phase == "new" or refuses,
    if (refuses) become(Recover, phase, stored, refusal(phase))
    else become(Recover, "ready", stored, answer("ok")),
  }

  action persist = all {
    phase == "ready" or refuses,
    if (refuses) become(Persist, phase, stored, refusal(phase))
    else become(Persist, "ready", stored + 1, answer("ok")),
  }

  action restart = all {
    phase == "waiting",
    become(Restart, "ready", stored, answer("ok")),
  }

  // A driver that is shut down does not even start the first read.
  action interruptRecovery(at: str, by: str): bool = all {
    recovers,
    reaches(at),
    by == "timedOut" or at == "snapshot",
    become(InterruptRecovery({ at: at, by: by }), "stopped", stored, interrupted(bundle, by, "recoveryFailed", "stopped")),
  }

  action interruptPersist(by: str): bool = all {
    phase == "ready",
    become(
      InterruptPersist({ by: by }), afterWriteFailure, stored,
      interrupted(bundle, by, "persistFailed", afterWriteFailure)
    ),
  }

  action dropRecovery(at: str): bool = all {
    bundle == "tokio",
    recovers,
    reaches(at),
    become(DropRecovery({ at: at }), "stopped", stored, answer("dropped")),
  }

  action dropPersist = all {
    bundle == "tokio",
    phase == "ready",
    become(DropPersist, afterWriteFailure, stored, answer("dropped")),
  }

  action requestStop = all {
    phase == "ready" or phase == "waiting",
    become(RequestStop, "stopped", stored, answer("stopRequested")),
  }

  action step = any {
    recover,
    persist,
    restart,
    any {
      interruptRecovery("snapshot", "timedOut"),
      interruptRecovery("highest", "timedOut"),
      interruptRecovery("replay", "timedOut"),
      interruptRecovery("snapshot", "shutDown"),
    },
    any { interruptPersist("timedOut"), interruptPersist("shutDown") },
    any { dropRecovery("snapshot"), dropRecovery("highest"), dropRecovery("replay") },
    dropPersist,
    requestStop,
  }

  val interruptionIsReported = (result == "timedOut" or result == "shutDown") implies {
    failure != "none" and command == commandIn(phase)
  }

  val okMeansReady = result == "ok" implies phase == "ready"

  val refusalNamesTheState = and {
    result == "stopped" implies phase == "stopped",
    result == "restartPending" implies phase == "waiting",
  }

  val invariant = interruptionIsReported and okMeansReady and refusalNamesTheState

  // --- runs ---

  run stdWriteTimeoutTest =
    start("std", false)
      .then(recover)
      .then(persist)
      .then(interruptPersist("timedOut")).expect(command == "stop")
      .then(persist).expect(result == "stopped")
      .then(recover).expect(invariant and result == "stopped")

  run tokioWriteTimeoutTest =
    start("tokio", false)
      .then(recover)
      .then(persist)
      .then(interruptPersist("timedOut")).expect(command == "stop")
      .then(persist).expect(result == "stopped")
      .then(recover).expect(invariant and result == "stopped")

  run stdRestartTest =
    start("std", true)
      .then(recover)
      .then(persist)
      .then(interruptPersist("shutDown")).expect(command == "wait")
      .then(persist).expect(result == "restartPending")
      .then(recover).expect(result == "restartPending")
      .then(restart)
      .then(interruptPersist("timedOut"))
      .then(interruptRecovery("replay", "timedOut"))
      .then(recover).expect(invariant and result == "stopped")

  run tokioRestartTest =
    start("tokio", true)
      .then(recover)
      .then(persist)
      .then(interruptPersist("shutDown")).expect(command == "wait")
      .then(persist).expect(result == "restartPending")
      .then(recover).expect(result == "restartPending")
      .then(restart)
      .then(interruptPersist("timedOut"))
      .then(interruptRecovery("replay", "timedOut"))
      .then(recover).expect(invariant and result == "stopped")

  run stdRecoveryTimeoutTest =
    start("std", true)
      .then(interruptRecovery("highest", "timedOut")).expect(command == "stop")
      .then(recover).expect(invariant and result == "stopped")

  run tokioRecoveryTimeoutTest =
    start("tokio", true)
      .then(interruptRecovery("highest", "timedOut")).expect(command == "stop")
      .then(recover).expect(invariant and result == "stopped")

  run stdShutdownTest =
    start("std", false)
      .then(interruptRecovery("snapshot", "shutDown")).expect(command == "stop")
      .then(persist).expect(invariant and result == "stopped")

  run tokioShutdownTest =
    start("tokio", false)
      .then(interruptRecovery("snapshot", "shutDown")).expect(command == "stop")
      .then(persist).expect(invariant and result == "stopped")

  run droppedWriteTest =
    start("tokio", false)
      .then(recover)
      .then(dropPersist)
      .then(persist).expect(result == "stopped")
      .then(recover).expect(invariant and result == "stopped")

  run droppedWriteWithRestartTest =
    start("tokio", true)
      .then(recover)
      .then(persist)
      .then(dropPersist)
      .then(recover).expect(result == "restartPending")
      .then(dropRecovery("replay"))
      .then(recover).expect(invariant and result == "stopped")

  run requestedStopTest =
    start("std", true)
      .then(recover)
      .then(interruptPersist("timedOut"))
      .then(requestStop)
      .then(recover).expect(invariant and result == "stopped")
}
