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

// The phase of a persistence effector, `EffectorPhase`, and the mode it
// writes in, `PersistenceMode` (crates/persistence/domain/src/effector/
// effector_phase.rs and src/persistence_mode.rs), written from Apache Pekko
// v2.0.0 `persistence-typed`:
// - `ReplayingEvents.scala:226-235`: while recovering, a command is stashed,
//   or discarded once a stop was requested.
// - `Running.scala:731-765` (`PersistingEvents`): while a write is in flight,
//   a command is stashed, or discarded once a stop was requested.
// - `StashManagement.scala:43-72`: a command that finds the stash full
//   overflows.
// A stop requested during recovery or a write takes effect when it completes;
// a stopping effector discards commands and then terminates, and a
// terminated one takes no event.
//
// `PersistenceMode` has no Pekko counterpart (#886). It is a value chosen
// when the effector starts, never a phase: `Persisted` writes the journal
// plugin, `Ephemeral` keeps writes in the process, `Deferred` writes nothing.
// No code combines it with the phase yet, so the spec only checks its two
// predicates in every state.
//
// The effector runtime does not exist yet: the replay drives
// `EffectorPhase::on_event` and `on_command` themselves.
module persistence_effector {
  pure val Recovering = "Recovering"
  pure val Ready = "Ready"
  pure val Persisting = "Persisting"
  pure val Stopping = "Stopping"
  pure val Stopped = "Stopped"

  pure val Persisted = "Persisted"
  pure val Ephemeral = "Ephemeral"
  pure val Deferred = "Deferred"
  pure val MODES = Set(Persisted, Ephemeral, Deferred)

  // How many commands the stash holds.
  pure val STASH_CAPACITY: int = 2

  // "Fixed", or the name of a broken effector: "BugCompletionDropsStop",
  // "BugStashWhileStopping", "BugStoppedTakesEvents", "BugOverflowStashes",
  // "BugDeferredRetains" or "BugEphemeralWritesJournal". A misspelt name
  // breaks nothing, so its negative control fails.
  pure val BUG: str = "Fixed"

  // The last action with its arguments, so that a replay can repeat it.
  type Action = Init({ mode: str }) | Event({ event: str }) | Command

  var lastAction: Action
  var phase: str
  // Whether a stop was requested during recovery or a write.
  var stopRequested: bool
  var stashed: int
  // What the latest step did with a command: "Handle", "Stash", "Overflow"
  // or "Discard", or "None" when the step was not a command.
  var decision: str
  // Whether the latest event was legal in its phase.
  var accepted: bool
  var mode: str
  var writesJournal: bool
  var retainsWrites: bool
  // Whether a stop was ever requested, and whether the effector ever stopped.
  var stopAsked: bool
  var everStopped: bool

  pure def writes(bug: str, m: str): bool = m == Persisted or (bug == "BugEphemeralWritesJournal" and m == Ephemeral)

  pure def retains(bug: str, m: str): bool = m == Persisted or m == Ephemeral or (bug == "BugDeferredRetains" and m == Deferred)

  action initIn(bug: str, m: str): bool = all {
    lastAction' = Init({ mode: m }),
    phase' = Recovering,
    stopRequested' = false,
    stashed' = 0,
    decision' = "None",
    accepted' = true,
    mode' = m,
    writesJournal' = writes(bug, m),
    retainsWrites' = retains(bug, m),
    stopAsked' = false,
    everStopped' = false,
  }

  action initPersisted: bool = initIn(BUG, Persisted)
  action initEphemeral: bool = initIn(BUG, Ephemeral)
  action initDeferred: bool = initIn(BUG, Deferred)

  // `EffectorPhase::on_event`: the next phase and stop flag, or `legal = false`.
  pure def eventStep(bug: str, p: str, stop: bool, e: str): { legal: bool, phase: str, stop: bool } =
    if ((p == Recovering and e == "RecoveryCompleted") or (p == Persisting and e == "PersistCompleted"))
      { legal: true, phase: if (stop and bug != "BugCompletionDropsStop") Stopping else Ready, stop: false }
    else if (p == Ready and e == "PersistStarted") { legal: true, phase: Persisting, stop: false }
    else if ((p == Recovering or p == Persisting) and e == "StopRequested") { legal: true, phase: p, stop: true }
    else if ((p == Ready or p == Stopping) and e == "StopRequested") { legal: true, phase: Stopping, stop: false }
    else if (p == Stopping and e == "Terminated") { legal: true, phase: Stopped, stop: false }
    else if (p == Stopped and bug == "BugStoppedTakesEvents" and e == "RecoveryCompleted") { legal: true, phase: Ready, stop: false }
    else { legal: false, phase: p, stop: stop }

  action eventIn(bug: str, e: str): bool = {
    val after = eventStep(bug, phase, stopRequested, e)
    all {
      lastAction' = Event({ event: e }),
      phase' = after.phase,
      stopRequested' = after.stop,
      stashed' = stashed,
      decision' = "None",
      accepted' = after.legal,
      mode' = mode,
      writesJournal' = writesJournal,
      retainsWrites' = retainsWrites,
      stopAsked' = (stopAsked or (after.legal and e == "StopRequested")),
      everStopped' = (everStopped or after.phase == Stopped),
    }
  }

  action recoveryCompleted: bool = eventIn(BUG, "RecoveryCompleted")
  action persistStarted: bool = eventIn(BUG, "PersistStarted")
  action persistCompleted: bool = eventIn(BUG, "PersistCompleted")
  action requestStop: bool = eventIn(BUG, "StopRequested")
  action terminate: bool = eventIn(BUG, "Terminated")

  // `EffectorPhase::on_command`.
  pure def commandStep(bug: str, p: str, stop: bool, held: int): str =
    if (p == Ready) "Handle"
    else if ((p == Recovering or p == Persisting) and (not(stop) or bug == "BugStashWhileStopping"))
      (if (held < STASH_CAPACITY or bug == "BugOverflowStashes") "Stash" else "Overflow")
    else "Discard"

  action commandIn(bug: str): bool = {
    val d = commandStep(bug, phase, stopRequested, stashed)
    all {
      lastAction' = Command,
      phase' = phase,
      stopRequested' = stopRequested,
      stashed' = stashed + if (d == "Stash") 1 else 0,
      decision' = d,
      accepted' = accepted,
      mode' = mode,
      writesJournal' = writesJournal,
      retainsWrites' = retainsWrites,
      stopAsked' = stopAsked,
      everStopped' = everStopped,
    }
  }

  action command: bool = commandIn(BUG)

  action init: bool = {
    nondet m = oneOf(MODES)
    initIn(BUG, m)
  }

  action step: bool = any {
    recoveryCompleted,
    persistStarted,
    persistCompleted,
    requestStop,
    terminate,
    command,
  }

  // --- Invariants ---

  // A terminated effector stays terminated.
  val stoppedIsTerminal: bool = everStopped implies phase == Stopped

  // A stop, once requested, is never lost: the effector is not ready again.
  val stopIsNeverLost: bool = stopAsked implies phase != Ready

  // The stop flag is set only while a recovery or a write is in flight.
  val stopWaitsOnlyForInFlightWork: bool = stopRequested implies (phase == Recovering or phase == Persisting)

  // A command is stashed only while recovery or a write is in flight and no
  // stop was requested, and the stash never holds more than its capacity.
  val stashIsBounded: bool = all {
    stashed <= STASH_CAPACITY,
    decision == "Stash" implies ((phase == Recovering or phase == Persisting) and not(stopRequested)),
  }

  // `PersistenceMode`: only `Persisted` writes the journal plugin, and every
  // mode but `Deferred` keeps its writes for recovery.
  val modeDecidesWhatIsKept: bool = all {
    writesJournal == (mode == Persisted),
    retainsWrites == (mode != Deferred),
  }

  val invariant: bool = all {
    stoppedIsTerminal,
    stopIsNeverLost,
    stopWaitsOnlyForInFlightWork,
    stashIsBounded,
    modeDecidesWhatIsKept,
  }

  // --- Positive runs ---

  // Recovering stashes commands, then the effector handles them; a write
  // stashes until the store confirms it.
  run recoverThenPersistTest =
    initPersisted
      .then(command)
      .expect(invariant and decision == "Stash" and stashed == 1)
      .then(recoveryCompleted)
      .then(command)
      .expect(invariant and phase == Ready and decision == "Handle")
      .then(persistStarted)
      .then(command)
      .expect(invariant and phase == Persisting and decision == "Stash" and stashed == 2)
      .then(persistCompleted)
      .expect(invariant and phase == Ready and writesJournal and retainsWrites)

  // A command that finds the stash full overflows.
  run fullStashOverflowsTest =
    initEphemeral
      .then(command)
      .then(command)
      .then(command)
      .expect(invariant and decision == "Overflow" and stashed == STASH_CAPACITY and not(writesJournal) and retainsWrites)

  // A stop during recovery discards commands and takes effect when recovery
  // completes; the effector then terminates and takes no more events.
  run stopDuringRecoveryTest =
    initDeferred
      .then(requestStop)
      .then(command)
      .expect(invariant and phase == Recovering and stopRequested and decision == "Discard")
      .then(recoveryCompleted)
      .expect(invariant and phase == Stopping)
      .then(terminate)
      .then(recoveryCompleted)
      .expect(invariant and phase == Stopped and not(accepted) and not(retainsWrites))

  // A stop during a write takes effect when the write completes.
  run stopDuringWriteTest =
    initPersisted
      .then(recoveryCompleted)
      .then(persistStarted)
      .then(requestStop)
      .then(persistCompleted)
      .expect(invariant and phase == Stopping and not(stopRequested))
      .then(command)
      .expect(invariant and decision == "Discard")

  // An event that is illegal in its phase changes nothing.
  run illegalEventChangesNothingTest =
    initEphemeral
      .then(persistCompleted)
      .expect(invariant and phase == Recovering and not(accepted))
      .then(recoveryCompleted)
      .then(terminate)
      .expect(invariant and phase == Ready and not(accepted))

  // --- Negative controls (broken effectors must violate `invariant`) ---

  run bugCompletionDropsStopViolatesInvariantTest =
    initIn("BugCompletionDropsStop", Persisted)
      .then(eventIn("BugCompletionDropsStop", "StopRequested"))
      .then(eventIn("BugCompletionDropsStop", "RecoveryCompleted"))
      .expect(not(stopIsNeverLost))

  run bugStashWhileStoppingViolatesInvariantTest =
    initPersisted
      .then(requestStop)
      .then(commandIn("BugStashWhileStopping"))
      .expect(not(stashIsBounded))

  run bugStoppedTakesEventsViolatesInvariantTest =
    initPersisted
      .then(recoveryCompleted)
      .then(requestStop)
      .then(terminate)
      .then(eventIn("BugStoppedTakesEvents", "RecoveryCompleted"))
      .expect(not(stoppedIsTerminal))

  run bugOverflowStashesViolatesInvariantTest =
    initPersisted
      .then(command)
      .then(command)
      .then(commandIn("BugOverflowStashes"))
      .expect(not(stashIsBounded))

  run bugDeferredRetainsViolatesInvariantTest =
    initIn("BugDeferredRetains", Deferred)
      .expect(not(modeDecidesWhatIsKept))

  run bugEphemeralWritesJournalViolatesInvariantTest =
    initIn("BugEphemeralWritesJournal", Ephemeral)
      .expect(not(modeDecidesWhatIsKept))
}
