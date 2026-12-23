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

// Time limits of the storage calls that go through the Tokio supervisor (#2420).
//
// Pekko v2.0.0 sources (persistence/src/main):
// - resources/reference.conf:127 recovery-event-timeout 30 s, :131 journal call-timeout 10 s,
//   :192 snapshot call-timeout 20 s, :232 durable state recovery-timeout 30 s
// - journal/AsyncWriteJournal.scala:219, 257-258, 428 (read of the highest number, write, delete)
// - snapshot/SnapshotStore.scala:55, 68, 88, 109 (load, save, delete)
// - Eventsourced.scala:638-641, 758-763 (the recovering actor counts the snapshot load and the replay from its
//   request), journal/AsyncWriteJournal.scala:348-358 (the journal limits the read of the highest number, and
//   not the replay)
// - Eventsourced.scala:640, 719, 727, 762, 782, 808-816 (a recovery that fails or times out stops the
//   actor), :901-908 (a write that fails stops the actor)
// - persistence-typed state/internal/Recovering.scala:57-63, 152-155 and
//   DurableStateStoreInteractions.scala:39 (a durable state write has no limit)
//
// Deliberate differences:
// - The direct calls of both bundles have no default limit, because they would drop the work of the store (#2511).
// - A replay limit covers one page. Pekko starts it again with each interval of 30 s that brought an event.
// - There is no circuit breaker state: a failed call does not make later calls fail at once.
// - `writeFailed` only says that the actor accepts no more work. #2400 decides if it stops or restarts.
module persistence_operation_timeouts {
  type Action =
    | Init
    | InitUnlimited
    | Submit({ id: str, kind: str })
    // A call that blocks its thread keeps the later calls to the journal waiting.
    | BlockJournal
    | ReleaseJournal
    | Tick
    | Answer({ id: str })
    | RunActor({ kind: str })

  // `timer` is what the supervisor counts for the call itself. `served` is the time since the store received the
  // call, and `age` the time since the request.
  type Call = { kind: str, timer: int, served: int, age: int }

  var lastAction: Action
  var unlimited: bool
  var journalBlocked: bool
  var now: int
  var calls: str -> Call
  var phases: str -> str
  var actor: str
  var actorKind: str

  pure val TICK = 5
  pure val IDS = Set("a", "b", "c")
  pure val RECOVERY = Set("loadSnapshot", "readHighest", "replay")
  pure val KINDS = Set("loadSnapshot", "saveSnapshot", "readHighest", "replay", "write", "getState", "upsertState")

  pure val JOURNAL = Set("readHighest", "replay", "write")

  // The limit of the call itself in seconds, or 0 for no limit.
  pure def pekkoCallLimit(kind: str): int =
    if (kind.in(Set("readHighest", "write"))) 10
    else if (kind.in(Set("loadSnapshot", "saveSnapshot"))) 20
    else 0

  // The limit of the actor for a step of its recovery, or 0 for no limit.
  pure def pekkoRecoveryLimit(kind: str): int =
    if (kind.in(RECOVERY) or kind == "getState") 30 else 0

  def callLimit(kind: str): int = if (unlimited) 0 else pekkoCallLimit(kind)
  def recoveryLimit(kind: str): int = if (unlimited) 0 else pekkoRecoveryLimit(kind)

  pure def isReached(limit: int, time: int): bool = limit > 0 and time >= limit

  def isRunning(id: str): bool = phases.get(id) == "running"
  // A waiting call is behind the blocked call of the journal.
  def isOpen(id: str): bool = isRunning(id) or phases.get(id) == "waiting"

  action initWith(noLimits: bool): bool = all {
    unlimited' = noLimits,
    journalBlocked' = false,
    now' = 0,
    calls' = IDS.mapBy(_ => { kind: "none", timer: 0, served: 0, age: 0 }),
    phases' = IDS.mapBy(_ => "none"),
    actor' = "none",
    actorKind' = "none",
  }

  action init = all { lastAction' = Init, initWith(false) }
  action initUnlimited = all { lastAction' = InitUnlimited, initWith(true) }

  action submit(id: str, kind: str): bool = all {
    phases.get(id) == "none",
    lastAction' = Submit({ id: id, kind: kind }),
    calls' = calls.set(id, { kind: kind, timer: 0, served: 0, age: 0 }),
    phases' = phases.set(id, if (journalBlocked and kind.in(JOURNAL)) "waiting" else "running"),
    unlimited' = unlimited, journalBlocked' = journalBlocked, now' = now, actor' = actor, actorKind' = actorKind,
  }

  action blockJournal = all {
    not(journalBlocked),
    lastAction' = BlockJournal,
    journalBlocked' = true,
    unlimited' = unlimited, now' = now, calls' = calls, phases' = phases, actor' = actor, actorKind' = actorKind,
  }

  // The journal receives the calls that waited, also those that have ended for their caller.
  action releaseJournal = all {
    journalBlocked,
    lastAction' = ReleaseJournal,
    journalBlocked' = false,
    phases' = IDS.mapBy(id => if (phases.get(id) == "waiting") "running" else phases.get(id)),
    unlimited' = unlimited, now' = now, calls' = calls, actor' = actor, actorKind' = actorKind,
  }

  // The calls run side by side, each with its own limits.
  action tick = all {
    IDS.exists(isOpen) and now < 60,
    lastAction' = Tick,
    now' = now + TICK,
    calls' = IDS.mapBy(id =>
      val call = calls.get(id)
      if (isRunning(id)) { ...call, timer: call.timer + TICK, served: call.served + TICK, age: call.age + TICK }
      else if (isOpen(id)) { ...call, age: call.age + TICK }
      else call
    ),
    phases' = IDS.mapBy(id =>
      val call = calls.get(id)
      val callEnds = isRunning(id) and isReached(callLimit(call.kind), call.timer + TICK)
      val recoveryEnds = isOpen(id) and isReached(recoveryLimit(call.kind), call.age + TICK)
      if (callEnds or recoveryEnds) "timedOut" else phases.get(id)
    ),
    unlimited' = unlimited, journalBlocked' = journalBlocked, actor' = actor, actorKind' = actorKind,
  }

  action answer(id: str): bool = all {
    isRunning(id),
    lastAction' = Answer({ id: id }),
    calls' = calls,
    phases' = phases.set(id, "answered"),
    unlimited' = unlimited, journalBlocked' = journalBlocked, now' = now, actor' = actor, actorKind' = actorKind,
  }

  // A new actor whose store never answers `kind`. The call runs until its limit.
  action runActor(kind: str): bool = all {
    not(IDS.exists(isOpen)) and not(unlimited),
    lastAction' = RunActor({ kind: kind }),
    now' = now + (if (kind == "replay") recoveryLimit(kind) else callLimit(kind)),
    actorKind' = kind,
    actor' = if (kind.in(RECOVERY)) "stopped" else if (kind == "write") "writeFailed" else "ready",
    unlimited' = unlimited, journalBlocked' = journalBlocked, calls' = calls, phases' = phases,
  }

  action step = {
    nondet id = IDS.oneOf()
    nondet kind = KINDS.oneOf()
    nondet actorCall = RECOVERY.union(Set("write", "saveSnapshot")).oneOf()
    any {
      submit(id, kind),
      blockJournal,
      releaseJournal,
      tick,
      answer(id),
      runActor(actorCall),
    }
  }

  val calledIds = IDS.filter(id => calls.get(id).kind != "none")

  // A call that never gets an answer ends, unless the configuration or Pekko sets no limit.
  val silentCallEnds = calledIds.forall(id =>
    val call = calls.get(id)
    (not(unlimited) and isOpen(id)) implies and {
      not(isReached(pekkoCallLimit(call.kind), call.served)),
      not(isReached(pekkoRecoveryLimit(call.kind), call.age)),
    }
  )
  // The limit of a call counts from the moment when the store receives it, and the limit of a recovery step from its
  // request, whatever else is open.
  val fullLimit = calledIds.forall(id =>
    val call = calls.get(id)
    phases.get(id) == "timedOut" implies or {
      isReached(pekkoCallLimit(call.kind), call.served),
      isReached(pekkoRecoveryLimit(call.kind), call.age),
    }
  )
  val unlimitedNeverTimesOut = unlimited implies calledIds.forall(id => phases.get(id) != "timedOut")
  val failedRecoveryStops = actorKind.in(RECOVERY) implies actor == "stopped"
  val failedWriteEnds = actorKind == "write" implies actor == "writeFailed"
  val failedSaveKeepsActor = actorKind == "saveSnapshot" implies actor == "ready"

  val invariant = and {
    silentCallEnds, fullLimit, unlimitedNeverTimesOut,
    failedRecoveryStops, failedWriteEnds, failedSaveKeepsActor,
  }

  run silentCallsEndTest = init
    .then(submit("a", "readHighest")).then(2.reps(_ => tick))
    .then(submit("b", "loadSnapshot")).then(4.reps(_ => tick))
    .then(submit("c", "getState")).then(6.reps(_ => tick))
    .expect(IDS.forall(id => phases.get(id) == "timedOut") and now == 60)

  run overlappingCallsTest = init
    .then(submit("a", "replay")).then(submit("b", "readHighest"))
    .then(2.reps(_ => tick))
    .expect(isRunning("a") and phases.get("b") == "timedOut")
    .then(4.reps(_ => tick))
    .expect(phases.get("a") == "timedOut")

  run answersInTimeTest = init
    .then(submit("a", "write")).then(submit("b", "saveSnapshot")).then(tick)
    .then(answer("a")).then(2.reps(_ => tick)).then(answer("b"))
    .expect(phases.get("a") == "answered" and phases.get("b") == "answered")

  // The time behind the blocked call counts for the steps of a recovery, and not for the write.
  run waitingCallsTest = init
    .then(blockJournal)
    .then(submit("a", "readHighest")).then(submit("b", "write")).then(2.reps(_ => tick))
    .then(submit("c", "replay")).then(4.reps(_ => tick))
    .expect(phases == Map("a" -> "timedOut", "b" -> "waiting", "c" -> "waiting"))
    .then(releaseJournal).then(tick)
    .expect(phases == Map("a" -> "timedOut", "b" -> "running", "c" -> "running"))
    .then(tick)
    .expect(phases == Map("a" -> "timedOut", "b" -> "timedOut", "c" -> "timedOut") and now == 40)

  run unlimitedCallTest = init
    .then(submit("a", "upsertState")).then(tick).then(submit("b", "readHighest"))
    .then(2.reps(_ => tick))
    .expect(phases.get("b") == "timedOut")
    .then(7.reps(_ => tick))
    .expect(isRunning("a"))
    .then(answer("a"))

  run configuredUnlimitedTest = initUnlimited
    .then(submit("a", "replay")).then(submit("b", "readHighest"))
    .then(8.reps(_ => tick))
    .expect(isRunning("a") and isRunning("b"))
    .then(answer("a")).then(answer("b"))

  run actorAfterTimeoutTest = init
    .then(runActor("loadSnapshot")).then(runActor("readHighest")).then(runActor("replay"))
    .then(runActor("write")).then(runActor("saveSnapshot"))
    .expect(actor == "ready" and now == 90)
}
