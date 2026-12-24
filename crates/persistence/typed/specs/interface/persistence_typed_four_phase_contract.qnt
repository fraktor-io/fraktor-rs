// SPDX-License-Identifier: Apache-2.0
// spec-kind: interface

// Four-phase `EventSourcedEffector` lifecycle on shared `/system` plugin actors
// (`/system/recoveryPermitter`, `AsyncWriteJournal`, `SnapshotStore`).
//
// Apache Pekko v2.0.0 sources:
// - `persistence-typed/src/main/scala/org/apache/pekko/persistence/typed/internal/RequestingRecoveryPermit.scala:34-90`:
//   requests a recovery permit from `/system/recoveryPermitter` before loading snapshots and returns
//   the permit on completion, failure, or termination.
// - `persistence-typed/src/main/scala/org/apache/pekko/persistence/typed/internal/ReplayingSnapshot.scala:62-145`:
//   loads the latest snapshot, falls back to event replay when `snapshot-is-optional = true`, and
//   times out after `recovery-event-timeout` emitting `RecoveryFailed`.
// - `persistence-typed/src/main/scala/org/apache/pekko/persistence/typed/internal/ReplayingEvents.scala:122-275`:
//   delivers signals immediately during recovery (unhandled `Terminated` triggers immediate death
//   pact), triggers a post-recovery snapshot without deletions when replayed events reach
//   `retention.numberOfEvents`, emits `RecoveryCompleted` / `RecoveryFailed`, and enforces
//   `recovery-event-timeout`.
// - `persistence-typed/src/main/scala/org/apache/pekko/persistence/typed/internal/Running.scala:558-566,797-985,1009-1066`:
//   applies events before side effects, saves snapshots at retention boundaries, deletes events and
//   older snapshots after live retention saves, emits `SnapshotCompleted`, `DeleteEventsCompleted`,
//   `DeleteSnapshotsCompleted`, `JournalPersistFailed`, and `JournalPersistRejected`.
// - `persistence-typed/src/main/scala/org/apache/pekko/persistence/typed/internal/EventSourcedBehaviorImpl.scala:145-146,253`:
//   `onPersistFailure` wraps recovery and write failures with backoff supervision while keeping the
//   internal stash outside the supervisor; rejected writes raise `EventRejectedError` and bypass
//   `onPersistFailure`.
//
// Intended differences from Pekko: none in the modeled contract. Bounds: two entities competing for
// one recovery permit (`max_concurrent_recoveries = 1`), `snapshot_every = 2`, `keep_n_snapshots = 1`.
module persistence_typed_four_phase_contract {
  type Action =
    | Init({ optionalSnap: bool, backoff: bool, seeded: int, deleteEvents: bool })
    | Start({ id: int })
    | SnapLoadOk({ id: int })
    | SnapLoadFail({ id: int })
    | ReplayOk({ id: int })
    | RecoveryTimeout({ id: int })
    | RecoveryTerminated({ id: int })
    | SendCmd({ id: int, kind: str })
    | WriteOk({ id: int })
    | WriteFail({ id: int })
    | WriteReject({ id: int })
    | SnapSaveOk({ id: int })
    | BackoffElapsed({ id: int })

  pure val ENTITIES = Set(0, 1)
  pure val SNAP_EVERY = 2
  pure val MAX_STASH = 3

  var lastAction: Action
  var optionalSnap: bool
  var backoff: bool
  var seeded: int
  var deleteEvents: bool
  var phase: List[str]
  var permitHolder: int
  var stateLen: List[int]
  var snapSeq: List[int]
  var deletedEventsTo: List[int]
  var stashedCount: List[int]
  var postRecSnap: List[bool]
  var signals: List[str]

  pure def setAt(xs: List[a], i: int, v: a): List[a] = xs.replaceAt(i, v)
  pure def other(id: int): int = if (id == 0) 1 else 0
  pure def isRecovering(p: str): bool = p == "LoadSnap" or p == "Replay"
  pure def waitsForReady(p: str): bool =
    p == "WaitPermit" or p == "LoadSnap" or p == "Replay" or p == "Persisting" or p == "StoringSnap" or p == "BackingOff"

  pure def grantIfWaiting(phases: List[str], freedId: int): { phases: List[str], holder: int } = {
    val peer = other(freedId)
    if (phases[peer] == "WaitPermit") { phases: setAt(phases, peer, "LoadSnap"), holder: peer }
    else { phases: phases, holder: -1 }
  }

  action initWith(opt: bool, bo: bool, seedCount: int, delEv: bool): bool = all {
    lastAction' = Init({ optionalSnap: opt, backoff: bo, seeded: seedCount, deleteEvents: delEv }),
    optionalSnap' = opt,
    backoff' = bo,
    seeded' = seedCount,
    deleteEvents' = delEv,
    phase' = ["NotStarted", "NotStarted"],
    permitHolder' = -1,
    stateLen' = [0, 0],
    snapSeq' = [0, 0],
    deletedEventsTo' = [0, 0],
    stashedCount' = [0, 0],
    postRecSnap' = [false, false],
    signals' = [],
  }

  action init = {
    nondet opt = oneOf(Set(false, true))
    nondet bo = oneOf(Set(false, true))
    nondet seedCount = oneOf(Set(0, 2))
    nondet delEv = oneOf(Set(false, true))
    // `snapshot-is-optional=true` cannot be combined with `delete-events-on-snapshot=true`.
    all {
      not(opt and delEv),
      initWith(opt, bo, seedCount, delEv),
    }
  }

  action startEntity(id: int): bool = all {
    ENTITIES.contains(id),
    phase[id] == "NotStarted",
    lastAction' = Start({ id: id }),
    optionalSnap' = optionalSnap, backoff' = backoff, seeded' = seeded, deleteEvents' = deleteEvents,
    phase' = setAt(phase, id, if (permitHolder == -1) "LoadSnap" else "WaitPermit"),
    permitHolder' = if (permitHolder == -1) id else permitHolder,
    stateLen' = stateLen, snapSeq' = snapSeq, deletedEventsTo' = deletedEventsTo,
    stashedCount' = stashedCount, postRecSnap' = postRecSnap, signals' = signals,
  }

  action snapLoadOk(id: int): bool = all {
    ENTITIES.contains(id),
    phase[id] == "LoadSnap",
    lastAction' = SnapLoadOk({ id: id }),
    optionalSnap' = optionalSnap, backoff' = backoff, seeded' = seeded, deleteEvents' = deleteEvents,
    phase' = setAt(phase, id, "Replay"),
    permitHolder' = permitHolder,
    stateLen' = stateLen, snapSeq' = snapSeq, deletedEventsTo' = deletedEventsTo,
    stashedCount' = stashedCount, postRecSnap' = postRecSnap, signals' = signals,
  }

  action snapLoadFail(id: int): bool = {
    val nextPhase = if (optionalSnap) "Replay" else if (backoff) "BackingOff" else "Stopped"
    val released = if (optionalSnap) { phases: setAt(phase, id, nextPhase), holder: permitHolder }
      else grantIfWaiting(setAt(phase, id, nextPhase), id)
    all {
      ENTITIES.contains(id),
      phase[id] == "LoadSnap",
      lastAction' = SnapLoadFail({ id: id }),
      optionalSnap' = optionalSnap, backoff' = backoff, seeded' = seeded, deleteEvents' = deleteEvents,
      phase' = released.phases,
      permitHolder' = released.holder,
      stateLen' = stateLen, snapSeq' = snapSeq, deletedEventsTo' = deletedEventsTo,
      stashedCount' = if (nextPhase == "Stopped") setAt(stashedCount, id, 0) else stashedCount,
      postRecSnap' = postRecSnap,
      signals' = if (optionalSnap) signals else signals.append("RecoveryFailed"),
    }
  }

  action replayOk(id: int): bool = {
    val replayed = if (id == 0) seeded else 0
    val newLen = if (stateLen[id] > replayed) stateLen[id] else replayed
    val triggerPostSnap = replayed >= SNAP_EVERY
    val myPhase = if (triggerPostSnap) "StoringSnap" else "Running"
    val released = grantIfWaiting(setAt(phase, id, myPhase), id)
    all {
      ENTITIES.contains(id),
      phase[id] == "Replay",
      lastAction' = ReplayOk({ id: id }),
      optionalSnap' = optionalSnap, backoff' = backoff, seeded' = seeded, deleteEvents' = deleteEvents,
      phase' = released.phases,
      permitHolder' = released.holder,
      stateLen' = setAt(stateLen, id, newLen),
      snapSeq' = snapSeq,
      deletedEventsTo' = deletedEventsTo,
      stashedCount' = if (triggerPostSnap) stashedCount else setAt(stashedCount, id, 0),
      postRecSnap' = setAt(postRecSnap, id, triggerPostSnap),
      signals' = signals.append("RecoveryCompleted"),
    }
  }

  action recoveryTimeout(id: int): bool = {
    val nextPhase = if (backoff) "BackingOff" else "Stopped"
    val released = grantIfWaiting(setAt(phase, id, nextPhase), id)
    all {
      ENTITIES.contains(id),
      isRecovering(phase[id]),
      lastAction' = RecoveryTimeout({ id: id }),
      optionalSnap' = optionalSnap, backoff' = backoff, seeded' = seeded, deleteEvents' = deleteEvents,
      phase' = released.phases,
      permitHolder' = released.holder,
      stateLen' = stateLen, snapSeq' = snapSeq, deletedEventsTo' = deletedEventsTo,
      stashedCount' = if (nextPhase == "Stopped") setAt(stashedCount, id, 0) else stashedCount,
      postRecSnap' = postRecSnap,
      signals' = signals.append("RecoveryFailed"),
    }
  }

  action recoveryTerminated(id: int): bool = {
    val released = grantIfWaiting(setAt(phase, id, "Stopped"), id)
    all {
      ENTITIES.contains(id),
      isRecovering(phase[id]),
      lastAction' = RecoveryTerminated({ id: id }),
      optionalSnap' = optionalSnap, backoff' = backoff, seeded' = seeded, deleteEvents' = deleteEvents,
      phase' = released.phases,
      permitHolder' = released.holder,
      stateLen' = stateLen, snapSeq' = snapSeq, deletedEventsTo' = deletedEventsTo,
      stashedCount' = setAt(stashedCount, id, 0),
      postRecSnap' = postRecSnap,
      signals' = signals.append("TerminatedDeathPact"),
    }
  }

  action sendCmd(id: int, kind: str): bool = all {
    ENTITIES.contains(id),
    Set("Add", "Read").contains(kind),
    phase[id] != "NotStarted",
    phase[id] != "Stopped",
    waitsForReady(phase[id]) implies (kind == "Read" and stashedCount[id] < MAX_STASH),
    lastAction' = SendCmd({ id: id, kind: kind }),
    optionalSnap' = optionalSnap, backoff' = backoff, seeded' = seeded, deleteEvents' = deleteEvents,
    phase' = if (phase[id] == "Running" and kind == "Add") setAt(phase, id, "Persisting") else phase,
    permitHolder' = permitHolder,
    stateLen' = stateLen, snapSeq' = snapSeq, deletedEventsTo' = deletedEventsTo,
    stashedCount' = if (waitsForReady(phase[id])) setAt(stashedCount, id, stashedCount[id] + 1) else stashedCount,
    postRecSnap' = postRecSnap,
    signals' = signals,
  }

  action writeOk(id: int): bool = {
    val nextLen = stateLen[id] + 1
    val shouldSnap = nextLen % SNAP_EVERY == 0
    all {
      ENTITIES.contains(id),
      phase[id] == "Persisting",
      lastAction' = WriteOk({ id: id }),
      optionalSnap' = optionalSnap, backoff' = backoff, seeded' = seeded, deleteEvents' = deleteEvents,
      phase' = setAt(phase, id, if (shouldSnap) "StoringSnap" else "Running"),
      permitHolder' = permitHolder,
      stateLen' = setAt(stateLen, id, nextLen),
      snapSeq' = snapSeq,
      deletedEventsTo' = deletedEventsTo,
      stashedCount' = if (shouldSnap) stashedCount else setAt(stashedCount, id, 0),
      postRecSnap' = setAt(postRecSnap, id, false),
      signals' = signals,
    }
  }

  action writeFail(id: int): bool = {
    val nextPhase = if (backoff) "BackingOff" else "Stopped"
    all {
      ENTITIES.contains(id),
      phase[id] == "Persisting",
      lastAction' = WriteFail({ id: id }),
      optionalSnap' = optionalSnap, backoff' = backoff, seeded' = seeded, deleteEvents' = deleteEvents,
      phase' = setAt(phase, id, nextPhase),
      permitHolder' = permitHolder,
      stateLen' = stateLen, snapSeq' = snapSeq, deletedEventsTo' = deletedEventsTo,
      stashedCount' = if (nextPhase == "Stopped") setAt(stashedCount, id, 0) else stashedCount,
      postRecSnap' = postRecSnap,
      signals' = signals.append("JournalPersistFailed"),
    }
  }

  action writeReject(id: int): bool = all {
    ENTITIES.contains(id),
    phase[id] == "Persisting",
    lastAction' = WriteReject({ id: id }),
    optionalSnap' = optionalSnap, backoff' = backoff, seeded' = seeded, deleteEvents' = deleteEvents,
    phase' = setAt(phase, id, "Stopped"),
    permitHolder' = permitHolder,
    stateLen' = stateLen, snapSeq' = snapSeq, deletedEventsTo' = deletedEventsTo,
    stashedCount' = setAt(stashedCount, id, 0),
    postRecSnap' = postRecSnap,
    signals' = signals.append("JournalPersistRejected"),
  }

  action snapSaveOk(id: int): bool = {
    val seq = stateLen[id]
    val isPost = postRecSnap[id]
    val delUpper = if (not(isPost) and deleteEvents and seq > SNAP_EVERY) seq - SNAP_EVERY else 0
    val withSnap = signals.append("SnapshotCompleted")
    val withDelEv = if (delUpper > 0) withSnap.append("DeleteEventsCompleted") else withSnap
    val withDelSnap = if (delUpper > 1) withDelEv.append("DeleteSnapshotsCompleted") else withDelEv
    all {
      ENTITIES.contains(id),
      phase[id] == "StoringSnap",
      lastAction' = SnapSaveOk({ id: id }),
      optionalSnap' = optionalSnap, backoff' = backoff, seeded' = seeded, deleteEvents' = deleteEvents,
      phase' = setAt(phase, id, "Running"),
      permitHolder' = permitHolder,
      stateLen' = stateLen,
      snapSeq' = setAt(snapSeq, id, seq),
      deletedEventsTo' = if (delUpper > 0) setAt(deletedEventsTo, id, delUpper) else deletedEventsTo,
      stashedCount' = setAt(stashedCount, id, 0),
      postRecSnap' = setAt(postRecSnap, id, false),
      signals' = withDelSnap,
    }
  }

  action backoffElapsed(id: int): bool = all {
    ENTITIES.contains(id),
    phase[id] == "BackingOff",
    lastAction' = BackoffElapsed({ id: id }),
    optionalSnap' = optionalSnap, backoff' = backoff, seeded' = seeded, deleteEvents' = deleteEvents,
    phase' = setAt(phase, id, if (permitHolder == -1) "LoadSnap" else "WaitPermit"),
    permitHolder' = if (permitHolder == -1) id else permitHolder,
    stateLen' = stateLen, snapSeq' = snapSeq, deletedEventsTo' = deletedEventsTo,
    stashedCount' = stashedCount, postRecSnap' = postRecSnap, signals' = signals,
  }

  action step = {
    nondet id = oneOf(ENTITIES)
    nondet kind = oneOf(Set("Add", "Read"))
    any {
      startEntity(id),
      snapLoadOk(id),
      snapLoadFail(id),
      replayOk(id),
      recoveryTimeout(id),
      recoveryTerminated(id),
      sendCmd(id, kind),
      writeOk(id),
      writeFail(id),
      writeReject(id),
      snapSaveOk(id),
      backoffElapsed(id),
    }
  }

  // --- Invariants ---

  // At most one entity holds the single recovery permit at any instant.
  val permitBound = not(isRecovering(phase[0]) and isRecovering(phase[1]))

  // `permitHolder` always agrees with the actively recovering entity.
  val permitHolderMatches = and {
    permitHolder == -1 implies (not(isRecovering(phase[0])) and not(isRecovering(phase[1]))),
    permitHolder == 0 implies isRecovering(phase[0]),
    permitHolder == 1 implies isRecovering(phase[1]),
  }

  // No entity stays queued in `WaitPermit` when the permit is free.
  val noStarvedWaiter = permitHolder == -1 implies (phase[0] != "WaitPermit" and phase[1] != "WaitPermit")

  // Rejected writes never enter `BackingOff` and never leave stashed commands behind.
  val rejectionStops = (lastAction == WriteReject({ id: 0 }) implies (phase[0] == "Stopped" and stashedCount[0] == 0))
    and (lastAction == WriteReject({ id: 1 }) implies (phase[1] == "Stopped" and stashedCount[1] == 0))

  // A running entity has drained its internal stash.
  val runningStashEmpty = (phase[0] == "Running" implies stashedCount[0] == 0)
    and (phase[1] == "Running" implies stashedCount[1] == 0)

  // Optional snapshot and event deletion are mutually exclusive (`BehaviorSetup.scala:88-96`).
  val validConfig = not(optionalSnap and deleteEvents)

  // Deleted events never exceed the latest saved snapshot sequence number.
  val deletedWithinSnapshot = deletedEventsTo[0] <= snapSeq[0] and deletedEventsTo[1] <= snapSeq[1]

  val invariant = all {
    permitBound,
    permitHolderMatches,
    noStarvedWaiter,
    rejectionStops,
    runningStashEmpty,
    validConfig,
    deletedWithinSnapshot,
  }

  // --- Named traces for `quint test` and `quint-connect` MBT ---

  run permitQueueAndTransferTest = initWith(false, false, 0, false)
    .then(startEntity(0))
    .then(startEntity(1)).expect(phase == ["LoadSnap", "WaitPermit"] and permitHolder == 0)
    .then(snapLoadOk(0))
    .then(replayOk(0)).expect(phase == ["Running", "LoadSnap"] and permitHolder == 1)
    .then(snapLoadOk(1))
    .then(replayOk(1)).expect(invariant and phase == ["Running", "Running"] and permitHolder == -1)

  run optionalSnapshotFallbackTest = initWith(true, false, 0, false)
    .then(startEntity(0))
    .then(snapLoadFail(0)).expect(phase[0] == "Replay" and signals == [])
    .then(replayOk(0)).expect(invariant and phase[0] == "Running" and signals == ["RecoveryCompleted"])

  run postRecoverySnapshotNoDeleteTest = initWith(false, false, 2, true)
    .then(startEntity(0))
    .then(snapLoadOk(0))
    .then(replayOk(0)).expect(phase[0] == "StoringSnap" and postRecSnap[0])
    .then(snapSaveOk(0)).expect(invariant and snapSeq[0] == 2 and deletedEventsTo[0] == 0
      and signals == ["RecoveryCompleted", "SnapshotCompleted"])

  run retentionSnapshotAndDeleteTest = initWith(false, false, 0, true)
    .then(startEntity(0)).then(snapLoadOk(0)).then(replayOk(0))
    .then(sendCmd(0, "Add")).then(writeOk(0))
    .then(sendCmd(0, "Add")).then(writeOk(0)).then(snapSaveOk(0))
    .then(sendCmd(0, "Add")).then(writeOk(0))
    .then(sendCmd(0, "Add")).then(writeOk(0)).then(snapSaveOk(0))
    .expect(invariant and snapSeq[0] == 4 and deletedEventsTo[0] == 2)

  run backoffPreservesStashAndRejectStopsTest = initWith(false, true, 0, false)
    .then(startEntity(0)).then(snapLoadOk(0)).then(replayOk(0))
    .then(sendCmd(0, "Add")).then(sendCmd(0, "Read")).expect(stashedCount[0] == 1)
    .then(writeFail(0)).expect(phase[0] == "BackingOff" and stashedCount[0] == 1)
    .then(backoffElapsed(0)).then(snapLoadOk(0)).then(replayOk(0))
    .expect(phase[0] == "Running" and stashedCount[0] == 0)
    .then(sendCmd(0, "Add")).then(writeReject(0))
    .expect(invariant and phase[0] == "Stopped")

  run recoveryTimeoutReturnsPermitTest = initWith(false, false, 0, false)
    .then(startEntity(0)).then(startEntity(1))
    .then(recoveryTimeout(0)).expect(invariant and phase == ["Stopped", "LoadSnap"] and permitHolder == 1)

  run recoveryTimeoutAndSignalDeathPactTest = initWith(false, false, 0, false)
    .then(startEntity(0)).then(startEntity(1))
    .then(recoveryTimeout(0)).expect(phase == ["Stopped", "LoadSnap"] and permitHolder == 1)
    .then(snapLoadOk(1))
    .then(recoveryTerminated(1)).expect(invariant and phase == ["Stopped", "Stopped"] and permitHolder == -1
      and signals == ["RecoveryFailed", "TerminatedDeathPact"])
}
