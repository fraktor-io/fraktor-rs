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
    | Init({ optionalSnap: bool, backoff: bool, seeded: int, deleteEvents: bool, teardownFails: bool, firstBehavior: str })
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
    | SignalDuringWrite({ id: int })
    | SnapSaveOk({ id: int })
    | SnapSignalFail({ id: int })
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
  // The sequence number of the snapshot that the current recovery started from.
  var loadedSnap: List[int]
  var deletedSnapsTo: List[int]
  // The length of the state that the last signal during a write saw.
  var signalLen: List[int]
  // The length of the state that the snapshot predicate saw last.
  var predicateLen: List[int]
  var signals: List[str]
  // Whether the handlers of `PreRestart` and `PostStop` fail.
  var teardownFails: bool
  // What a completed recovery ends in: a behavior that is "Alive", "Stopped" or "Failed".
  var firstBehavior: str
  // Whether the current incarnation has completed its recovery.
  var reachedRunning: List[bool]
  // The teardown signal whose handler failed last in the current incarnation, and what became of its error.
  var teardown: List[str]

  pure def setAt(xs: List[a], i: int, v: a): List[a] = xs.replaceAt(i, v)
  pure def other(id: int): int = if (id == 0) 1 else 0
  pure def isRecovering(p: str): bool = p == "LoadSnap" or p == "Replay"
  pure def waitsForReady(p: str): bool =
    p == "WaitPermit" or p == "LoadSnap" or p == "Replay" or p == "Persisting" or p == "StoringSnap"
      or p == "HeldSnap" or p == "BackingOff"

  // The handler of a teardown signal fails. During recovery the error is caught and logged
  // (`RequestingRecoveryPermit.scala:69-75`, `ReplayingSnapshot.scala:88-102`, `ReplayingEvents.scala:122-129`).
  // Once `Running` has begun it leaves the behavior (`Running.scala:287-294`). A backoff restart sends
  // `PreRestart`, a stop `PostStop`.
  pure def failedTeardown(fails: bool, nextPhase: str, running: bool): str =
    if (not(fails)) "None"
    else if (nextPhase == "BackingOff") { if (running) "PreRestartPropagated" else "PreRestartCaught" }
    else if (nextPhase == "Stopped") { if (running) "PostStopPropagated" else "PostStopCaught" }
    else "None"

  pure def grantIfWaiting(phases: List[str], freedId: int): { phases: List[str], holder: int } = {
    val peer = other(freedId)
    if (phases[peer] == "WaitPermit") { phases: setAt(phases, peer, "LoadSnap"), holder: peer }
    else { phases: phases, holder: -1 }
  }

  action initTeardown(opt: bool, bo: bool, seedCount: int, delEv: bool, fails: bool, first: str): bool = all {
    lastAction' = Init({ optionalSnap: opt, backoff: bo, seeded: seedCount, deleteEvents: delEv, teardownFails: fails, firstBehavior: first }),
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
    loadedSnap' = [0, 0], deletedSnapsTo' = [0, 0], signalLen' = [0, 0], predicateLen' = [0, 0],
    signals' = [],
    teardownFails' = fails, firstBehavior' = first, reachedRunning' = [false, false], teardown' = ["None", "None"],
  }

  action initWith(opt: bool, bo: bool, seedCount: int, delEv: bool): bool =
    initTeardown(opt, bo, seedCount, delEv, false, "Alive")

  action init = {
    nondet opt = oneOf(Set(false, true))
    nondet bo = oneOf(Set(false, true))
    nondet seedCount = oneOf(Set(0, 2))
    nondet delEv = oneOf(Set(false, true))
    nondet fails = oneOf(Set(false, true))
    nondet first = oneOf(Set("Alive", "Stopped", "Failed"))
    // `snapshot-is-optional=true` cannot be combined with `delete-events-on-snapshot=true`.
    all {
      not(opt and delEv),
      initTeardown(opt, bo, seedCount, delEv, fails, first),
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
    stashedCount' = stashedCount, postRecSnap' = postRecSnap,
    loadedSnap' = loadedSnap, deletedSnapsTo' = deletedSnapsTo, signalLen' = signalLen, predicateLen' = predicateLen, signals' = signals,
    teardownFails' = teardownFails, firstBehavior' = firstBehavior, reachedRunning' = reachedRunning, teardown' = teardown,
  }

  action snapLoadOk(id: int): bool = all {
    ENTITIES.contains(id),
    phase[id] == "LoadSnap",
    lastAction' = SnapLoadOk({ id: id }),
    optionalSnap' = optionalSnap, backoff' = backoff, seeded' = seeded, deleteEvents' = deleteEvents,
    phase' = setAt(phase, id, "Replay"),
    permitHolder' = permitHolder,
    stateLen' = stateLen, snapSeq' = snapSeq, deletedEventsTo' = deletedEventsTo,
    stashedCount' = stashedCount, postRecSnap' = postRecSnap,
    loadedSnap' = setAt(loadedSnap, id, snapSeq[id]),
    deletedSnapsTo' = deletedSnapsTo, signalLen' = signalLen, predicateLen' = predicateLen, signals' = signals,
    teardownFails' = teardownFails, firstBehavior' = firstBehavior, reachedRunning' = reachedRunning, teardown' = teardown,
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
      loadedSnap' = if (optionalSnap) setAt(loadedSnap, id, 0) else loadedSnap,
      deletedSnapsTo' = deletedSnapsTo, signalLen' = signalLen, predicateLen' = predicateLen,
      signals' = if (optionalSnap) signals else signals.append("RecoveryFailed"),
      teardownFails' = teardownFails, firstBehavior' = firstBehavior, reachedRunning' = reachedRunning,
      teardown' = setAt(teardown, id, failedTeardown(teardownFails, nextPhase, false)),
    }
  }

  action replayOk(id: int): bool = {
    val stored = if (id == 0) seeded else 0
    val newLen = if (stateLen[id] > stored) stateLen[id] else stored
    // Only the events after the loaded snapshot are replayed (`ReplayingEvents.scala:324-329`).
    val replayed = newLen - loadedSnap[id]
    val triggerPostSnap = replayed >= SNAP_EVERY
    // The first behavior takes over after the snapshot. One that has ended stops the actor.
    val myPhase = if (triggerPostSnap) "StoringSnap" else if (firstBehavior == "Alive") "Running" else "Stopped"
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
      loadedSnap' = loadedSnap, deletedSnapsTo' = deletedSnapsTo, signalLen' = signalLen, predicateLen' = predicateLen,
      signals' = signals.append("RecoveryCompleted"),
      teardownFails' = teardownFails, firstBehavior' = firstBehavior, reachedRunning' = setAt(reachedRunning, id, true),
      teardown' = setAt(teardown, id, failedTeardown(teardownFails, myPhase, true)),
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
      loadedSnap' = loadedSnap, deletedSnapsTo' = deletedSnapsTo, signalLen' = signalLen, predicateLen' = predicateLen,
      signals' = signals.append("RecoveryFailed"),
      teardownFails' = teardownFails, firstBehavior' = firstBehavior, reachedRunning' = reachedRunning,
      teardown' = setAt(teardown, id, failedTeardown(teardownFails, nextPhase, false)),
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
      loadedSnap' = loadedSnap, deletedSnapsTo' = deletedSnapsTo, signalLen' = signalLen, predicateLen' = predicateLen,
      signals' = signals.append("TerminatedDeathPact"),
      teardownFails' = teardownFails, firstBehavior' = firstBehavior, reachedRunning' = reachedRunning,
      teardown' = setAt(teardown, id, failedTeardown(teardownFails, "Stopped", false)),
    }
  }

  // The snapshot predicate is asked only when retention does not take a snapshot anyway
  // (`BehaviorSetup.scala:188-199`).
  def asksPredicate(id: int, kind: str): bool =
    phase[id] == "Running" and kind != "Read" and (stateLen[id] + 1) % SNAP_EVERY != 0

  // A single event shows the predicate the state after it, a batch the state before it, also when the
  // batch has one event only (`Running.scala:579,618-619`).
  def predicateSees(id: int, kind: str): int = if (kind == "Add") stateLen[id] + 1 else stateLen[id]

  // `Add` persists one event, `AddBatch` a batch of one event.
  action sendCmd(id: int, kind: str): bool = all {
    ENTITIES.contains(id),
    Set("Add", "AddBatch", "Read").contains(kind),
    phase[id] != "NotStarted",
    phase[id] != "Stopped",
    waitsForReady(phase[id]) implies (kind == "Read" and stashedCount[id] < MAX_STASH),
    lastAction' = SendCmd({ id: id, kind: kind }),
    optionalSnap' = optionalSnap, backoff' = backoff, seeded' = seeded, deleteEvents' = deleteEvents,
    phase' = if (phase[id] == "Running" and kind != "Read") setAt(phase, id, "Persisting") else phase,
    permitHolder' = permitHolder,
    stateLen' = stateLen, snapSeq' = snapSeq, deletedEventsTo' = deletedEventsTo,
    stashedCount' = if (waitsForReady(phase[id])) setAt(stashedCount, id, stashedCount[id] + 1) else stashedCount,
    postRecSnap' = postRecSnap,
    loadedSnap' = loadedSnap, deletedSnapsTo' = deletedSnapsTo, signalLen' = signalLen,
    predicateLen' = if (asksPredicate(id, kind)) setAt(predicateLen, id, predicateSees(id, kind)) else predicateLen,
    signals' = signals,
    teardownFails' = teardownFails, firstBehavior' = firstBehavior, reachedRunning' = reachedRunning, teardown' = teardown,
  }

  // Until the write succeeds, a signal handler sees the state before it (`Running.scala:731-734,878-889`).
  action signalDuringWrite(id: int): bool = all {
    ENTITIES.contains(id),
    phase[id] == "Persisting",
    lastAction' = SignalDuringWrite({ id: id }),
    optionalSnap' = optionalSnap, backoff' = backoff, seeded' = seeded, deleteEvents' = deleteEvents,
    phase' = phase,
    permitHolder' = permitHolder,
    stateLen' = stateLen, snapSeq' = snapSeq, deletedEventsTo' = deletedEventsTo,
    stashedCount' = stashedCount,
    postRecSnap' = postRecSnap,
    loadedSnap' = loadedSnap, deletedSnapsTo' = deletedSnapsTo, signalLen' = setAt(signalLen, id, stateLen[id]), predicateLen' = predicateLen,
    signals' = signals,
    teardownFails' = teardownFails, firstBehavior' = firstBehavior, reachedRunning' = reachedRunning, teardown' = teardown,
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
      loadedSnap' = loadedSnap, deletedSnapsTo' = deletedSnapsTo, signalLen' = signalLen, predicateLen' = predicateLen,
      signals' = signals,
      teardownFails' = teardownFails, firstBehavior' = firstBehavior, reachedRunning' = reachedRunning, teardown' = teardown,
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
      loadedSnap' = loadedSnap, deletedSnapsTo' = deletedSnapsTo, signalLen' = signalLen, predicateLen' = predicateLen,
      signals' = signals.append("JournalPersistFailed"),
      teardownFails' = teardownFails, firstBehavior' = firstBehavior, reachedRunning' = reachedRunning,
      teardown' = setAt(teardown, id, failedTeardown(teardownFails, nextPhase, true)),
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
    loadedSnap' = loadedSnap, deletedSnapsTo' = deletedSnapsTo, signalLen' = signalLen, predicateLen' = predicateLen,
    signals' = signals.append("JournalPersistRejected"),
    teardownFails' = teardownFails, firstBehavior' = firstBehavior, reachedRunning' = reachedRunning,
    teardown' = setAt(teardown, id, failedTeardown(teardownFails, "Stopped", true)),
  }

  // The end of the range that retention deletes after a snapshot at `seq`. The snapshot after a
  // recovery deletes nothing.
  pure def keptFrom(isPost: bool, seq: int): int = if (not(isPost) and seq > SNAP_EVERY) seq - SNAP_EVERY else 0

  // With event deletion, the snapshots are deleted once the events are gone, and the snapshot at the
  // end of the range stays (`Running.scala:926-943,1050-1066`).
  pure def snapshotsDeletedTo(before: int, withEvents: bool, upper: int): int = {
    val last = if (withEvents) upper - 1 else upper
    if (last > 0) last else before
  }

  pure def afterSnapshotSaved(sent: List[str], withEvents: bool, upper: int): List[str] = {
    val saved = sent.append("SnapshotCompleted")
    val events = if (withEvents and upper > 0) saved.append("DeleteEventsCompleted") else saved
    if (snapshotsDeletedTo(0, withEvents, upper) > 0) events.append("DeleteSnapshotsCompleted") else events
  }

  action snapSaveOk(id: int): bool = {
    val seq = stateLen[id]
    val isPost = postRecSnap[id]
    val delUpper = if (deleteEvents) keptFrom(isPost, seq) else 0
    val nextPhase = if (isPost and firstBehavior != "Alive") "Stopped" else "Running"
    all {
      ENTITIES.contains(id),
      phase[id] == "StoringSnap",
      lastAction' = SnapSaveOk({ id: id }),
      optionalSnap' = optionalSnap, backoff' = backoff, seeded' = seeded, deleteEvents' = deleteEvents,
      phase' = setAt(phase, id, nextPhase),
      permitHolder' = permitHolder,
      stateLen' = stateLen,
      snapSeq' = setAt(snapSeq, id, seq),
      deletedEventsTo' = if (delUpper > 0) setAt(deletedEventsTo, id, delUpper) else deletedEventsTo,
      stashedCount' = setAt(stashedCount, id, 0),
      postRecSnap' = setAt(postRecSnap, id, false),
      loadedSnap' = loadedSnap,
      deletedSnapsTo' = setAt(deletedSnapsTo, id, snapshotsDeletedTo(deletedSnapsTo[id], deleteEvents, keptFrom(isPost, seq))),
      signalLen' = signalLen, predicateLen' = predicateLen,
      signals' = afterSnapshotSaved(signals, deleteEvents, keptFrom(isPost, seq)),
      teardownFails' = teardownFails, firstBehavior' = firstBehavior, reachedRunning' = reachedRunning,
      teardown' = setAt(teardown, id, failedTeardown(teardownFails, nextPhase, true)),
    }
  }

  // The snapshot is saved, but the handler of `SnapshotCompleted` fails and a supervisor resumes. The
  // side effects of the command do not run, and the aggregate keeps waiting (`Running.scala:958-980`).
  action snapSignalFail(id: int): bool = {
    val seq = stateLen[id]
    val isPost = postRecSnap[id]
    val delUpper = if (deleteEvents) keptFrom(isPost, seq) else 0
    all {
      ENTITIES.contains(id),
      phase[id] == "StoringSnap",
      not(isPost),
      lastAction' = SnapSignalFail({ id: id }),
      optionalSnap' = optionalSnap, backoff' = backoff, seeded' = seeded, deleteEvents' = deleteEvents,
      phase' = setAt(phase, id, "HeldSnap"),
      permitHolder' = permitHolder,
      stateLen' = stateLen,
      snapSeq' = setAt(snapSeq, id, seq),
      deletedEventsTo' = setAt(deletedEventsTo, id, if (delUpper > 0) delUpper else deletedEventsTo[id]),
      stashedCount' = stashedCount,
      postRecSnap' = setAt(postRecSnap, id, false),
      loadedSnap' = loadedSnap,
      deletedSnapsTo' = setAt(deletedSnapsTo, id, snapshotsDeletedTo(deletedSnapsTo[id], deleteEvents, keptFrom(isPost, seq))),
      signalLen' = signalLen, predicateLen' = predicateLen,
      signals' = afterSnapshotSaved(signals, deleteEvents, keptFrom(isPost, seq)),
      teardownFails' = teardownFails, firstBehavior' = firstBehavior, reachedRunning' = reachedRunning, teardown' = teardown,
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
    stashedCount' = stashedCount, postRecSnap' = postRecSnap,
    loadedSnap' = loadedSnap, deletedSnapsTo' = deletedSnapsTo, signalLen' = signalLen, predicateLen' = predicateLen, signals' = signals,
    teardownFails' = teardownFails, firstBehavior' = firstBehavior,
    reachedRunning' = setAt(reachedRunning, id, false), teardown' = setAt(teardown, id, "None"),
  }

  action step = {
    nondet id = oneOf(ENTITIES)
    nondet kind = oneOf(Set("Add", "AddBatch", "Read"))
    any {
      startEntity(id),
      snapLoadOk(id),
      snapLoadFail(id),
      replayOk(id),
      recoveryTimeout(id),
      recoveryTerminated(id),
      sendCmd(id, kind),
      signalDuringWrite(id),
      writeOk(id),
      writeFail(id),
      writeReject(id),
      snapSaveOk(id),
      snapSignalFail(id),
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

  // Retention keeps the newest batch, so it never deletes the snapshots of that batch.
  val keptSnapshotsStay = ENTITIES.forall(id => deletedSnapsTo[id] > 0 implies deletedSnapsTo[id] <= snapSeq[id] - SNAP_EVERY)

  // The snapshot after a recovery follows only when a whole batch was replayed.
  val postRecoverySnapshotNeeded = ENTITIES.forall(id =>
    postRecSnap[id] and phase[id] == "StoringSnap" implies stateLen[id] - loadedSnap[id] >= SNAP_EVERY)

  // A failed snapshot signal handler never lets the side effects run.
  val failedSignalHolds = ENTITIES.forall(id => lastAction == SnapSignalFail({ id: id }) implies phase[id] == "HeldSnap")

  // A signal during a write never sees an event that may still be refused.
  val signalSeesCommitted = ENTITIES.forall(id =>
    lastAction == SignalDuringWrite({ id: id }) implies signalLen[id] == stateLen[id])

  // The snapshot predicate sees a single event applied, and the event of a batch not yet applied.
  val predicateSeesItsState = ENTITIES.forall(id => (stateLen[id] + 1) % SNAP_EVERY != 0 implies and {
    lastAction == SendCmd({ id: id, kind: "Add" }) implies predicateLen[id] == stateLen[id] + 1,
    lastAction == SendCmd({ id: id, kind: "AddBatch" }) implies predicateLen[id] == stateLen[id],
  })

  // The error of a failing teardown handler is caught exactly until the recovery is complete, also
  // when the first behavior has already ended.
  val teardownErrorFollowsRecovery = ENTITIES.forall(id => and {
    Set("PreRestartCaught", "PostStopCaught").contains(teardown[id]) implies not(reachedRunning[id]),
    Set("PreRestartPropagated", "PostStopPropagated").contains(teardown[id]) implies reachedRunning[id],
  })

  // Every teardown runs the failing handler.
  val teardownHandlerRuns = ENTITIES.forall(id =>
    teardownFails and Set("Stopped", "BackingOff").contains(phase[id]) implies teardown[id] != "None")

  val invariant = all {
    permitBound,
    permitHolderMatches,
    noStarvedWaiter,
    rejectionStops,
    runningStashEmpty,
    validConfig,
    deletedWithinSnapshot,
    keptSnapshotsStay,
    postRecoverySnapshotNeeded,
    failedSignalHolds,
    signalSeesCommitted,
    predicateSeesItsState,
    teardownErrorFollowsRecovery,
    teardownHandlerRuns,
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

  run snapshotDeletionWithoutEventDeletionTest = initWith(false, false, 0, false)
    .then(startEntity(0)).then(snapLoadOk(0)).then(replayOk(0))
    .then(sendCmd(0, "Add")).then(writeOk(0))
    .then(sendCmd(0, "Add")).then(writeOk(0)).then(snapSaveOk(0))
    .then(sendCmd(0, "Add")).then(writeOk(0))
    .then(sendCmd(0, "Add")).then(writeOk(0)).then(snapSaveOk(0))
    .expect(invariant and snapSeq[0] == 4 and deletedEventsTo[0] == 0 and deletedSnapsTo[0] == 2
      and signals == ["RecoveryCompleted", "SnapshotCompleted", "SnapshotCompleted", "DeleteSnapshotsCompleted"])

  run restartFromSnapshotReplaysNothingTest = initWith(false, true, 2, false)
    .then(startEntity(0)).then(snapLoadOk(0)).then(replayOk(0)).expect(phase[0] == "StoringSnap")
    .then(snapSaveOk(0)).then(sendCmd(0, "Add")).then(writeFail(0))
    .then(backoffElapsed(0)).then(snapLoadOk(0)).then(replayOk(0))
    .expect(invariant and phase[0] == "Running" and loadedSnap[0] == 2 and stateLen[0] == 2)

  run failedSnapshotSignalHoldsEffectsTest = initWith(false, false, 0, false)
    .then(startEntity(0)).then(snapLoadOk(0)).then(replayOk(0))
    .then(sendCmd(0, "Add")).then(writeOk(0))
    .then(sendCmd(0, "Add")).then(sendCmd(0, "Read")).then(writeOk(0))
    .then(snapSignalFail(0)).expect(phase[0] == "HeldSnap" and snapSeq[0] == 2 and stashedCount[0] == 1)
    .then(sendCmd(0, "Read")).expect(invariant and phase[0] == "HeldSnap" and stashedCount[0] == 2)

  run signalDuringWriteSeesCommittedStateTest = initWith(false, false, 0, false)
    .then(startEntity(0)).then(snapLoadOk(0)).then(replayOk(0))
    .then(sendCmd(0, "Add")).then(writeOk(0))
    .then(sendCmd(0, "Add")).then(signalDuringWrite(0)).expect(signalLen[0] == 1 and phase[0] == "Persisting")
    .then(writeOk(0)).expect(invariant and stateLen[0] == 2 and signalLen[0] == 1)

  run predicateSeesStateAfterEventOrBeforeBatchTest = initWith(false, false, 0, false)
    .then(startEntity(0)).then(snapLoadOk(0)).then(replayOk(0))
    .then(sendCmd(0, "Add")).expect(predicateLen[0] == 1).then(writeOk(0))
    .then(sendCmd(0, "Add")).expect(predicateLen[0] == 1).then(writeOk(0)).then(snapSaveOk(0))
    .then(sendCmd(0, "AddBatch")).expect(predicateLen[0] == 2)
    .then(writeOk(0)).expect(invariant and stateLen[0] == 3)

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

  run recoveryTeardownErrorIsCaughtTest = initTeardown(false, true, 0, false, true, "Alive")
    .then(startEntity(0)).then(startEntity(1))
    .then(snapLoadFail(0)).expect(phase == ["BackingOff", "LoadSnap"] and teardown[0] == "PreRestartCaught")
    .then(snapLoadOk(1))
    .then(recoveryTerminated(1)).expect(phase[1] == "Stopped" and teardown[1] == "PostStopCaught")
    .then(backoffElapsed(0)).then(snapLoadOk(0)).expect(teardown[0] == "None")
    .then(recoveryTimeout(0)).expect(invariant and phase[0] == "BackingOff" and teardown[0] == "PreRestartCaught")

  run recoveryStopTeardownErrorIsCaughtTest = initTeardown(false, false, 0, false, true, "Alive")
    .then(startEntity(0)).then(startEntity(1))
    .then(snapLoadFail(0)).then(snapLoadOk(1)).then(recoveryTimeout(1))
    .expect(invariant and phase == ["Stopped", "Stopped"] and teardown == ["PostStopCaught", "PostStopCaught"])

  run runningTeardownErrorPropagatesTest = initTeardown(false, true, 0, false, true, "Alive")
    .then(startEntity(0)).then(snapLoadOk(0)).then(replayOk(0))
    .then(sendCmd(0, "Add")).then(writeFail(0))
    .expect(phase[0] == "BackingOff" and teardown[0] == "PreRestartPropagated")
    .then(backoffElapsed(0)).then(snapLoadOk(0)).then(replayOk(0))
    .then(sendCmd(0, "Add")).then(writeReject(0))
    .expect(invariant and phase[0] == "Stopped" and teardown[0] == "PostStopPropagated")

  run firstStoppedTeardownErrorPropagatesTest = initTeardown(false, false, 2, false, true, "Stopped")
    .then(startEntity(1)).then(startEntity(0)).then(snapLoadOk(1))
    .then(replayOk(1)).expect(phase == ["LoadSnap", "Stopped"] and teardown[1] == "PostStopPropagated")
    .then(snapLoadOk(0)).then(replayOk(0)).expect(phase[0] == "StoringSnap" and teardown[0] == "None")
    .then(snapSaveOk(0)).expect(invariant and phase[0] == "Stopped" and teardown[0] == "PostStopPropagated")

  run firstFailedTeardownErrorPropagatesTest = initTeardown(false, true, 2, false, true, "Failed")
    .then(startEntity(1)).then(startEntity(0)).then(snapLoadOk(1))
    .then(replayOk(1)).expect(phase == ["LoadSnap", "Stopped"] and teardown[1] == "PostStopPropagated")
    .then(snapLoadOk(0)).then(replayOk(0)).then(snapSaveOk(0))
    .expect(invariant and phase[0] == "Stopped" and teardown[0] == "PostStopPropagated")
}

// Proves `invariant` for runs of any length: it holds at the start, and one step from any state that
// keeps `inductive` keeps it. `quint verify` checks this module, and the replays use the contract above.
module persistence_typed_four_phase_induction {
  import persistence_typed_four_phase_contract as effector

  pure val PHASES = Set("NotStarted", "WaitPermit", "LoadSnap", "Replay", "Running", "Persisting", "StoringSnap",
    "HeldSnap", "BackingOff", "Stopped")
  pure val TEARDOWNS = Set("None", "PreRestartCaught", "PostStopCaught", "PreRestartPropagated", "PostStopPropagated")

  // The trace has started in any state, and has not taken its step.
  var isAnywhere: bool

  // The free start covers every state that keeps this, so the ranges below are checked as well.
  val inRange = all {
    Set(0, 2).contains(effector::seeded),
    Set("Alive", "Stopped", "Failed").contains(effector::firstBehavior),
    Set(-1, 0, 1).contains(effector::permitHolder),
    effector::ENTITIES.forall(id => and {
      PHASES.contains(effector::phase[id]),
      TEARDOWNS.contains(effector::teardown[id]),
      effector::stashedCount[id] >= 0,
      effector::stashedCount[id] <= effector::MAX_STASH,
    }),
  }

  // A snapshot never holds more events than the state.
  val snapshotWithinState = effector::ENTITIES.forall(id =>
    0 <= effector::snapSeq[id] and effector::snapSeq[id] <= effector::stateLen[id])

  // The phase tells whether the recovery of the incarnation is complete, until the incarnation ends.
  val runningFollowsPhase = effector::ENTITIES.forall(id => and {
    Set("NotStarted", "WaitPermit", "LoadSnap", "Replay").contains(effector::phase[id])
      implies not(effector::reachedRunning[id]),
    Set("Running", "Persisting", "StoringSnap", "HeldSnap").contains(effector::phase[id])
      implies effector::reachedRunning[id],
  })

  val inductive = all { inRange, snapshotWithinState, runningFollowsPhase, effector::invariant }

  // Any state. `step` goes on from those that keep `inductive` only. The lengths and sequence numbers
  // have no bound. `lastAction`, `signals`, `signalLen` and `predicateLen` have one value each: no
  // action decides by them, and the invariants read the last two only right after the step that sets them.
  action anywhere = {
    nondet opt = oneOf(Set(false, true))
    nondet bo = oneOf(Set(false, true))
    nondet seedCount = oneOf(Set(0, 2))
    nondet delEv = oneOf(Set(false, true))
    nondet fails = oneOf(Set(false, true))
    nondet first = oneOf(Set("Alive", "Stopped", "Failed"))
    nondet holder = oneOf(Set(-1, 0, 1))
    nondet phase0 = PHASES.oneOf()
    nondet phase1 = PHASES.oneOf()
    nondet teardown0 = TEARDOWNS.oneOf()
    nondet teardown1 = TEARDOWNS.oneOf()
    nondet reached0 = oneOf(Set(false, true))
    nondet reached1 = oneOf(Set(false, true))
    nondet post0 = oneOf(Set(false, true))
    nondet post1 = oneOf(Set(false, true))
    nondet stashed0 = 0.to(effector::MAX_STASH).oneOf()
    nondet stashed1 = 0.to(effector::MAX_STASH).oneOf()
    nondet len0 = Int.oneOf()
    nondet len1 = Int.oneOf()
    nondet snap0 = Int.oneOf()
    nondet snap1 = Int.oneOf()
    nondet loaded0 = Int.oneOf()
    nondet loaded1 = Int.oneOf()
    nondet events0 = Int.oneOf()
    nondet events1 = Int.oneOf()
    nondet snaps0 = Int.oneOf()
    nondet snaps1 = Int.oneOf()
    all {
      effector::lastAction' = effector::Init({ optionalSnap: opt, backoff: bo, seeded: seedCount, deleteEvents: delEv, teardownFails: fails, firstBehavior: first }),
      effector::optionalSnap' = opt,
      effector::backoff' = bo,
      effector::seeded' = seedCount,
      effector::deleteEvents' = delEv,
      effector::teardownFails' = fails,
      effector::firstBehavior' = first,
      effector::permitHolder' = holder,
      effector::phase' = [phase0, phase1],
      effector::teardown' = [teardown0, teardown1],
      effector::reachedRunning' = [reached0, reached1],
      effector::postRecSnap' = [post0, post1],
      effector::stashedCount' = [stashed0, stashed1],
      effector::stateLen' = [len0, len1],
      effector::snapSeq' = [snap0, snap1],
      effector::loadedSnap' = [loaded0, loaded1],
      effector::deletedEventsTo' = [events0, events1],
      effector::deletedSnapsTo' = [snaps0, snaps1],
      effector::signalLen' = [0, 0],
      effector::predicateLen' = [0, 0],
      effector::signals' = [],
    }
  }

  action init = any {
    all { isAnywhere' = false, effector::init },
    all { isAnywhere' = true, anywhere },
  }

  action step = all { isAnywhere, inductive, isAnywhere' = false, effector::step }

  // `isAnywhere or inductive`. The checker takes the parts of a `forall` one by one, which is quicker.
  val invariant = (if (isAnywhere) Set() else Set(true)).forall(_ => inductive)
}
