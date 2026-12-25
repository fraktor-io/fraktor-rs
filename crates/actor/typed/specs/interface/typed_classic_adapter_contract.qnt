// SPDX-License-Identifier: Apache-2.0
// spec-kind: interface
// The typed and classic adapter (#1882), modeling the contract of Pekko v2.0.0:
// - `actor-typed/src/main/scala/org/apache/pekko/actor/typed/scaladsl/adapter/package.scala`
//   (`toClassic`, `toTyped`, `spawn`, `watch`, `stop`, `actorOf`)
// - `actor-typed/src/main/scala/org/apache/pekko/actor/typed/internal/adapter/ActorAdapter.scala`
//   (`supervisorStrategy`: a typed child is stopped, a classic child is
//   decided by the classic `defaultDecider`; `recordChildFailure` for a
//   watched child; `rethrowTypedFailure = false`)
// - `actor-typed/src/main/scala/org/apache/pekko/actor/typed/internal/adapter/ActorRefAdapter.scala`
//   (`tell` sends the message as it is)
//
// Written from the contract, not from the Rust code. One typed actor
// `adapted`, started through the adapter, is the parent of at most one
// classic child `classic` (`actorOf`) and one typed child `typed` (`spawn`,
// not started through the adapter). Each action is one delivery the system
// is driven through to rest, so every state is one the MBT replay observes.
//
// Messages:
// - `adapted` takes its messages both as a classic actor sends them (raw,
//   through `toClassic`/`toTyped`) and as a typed reference sends them.
// - `typed`, started by a typed context (`spawn`), also takes its own
//   messages sent raw through `toClassic`/`toTyped` (#2287) as well as those
//   sent through its typed references; a raw message of another type fails
//   it, as a message of another class fails a Pekko behavior.
// - `classic` takes raw messages.
//
// Three Rust-specific abnormal transitions are part of the contract:
// - in-flight/deferred (`failClassicThenTell`): a message queued behind the
//   one that fails the classic child is handled by its next incarnation;
// - an unexecuted `Drop` (`tellThroughDroppedRef`): the `toTyped` reference
//   dropped before the system runs does not take back the message it sent;
// - callback re-entrance (`armRespawn`, then a termination): the parent's
//   `Terminated` handler starts and watches a new classic child from inside
//   the signal, and the termination's bookkeeping, done before the signal,
//   does not undo that watch.
//
// Scope & check size: bounded by `max_steps` in
// `quint-verify/typed_classic_adapter.json`.
module typed_classic_adapter {
  pure val Absent = "absent"
  pure val Running = "running"
  pure val Stopped = "stopped"
  pure val Classic = "classic"
  pure val Typed = "typed"
  pure val Children = Set(Classic, Typed)

  pure val NoFailure = "none"
  pure val MessageFailure = "message"
  pure val InitFailure = "init"
  pure val NoDirective = "none"
  pure val Restart = "Restart"
  pure val Stop = "Stop"

  // Observed by the MBT replay.
  var classicStatus: str
  var classicStarts: int
  var typedStatus: str
  var signals: List[str]
  var handled: List[str]
  // The contract's bookkeeping.
  var watched: Set[str]
  var recorded: Set[str]
  var respawnArmed: bool
  var adaptedCrashed: bool
  var typedRawCrashed: bool
  var droppedSent: int
  var watchedThrows: int
  var lastClassicFailure: str
  var lastClassicDirective: str
  var lastTypedDirective: str
  var respawned: bool
  var typedTracked: bool
  var adaptedStarts: int

  // `ActorAdapter.supervisorStrategy`: a typed child stops; a classic child
  // restarts after an exception and stops after a failure to start.
  pure def decide(child: str, failure: str): str =
    if (child == Typed) Stop
    else if (failure == InitFailure) Stop
    else Restart

  pure def signalOf(child: str, failed: bool): str =
    if (child == Classic) { if (failed) "ChildFailed(classic)" else "Terminated(classic)" }
    else { if (failed) "ChildFailed(typed)" else "Terminated(typed)" }

  // What the classic child records for a message: its incarnation, so the
  // replay tells which incarnation handled the message.
  pure def classicLabel(incarnation: int): str =
    if (incarnation == 1) "classic:raw@1"
    else if (incarnation == 2) "classic:raw@2"
    else if (incarnation == 3) "classic:raw@3"
    else "classic:raw@more"

  pure def countOf(entries: List[str], entry: str): int =
    entries.foldl(0, (acc, x) => if (x == entry) acc + 1 else acc)

  action init = all {
    classicStatus' = Absent,
    classicStarts' = 0,
    typedStatus' = Absent,
    signals' = [],
    handled' = [],
    watched' = Set(),
    recorded' = Set(),
    respawnArmed' = false,
    adaptedCrashed' = false,
    typedRawCrashed' = false,
    watchedThrows' = 0,
    droppedSent' = 0,
    lastClassicFailure' = NoFailure,
    lastClassicDirective' = NoDirective,
    lastTypedDirective' = NoDirective,
    respawned' = false,
    typedTracked' = true,
    adaptedStarts' = 1,
  }

  // The classic child has stopped. A watched child is signalled, with
  // `ChildFailed` when its failure was recorded; the watch and the record
  // end before the signal, and an armed parent starts and watches a new
  // classic child from inside the signal.
  action classicTerminates(failedAtStart: bool): bool = {
    val isWatched = watched.contains(Classic)
    val respawn = isWatched and respawnArmed
    val afterTermination = watched.exclude(Set(Classic))
    all {
      signals' = if (isWatched) signals.append(signalOf(Classic, recorded.contains(Classic))) else signals,
      recorded' = recorded.exclude(Set(Classic)),
      watched' = if (respawn) afterTermination.union(Set(Classic)) else afterTermination,
      classicStatus' = if (respawn) Running else Stopped,
      classicStarts' = if (respawn) 1 else if (failedAtStart) 0 else classicStarts,
      respawned' = respawn,
      typedTracked' = typedTracked,
      adaptedStarts' = adaptedStarts,
    }
  }

  action typedTerminates: bool = {
    val isWatched = watched.contains(Typed)
    all {
      signals' = if (isWatched) signals.append(signalOf(Typed, recorded.contains(Typed))) else signals,
      recorded' = recorded.exclude(Set(Typed)),
      watched' = watched.exclude(Set(Typed)),
      typedStatus' = Stopped,
    }
  }

  action spawnClassic: bool = all {
    classicStatus != Running,
    classicStatus' = Running,
    classicStarts' = 1,
    watched' = watched.exclude(Set(Classic)),
    recorded' = recorded.exclude(Set(Classic)),
    typedStatus' = typedStatus,
    signals' = signals,
    handled' = handled,
    respawnArmed' = respawnArmed,
    adaptedCrashed' = adaptedCrashed,
    typedRawCrashed' = typedRawCrashed,
    watchedThrows' = watchedThrows,
    droppedSent' = droppedSent,
    lastClassicFailure' = lastClassicFailure,
    lastClassicDirective' = lastClassicDirective,
    lastTypedDirective' = lastTypedDirective,
    respawned' = false,
    typedTracked' = typedTracked,
    adaptedStarts' = adaptedStarts,
  }

  // `actorOf` of a classic child that throws in its constructor, then
  // `watch` of it, in one handling of the parent.
  action spawnFailingClassicWatched: bool = {
    val directive = decide(Classic, InitFailure)
    all {
      classicStatus != Running,
      lastClassicFailure' = InitFailure,
      lastClassicDirective' = directive,
      // The child is watched and its failure recorded before it stops.
      val isWatched = true
      all {
        signals' = signals.append(signalOf(Classic, isWatched)),
        recorded' = recorded.exclude(Set(Classic)),
        watched' = if (respawnArmed) watched.exclude(Set(Classic)).union(Set(Classic)) else watched.exclude(Set(Classic)),
        classicStatus' = if (respawnArmed) Running else Stopped,
        classicStarts' = if (respawnArmed) 1 else 0,
        respawned' = respawnArmed,
        typedTracked' = typedTracked,
        adaptedStarts' = adaptedStarts,
      },
      typedStatus' = typedStatus,
      handled' = handled,
      respawnArmed' = respawnArmed,
      adaptedCrashed' = adaptedCrashed,
      typedRawCrashed' = typedRawCrashed,
      watchedThrows' = watchedThrows,
      droppedSent' = droppedSent,
      lastTypedDirective' = lastTypedDirective,
    }
  }

  action spawnTyped: bool = all {
    typedStatus != Running,
    typedStatus' = Running,
    watched' = watched.exclude(Set(Typed)),
    recorded' = recorded.exclude(Set(Typed)),
    classicStatus' = classicStatus,
    classicStarts' = classicStarts,
    signals' = signals,
    handled' = handled,
    respawnArmed' = respawnArmed,
    adaptedCrashed' = adaptedCrashed,
    typedRawCrashed' = typedRawCrashed,
    watchedThrows' = watchedThrows,
    droppedSent' = droppedSent,
    lastClassicFailure' = lastClassicFailure,
    lastClassicDirective' = lastClassicDirective,
    lastTypedDirective' = lastTypedDirective,
    respawned' = respawned,
    typedTracked' = true,
    adaptedStarts' = adaptedStarts,
  }

  // WatchSpec.scala:100-162. Stop supervision changes how the child fails,
  // but leaves the same observable spawn and termination states.
  action spawnSupervisedTyped = spawnTyped

  action watch(child: str): bool = all {
    Children.contains(child),
    if (child == Classic) classicStatus == Running else typedStatus == Running,
    watched' = watched.union(Set(child)),
    recorded' = recorded,
    classicStatus' = classicStatus,
    classicStarts' = classicStarts,
    typedStatus' = typedStatus,
    signals' = signals,
    handled' = handled,
    respawnArmed' = respawnArmed,
    adaptedCrashed' = adaptedCrashed,
    typedRawCrashed' = typedRawCrashed,
    watchedThrows' = watchedThrows,
    droppedSent' = droppedSent,
    lastClassicFailure' = lastClassicFailure,
    lastClassicDirective' = lastClassicDirective,
    lastTypedDirective' = lastTypedDirective,
    respawned' = respawned,
    typedTracked' = typedTracked,
    adaptedStarts' = adaptedStarts,
  }

  action armRespawn: bool = all {
    not(respawnArmed),
    respawnArmed' = true,
    watched' = watched,
    recorded' = recorded,
    classicStatus' = classicStatus,
    classicStarts' = classicStarts,
    typedStatus' = typedStatus,
    signals' = signals,
    handled' = handled,
    adaptedCrashed' = adaptedCrashed,
    typedRawCrashed' = typedRawCrashed,
    watchedThrows' = watchedThrows,
    droppedSent' = droppedSent,
    lastClassicFailure' = lastClassicFailure,
    lastClassicDirective' = lastClassicDirective,
    lastTypedDirective' = lastTypedDirective,
    respawned' = respawned,
    typedTracked' = typedTracked,
    adaptedStarts' = adaptedStarts,
  }

  // A classic actor tells `adapted` through `toClassic` (raw), or a typed
  // reference tells it (carried).
  action tellAdapted(raw: bool): bool = all {
    handled' = handled.append(if (raw) "adapted:raw" else "adapted:carried"),
    adaptedCrashed' = adaptedCrashed,
    typedRawCrashed' = typedRawCrashed,
    watched' = watched,
    recorded' = recorded,
    classicStatus' = classicStatus,
    classicStarts' = classicStarts,
    typedStatus' = typedStatus,
    signals' = signals,
    respawnArmed' = respawnArmed,
    watchedThrows' = watchedThrows,
    droppedSent' = droppedSent,
    lastClassicFailure' = lastClassicFailure,
    lastClassicDirective' = lastClassicDirective,
    lastTypedDirective' = lastTypedDirective,
    respawned' = respawned,
    typedTracked' = typedTracked,
    adaptedStarts' = adaptedStarts,
  }

  // A `toTyped` reference to `adapted` sends a message and is dropped before
  // the system runs: the message is still delivered.
  action tellThroughDroppedRef: bool = all {
    watchedThrows' = watchedThrows,
    droppedSent' = droppedSent + 1,
    handled' = handled.append("adapted:dropped"),
    adaptedCrashed' = adaptedCrashed,
    typedRawCrashed' = typedRawCrashed,
    watched' = watched,
    recorded' = recorded,
    classicStatus' = classicStatus,
    classicStarts' = classicStarts,
    typedStatus' = typedStatus,
    signals' = signals,
    respawnArmed' = respawnArmed,
    lastClassicFailure' = lastClassicFailure,
    lastClassicDirective' = lastClassicDirective,
    lastTypedDirective' = lastTypedDirective,
    respawned' = respawned,
    typedTracked' = typedTracked,
    adaptedStarts' = adaptedStarts,
  }

  action tellClassic: bool = all {
    classicStatus == Running,
    handled' = handled.append(classicLabel(classicStarts)),
    adaptedCrashed' = adaptedCrashed,
    typedRawCrashed' = typedRawCrashed,
    watched' = watched,
    recorded' = recorded,
    classicStatus' = classicStatus,
    classicStarts' = classicStarts,
    typedStatus' = typedStatus,
    signals' = signals,
    respawnArmed' = respawnArmed,
    watchedThrows' = watchedThrows,
    droppedSent' = droppedSent,
    lastClassicFailure' = lastClassicFailure,
    lastClassicDirective' = lastClassicDirective,
    lastTypedDirective' = lastTypedDirective,
    respawned' = respawned,
    typedTracked' = typedTracked,
    adaptedStarts' = adaptedStarts,
  }

  // A round-tripped `toClassic`/`toTyped` reference tells `typed` (raw), or a
  // typed reference tells it (carried).
  action tellTyped(raw: bool): bool = all {
    typedStatus == Running,
    handled' = handled.append(if (raw) "typed:raw" else "typed:carried"),
    typedRawCrashed' = typedRawCrashed,
    adaptedCrashed' = adaptedCrashed,
    watched' = watched,
    recorded' = recorded,
    classicStatus' = classicStatus,
    classicStarts' = classicStarts,
    typedStatus' = typedStatus,
    signals' = signals,
    respawnArmed' = respawnArmed,
    watchedThrows' = watchedThrows,
    droppedSent' = droppedSent,
    lastClassicFailure' = lastClassicFailure,
    lastClassicDirective' = lastClassicDirective,
    lastTypedDirective' = lastTypedDirective,
    respawned' = respawned,
    typedTracked' = typedTracked,
    adaptedStarts' = adaptedStarts,
  }

  // The typed child fails: on a raw message of another type, or by its
  // behavior. Its parent stops it.
  action failTypedWith(thrown: bool): bool = {
    // The parent tells its typed child by what it remembered of it.
    val directive = if (typedTracked) decide(Typed, MessageFailure) else decide(Classic, MessageFailure)
    val isWatched = watched.contains(Typed)
    val signal = if (thrown) "ChildFailed(typed,original)" else signalOf(Typed, true)
    all {
      typedStatus == Running,
      lastTypedDirective' = directive,
      signals' = if (isWatched) signals.append(signal) else signals,
      recorded' = recorded.exclude(Set(Typed)),
      watched' = watched.exclude(Set(Typed)),
      typedStatus' = if (directive == Stop) Stopped else Running,
      handled' = handled,
      adaptedCrashed' = adaptedCrashed,
      typedRawCrashed' = typedRawCrashed,
      classicStatus' = classicStatus,
      classicStarts' = classicStarts,
      respawnArmed' = respawnArmed,
      watchedThrows' = if (isWatched and thrown) watchedThrows + 1 else watchedThrows,
      droppedSent' = droppedSent,
      lastClassicFailure' = lastClassicFailure,
      lastClassicDirective' = lastClassicDirective,
      respawned' = respawned,
      typedTracked' = typedTracked,
      adaptedStarts' = adaptedStarts,
    }
  }

  action failTypedChild(raw: bool): bool = failTypedWith(false)

  action throwTypedCause = failTypedWith(true)

  // The classic child is told to fail and, behind that, a raw message.
  action failClassicThenTell: bool = {
    val directive = decide(Classic, MessageFailure)
    val isWatched = watched.contains(Classic)
    all {
      classicStatus == Running,
      lastClassicFailure' = MessageFailure,
      lastClassicDirective' = directive,
      if (directive == Restart) all {
        classicStatus' = Running,
        classicStarts' = classicStarts + 1,
        recorded' = if (isWatched) recorded.union(Set(Classic)) else recorded,
        watched' = watched,
        signals' = signals,
        handled' = handled.append(classicLabel(classicStarts + 1)),
        respawned' = respawned,
        typedTracked' = typedTracked,
        adaptedStarts' = adaptedStarts,
      } else all {
        handled' = handled,
        signals' = if (isWatched) signals.append(signalOf(Classic, true)) else signals,
        recorded' = recorded.exclude(Set(Classic)),
        watched' = watched.exclude(Set(Classic)),
        classicStatus' = Stopped,
        classicStarts' = classicStarts,
        respawned' = false,
        typedTracked' = typedTracked,
        adaptedStarts' = adaptedStarts,
      },
      typedStatus' = typedStatus,
      respawnArmed' = respawnArmed,
      adaptedCrashed' = adaptedCrashed,
      typedRawCrashed' = typedRawCrashed,
      watchedThrows' = watchedThrows,
      droppedSent' = droppedSent,
      lastTypedDirective' = lastTypedDirective,
    }
  }

  // A classic sibling of `adapted` fails, and the all-for-one strategy of
  // their classic parent restarts `adapted` too: started through the
  // adapter, `adapted` stops on a failure of its own, a raw message of
  // another type included (#2316). The children keep running and are restarted
  // with it, as a recreated cell restarts its surviving children; the
  // parent still knows which of them are typed, as Pekko tells them by the
  // class of their actor; the failures it recorded belong to the instance
  // and end with it, while the cell keeps its watches.
  action restartAdapted: bool = all {
    typedTracked' = typedTracked,
    adaptedStarts' = adaptedStarts + 1,
    watched' = watched,
    recorded' = Set(),
    classicStatus' = classicStatus,
    classicStarts' = if (classicStatus == Running) classicStarts + 1 else classicStarts,
    typedStatus' = typedStatus,
    signals' = signals,
    handled' = handled,
    respawnArmed' = respawnArmed,
    adaptedCrashed' = adaptedCrashed,
    typedRawCrashed' = typedRawCrashed,
    watchedThrows' = watchedThrows,
    droppedSent' = droppedSent,
    lastClassicFailure' = lastClassicFailure,
    lastClassicDirective' = lastClassicDirective,
    lastTypedDirective' = lastTypedDirective,
    respawned' = respawned,
  }

  action stopClassic: bool = all {
    classicStatus == Running,
    classicTerminates(false),
    typedStatus' = typedStatus,
    handled' = handled,
    respawnArmed' = respawnArmed,
    adaptedCrashed' = adaptedCrashed,
    typedRawCrashed' = typedRawCrashed,
    watchedThrows' = watchedThrows,
    droppedSent' = droppedSent,
    lastClassicFailure' = lastClassicFailure,
    lastClassicDirective' = lastClassicDirective,
    lastTypedDirective' = lastTypedDirective,
  }

  action stopTyped: bool = all {
    typedStatus == Running,
    typedTerminates,
    classicStatus' = classicStatus,
    classicStarts' = classicStarts,
    handled' = handled,
    respawnArmed' = respawnArmed,
    adaptedCrashed' = adaptedCrashed,
    typedRawCrashed' = typedRawCrashed,
    watchedThrows' = watchedThrows,
    droppedSent' = droppedSent,
    lastClassicFailure' = lastClassicFailure,
    lastClassicDirective' = lastClassicDirective,
    lastTypedDirective' = lastTypedDirective,
    respawned' = respawned,
    typedTracked' = typedTracked,
    adaptedStarts' = adaptedStarts,
  }

  action step = any {
    spawnClassic,
    spawnFailingClassicWatched,
    spawnTyped,
    spawnSupervisedTyped,
    throwTypedCause,
    nondet child = Children.oneOf()
    watch(child),
    armRespawn,
    nondet raw = Set(false, true).oneOf()
    tellAdapted(raw),
    tellThroughDroppedRef,
    tellClassic,
    nondet raw = Set(false, true).oneOf()
    tellTyped(raw),
    nondet raw = Set(false, true).oneOf()
    failTypedChild(raw),
    failClassicThenTell,
    stopClassic,
    stopTyped,
    restartAdapted,
  }

  val preservesTypedCause = countOf(signals, "ChildFailed(typed,original)") == watchedThrows

  val invariant = all {
    preservesTypedCause,
    Set(Absent, Running, Stopped).contains(classicStatus),
    Set(Absent, Running, Stopped).contains(typedStatus),
    classicStarts >= 0,
    classicStatus == Running implies classicStarts >= 1,
    recorded.subseteq(watched),
    // An adapted typed actor takes a raw message of its type.
    not(adaptedCrashed),
    // A normally spawned typed actor takes a raw message of its own type
    // through `toClassic`/`toTyped`.
    not(typedRawCrashed),
    // A typed child is stopped by its typed parent.
    lastTypedDirective != NoDirective implies lastTypedDirective == Stop,
    // A classic child restarts after an exception and stops after a failure
    // to start.
    lastClassicFailure == MessageFailure implies lastClassicDirective == Restart,
    lastClassicFailure == InitFailure implies lastClassicDirective == Stop,
    // A dropped `toTyped` reference does not take back what it sent.
    countOf(handled, "adapted:dropped") == droppedSent,
    // A watch made inside the `Terminated` signal survives the termination.
    respawned implies watched.contains(Classic),
  }

  run watchTypedCauseTest =
    init.then(spawnTyped).then(watch(Typed)).then(throwTypedCause)
      .expect(typedStatus == Stopped and signals == ["ChildFailed(typed,original)"])

  run watchSupervisedTypedCauseTest =
    init.then(spawnSupervisedTyped).then(watch(Typed)).then(throwTypedCause)
      .expect(typedStatus == Stopped and signals == ["ChildFailed(typed,original)"])

  run deliversRawAndCarriedTest =
    init
      .then(tellAdapted(true))
      .then(tellAdapted(false))
      .then(tellThroughDroppedRef)
      .then(spawnTyped)
      .then(tellTyped(true))
      .then(tellTyped(false))
      .then(watch(Typed))
      .then(failTypedChild(true))
      .expect(
        handled == ["adapted:raw", "adapted:carried", "adapted:dropped", "typed:raw", "typed:carried"]
          and typedStatus == Stopped
          and signals == ["ChildFailed(typed)"]
      )

  run restartsClassicChildAndKeepsDeferredMessageTest =
    init
      .then(spawnClassic)
      .then(watch(Classic))
      .then(failClassicThenTell)
      .then(tellClassic)
      .then(stopClassic)
      .expect(
        classicStarts == 2
          and handled == ["classic:raw@2", "classic:raw@2"]
          and classicStatus == Stopped
          and signals == ["ChildFailed(classic)"]
      )

  run stopsFailingClassicAndTypedChildrenTest =
    init
      .then(spawnFailingClassicWatched)
      .then(spawnTyped)
      .then(failTypedChild(false))
      .then(spawnTyped)
      .then(watch(Typed))
      .then(stopTyped)
      .expect(
        classicStatus == Stopped
          and classicStarts == 0
          and typedStatus == Stopped
          and signals == ["ChildFailed(classic)", "Terminated(typed)"]
      )

  run restartedParentStopsItsTypedChildTest =
    init
      .then(spawnTyped)
      .then(restartAdapted)
      .then(failTypedChild(false))
      .expect(typedStatus == Stopped and signals == [] and lastTypedDirective == Stop and adaptedStarts == 2)

  run restartedParentRestartsClassicChildAndForgetsFailuresTest =
    init
      .then(spawnClassic)
      .then(watch(Classic))
      .then(failClassicThenTell)
      .then(restartAdapted)
      .then(stopClassic)
      .expect(classicStarts == 3 and adaptedStarts == 2 and signals == ["Terminated(classic)"])

  run restartedParentRecordsLaterFailureTest =
    init
      .then(spawnClassic)
      .then(watch(Classic))
      .then(restartAdapted)
      .then(failClassicThenTell)
      .then(stopClassic)
      .expect(classicStarts == 3 and adaptedStarts == 2 and signals == ["ChildFailed(classic)"])

  run respawnsInsideTerminatedSignalTest =
    init
      .then(spawnClassic)
      .then(watch(Classic))
      .then(armRespawn)
      .then(stopClassic)
      .then(tellClassic)
      .then(stopClassic)
      .expect(
        signals == ["Terminated(classic)", "Terminated(classic)"]
          and classicStatus == Running
          and classicStarts == 1
          and handled == ["classic:raw@1"]
      )
}
