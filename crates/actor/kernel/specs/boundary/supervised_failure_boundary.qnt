// SPDX-License-Identifier: Apache-2.0
// spec-kind: boundary
// spec-version: 0.2.0
//
// Boundary between the supervision of a failed actor and the code of the user that it runs: the
// log, and the drop of the failure (#4013).
//
// A supervisor logs the failure of a child before it applies its answer. Pekko drops what the event
// stream throws there, because logging is not the main purpose. The event sink is one more part of
// that log, so a panic of it must not fail the supervisor either.
//
// The failure travels from the child to its supervisor, and with a restart back to the child. Its
// last owner is whoever is done with it last. The cell of a parent keeps it until the parent handles
// another message. Pekko leaves the `Throwable` to the garbage collector, which fails nobody. Rust
// drops it where the last owner lets go, and the `Drop` of a user may panic. That panic must not
// count as one more failure of the owner. The log hears of it as one more `Error`, as of every panic
// in the drop of a value that an actor is done with (2026-12-31, #3907).
//
// An actor fails in two ways: it panics with the value, or it returns the value as its error. Each
// way keeps the value in a place of its own.
//
// The last step sends a message to every actor. It shows who goes on, and it ends what a parent has
// kept of the failure.
//
// Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f
// impl: actor/src/main/scala/org/apache/pekko/actor/FaultHandling.scala:365-394, actor/src/main/scala/org/apache/pekko/actor/FaultHandling.scala:404-427, actor/src/main/scala/org/apache/pekko/actor/ActorCell.scala:747-750, actor/src/main/scala/org/apache/pekko/actor/ActorCell.scala:569-585, actor/src/main/scala/org/apache/pekko/actor/dungeon/FaultHandling.scala:91-120, actor/src/main/scala/org/apache/pekko/actor/dungeon/FaultHandling.scala:278-303, actor/src/main/scala/org/apache/pekko/actor/dungeon/FaultHandling.scala:305-326
// spec: actor-tests/src/test/scala/org/apache/pekko/actor/SupervisorSpec.scala:308-318, actor-tests/src/test/scala/org/apache/pekko/actor/SupervisorSpec.scala:421-460
// Differences: a failure may panic as it is dropped, which the garbage collector never does, and the log hears of that panic.
module supervised_failure_rules {
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/actor/FaultHandling.scala:365-394
  // `TopLevel` is an actor that the guardian restarts, and `RestartFails` is one whose `postRestart`
  // fails as well, for which the guardian stops it. The other four have a parent with that answer.
  type Scene = TopLevel | RestartFails | Resumed | Restarted | Stopped | Escalated

  // fraktor-added: whether the actor panics with the failure, or returns it.
  type Raise = Thrown | Returned

  // fraktor-added: which part of the log panics, at every event.
  type Handler = Quiet | Subscriber | Sink

  // fraktor-added: what has become of the system. A panic that leaves its run is `Unwound`. A fatal
  // error ends the process as `Exited`, and two panics at once as `Aborted`.
  type End = Running | Terminated | Unwound | Exited | Aborted

  // fraktor-added: a failure, and what goes wrong beside it.
  type Case = { scene: Scene, raise: Raise, handler: Handler, dropPanics: bool }

  // fraktor-added: what a supervised failure shows outside. `isAsked` holds once every actor was
  // sent another message.
  type Contract = {
    scene: Scene,
    dropPanics: bool,
    isSupervised: bool,
    isAsked: bool,
    starts: int,
    stops: int,
    received: int,
    sunk: int,
    dropped: int,
    workerGoesOn: bool,
    othersGoOn: bool,
    system: End,
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/actor/dungeon/FaultHandling.scala:278-303
  pure def failuresOf(scene: Scene): int = if (scene == RestartFails) 2 else 1

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/actor/FaultHandling.scala:365-394
  pure def startsOf(scene: Scene): int = if (scene == Resumed or scene == Stopped) 1 else 2

  // `preRestart` runs `postStop`, and so does the end of an actor.
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/actor/Actor.scala:627-633
  pure def stopsOf(scene: Scene): int = match scene {
    | Resumed => 0
    | RestartFails => 2
    | _ => 1
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/actor/FaultHandling.scala:365-394
  pure def outlives(scene: Scene): bool = scene != Stopped and scene != RestartFails

  // fraktor-added: one for each actor that fails, and no more for a panic of the log or of a drop.
  pure def answerIsApplied(c: Contract): bool = c.isSupervised implies and {
    c.starts == startsOf(c.scene),
    c.stops == stopsOf(c.scene),
  }

  // One event for each failure, and one more for each of them that has panicked in its drop.
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/actor/FaultHandling.scala:404-427
  pure def logHearsEachFailureOnce(c: Contract): bool = {
    val events = failuresOf(c.scene) + (if (c.dropPanics) c.dropped else 0)
    c.isSupervised implies and {
      c.received == events,
      c.sunk == events,
    }
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/actor/ActorCell.scala:747-750
  pure def systemGoesOn(c: Contract): bool = c.system == Running

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/actor/FaultHandling.scala:424-427
  pure def actorsGoOn(c: Contract): bool = c.isAsked implies and {
    c.othersGoOn,
    c.workerGoesOn == outlives(c.scene),
  }

  // fraktor-added: each failure goes once, and no later than with the next message.
  pure def failuresGoOnce(c: Contract): bool = and {
    c.dropped <= failuresOf(c.scene),
    c.isAsked implies c.dropped == failuresOf(c.scene),
  }

  // fraktor-added: all five rules together.
  pure def contractHolds(c: Contract): bool = and {
    answerIsApplied(c),
    logHearsEachFailureOnce(c),
    systemGoesOn(c),
    actorsGoOn(c),
    failuresGoOnce(c),
  }
}

module supervised_failure_boundary {
  import supervised_failure_rules.*

  // fraktor-added: every failure, with each thing that may go wrong beside it.
  pure val CASES: Set[Case] =
    tuples(
      Set(TopLevel, RestartFails, Resumed, Restarted, Stopped, Escalated),
      Set(Thrown, Returned),
      Set(Quiet, Subscriber, Sink),
      Set(false, true)
    ).map(((s, r, h, d)) => { scene: s, raise: r, handler: h, dropPanics: d })

  // fraktor-added: how far the walk is.
  type Progress = Unstarted | Started | Supervised | Asked

  // fraktor-added: one failure, and what its supervision has shown.
  type State = {
    progress: Progress,
    scene: Scene,
    raise: Raise,
    handler: Handler,
    dropPanics: bool,
    starts: int,
    stops: int,
    received: int,
    sunk: int,
    dropped: int,
    workerGoesOn: bool,
    othersGoOn: bool,
    system: End,
  }

  // fraktor-added: the single state variable.
  var state: State

  // fraktor-added: no actor yet.
  pure val initial: State = {
    progress: Unstarted,
    scene: TopLevel,
    raise: Thrown,
    handler: Quiet,
    dropPanics: false,
    starts: 0,
    stops: 0,
    received: 0,
    sunk: 0,
    dropped: 0,
    workerGoesOn: false,
    othersGoOn: false,
    system: Running,
  }

  // fraktor-added: projects the state into the boundary contract.
  pure def view(s: State): Contract = {
    scene: s.scene,
    dropPanics: s.dropPanics,
    isSupervised: s.progress == Supervised or s.progress == Asked,
    isAsked: s.progress == Asked,
    starts: s.starts,
    stops: s.stops,
    received: s.received,
    sunk: s.sunk,
    dropped: s.dropped,
    workerGoesOn: s.workerGoesOn,
    othersGoOn: s.othersGoOn,
    system: s.system,
  }

  // The stream and the sink get the event, and a panic of either one ends there.
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/actor/FaultHandling.scala:424-427
  pure def logged(s: State): State = { ...s, received: s.received + 1, sunk: s.sunk + 1 }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/actor/FaultHandling.scala:365-394
  pure def answered(s: State): State = match s.scene {
    | Resumed => s
    | Stopped => { ...s, stops: s.stops + 1 }
    | _ => { ...s, starts: s.starts + 1, stops: s.stops + 1 }
  }

  // The new instance stays in the cell, so its `postStop` runs as the guardian stops it.
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/actor/dungeon/FaultHandling.scala:278-303
  pure def failedAgain(s: State): State =
    if (s.scene == RestartFails) {
      val heard = logged(s)
      { ...heard, stops: heard.stops + 1 }
    } else s

  // The cell of a parent keeps the `Failed` of its child as its current message. The guardian
  // answers at once, and a parent that escalates restarts, which ends its current message.
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/actor/dungeon/FaultHandling.scala:305-314
  pure def isKept(scene: Scene): bool = scene == Resumed or scene == Restarted or scene == Stopped

  // fraktor-added: every failure that is still there goes, and the log hears of each panic of a drop.
  pure def allGone(s: State): State = {
    val lines = if (s.dropPanics) failuresOf(s.scene) - s.dropped else 0
    { ...s, dropped: failuresOf(s.scene), received: s.received + lines, sunk: s.sunk + lines }
  }

  // fraktor-added: the last owner lets go of the failure.
  pure def letGo(s: State): State = if (isKept(s.scene)) s else allGone(s)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/actor/dungeon/FaultHandling.scala:305-326
  pure def supervised(s: State): State = {
    val heard = logged(s)
    val applied = answered(heard)
    val settled = failedAgain(applied)
    val released = letGo(settled)
    { ...released, progress: Supervised }
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/actor/ActorCell.scala:569-585
  pure def asked(s: State): State = {
    ...allGone(s),
    progress: Asked,
    workerGoesOn: outlives(s.scene),
    othersGoOn: true,
  }

  // fraktor-added: no actor yet.
  action init: bool = state' = initial

  // fraktor-added: the actors of `c` have started, and nothing has failed.
  action startWith(c: Case): bool = all {
    state.progress == Unstarted,
    state' = {
      ...initial,
      progress: Started,
      scene: c.scene,
      raise: c.raise,
      handler: c.handler,
      dropPanics: c.dropPanics,
      starts: 1,
    },
  }

  // fraktor-added: any of the cases.
  action startAny: bool = {
    nondet failure = CASES.oneOf()
    startWith(failure)
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/actor/dungeon/FaultHandling.scala:305-326
  action supervise: bool = all {
    state.progress == Started,
    state' = supervised(state),
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/actor/ActorCell.scala:569-585
  action ask: bool = all {
    state.progress == Supervised,
    state' = asked(state),
  }

  // fraktor-added: stutters behind the last message.
  action rest: bool = all {
    state.progress == Asked,
    state' = state,
  }

  // fraktor-added: next-state relation of the model.
  action step: bool = any { startAny, supervise, ask, rest }

  // fraktor-added: negative control, the panic of the sink fails the supervisor, and with the guardian the system (#4013).
  action mutantSinkFailsSupervisor: bool = all {
    state.progress == Started,
    state.handler == Sink,
    state' = { ...supervised(state), system: Exited },
  }

  // fraktor-added: negative control, a subscriber that panics keeps the event from the sink.
  action mutantSinkMissesEvent: bool = all {
    state.progress == Started,
    state.handler == Subscriber,
    state.scene != RestartFails and not(state.dropPanics),
    state' = { ...supervised(state), sunk: 0 },
  }

  // fraktor-added: negative control, the panic of the drop counts as one more failure, which costs the actor another
  // instance (#4013).
  action mutantDropFailsActor: bool = all {
    state.progress == Started,
    state.scene == TopLevel,
    state.dropPanics,
    state' = { ...supervised(state), starts: 3, stops: 2 },
  }

  // fraktor-added: negative control, the drop of a failure that an actor has panicked with leaves the run (#4013).
  action mutantThrownDropEndsSystem: bool = all {
    state.progress == Started,
    state.raise == Thrown,
    state.dropPanics,
    state' = { ...supervised(state), system: Exited },
  }

  // fraktor-added: negative control, the drop of a failure that an actor has returned leaves the run (#4013).
  action mutantReturnedDropEndsSystem: bool = all {
    state.progress == Started,
    state.raise == Returned,
    state.dropPanics,
    state' = { ...supervised(state), system: Exited },
  }

  // fraktor-added: negative control, a parent lets go of the failure of its child with its next message, and that
  // drop leaves the run (#4013).
  action mutantKeptDropEndsSystem: bool = all {
    state.progress == Supervised,
    isKept(state.scene),
    state.dropPanics,
    state' = { ...asked(state), system: Exited },
  }

  // fraktor-added: negative control, the panics of the log and of the drop, or of two drops, meet.
  action mutantPanicsAbort: bool = all {
    state.progress == Started,
    state.dropPanics,
    state.handler != Quiet or state.scene == RestartFails,
    state' = { ...supervised(state), system: Aborted },
  }

  // fraktor-added: negative control, nobody lets go of the failure.
  action mutantFailureStays: bool = all {
    state.progress == Supervised,
    isKept(state.scene) and not(state.dropPanics),
    state' = { ...asked(state), dropped: 0 },
  }

  // fraktor-added: walks that may take `mutantSinkFailsSupervisor`.
  action mutantStepSinkFailsSupervisor: bool = any { step, mutantSinkFailsSupervisor }

  // fraktor-added: walks that may take `mutantSinkMissesEvent`.
  action mutantStepSinkMissesEvent: bool = any { step, mutantSinkMissesEvent }

  // fraktor-added: walks that may take `mutantDropFailsActor`.
  action mutantStepDropFailsActor: bool = any { step, mutantDropFailsActor }

  // fraktor-added: walks that may take `mutantThrownDropEndsSystem`.
  action mutantStepThrownDropEndsSystem: bool = any { step, mutantThrownDropEndsSystem }

  // fraktor-added: walks that may take `mutantReturnedDropEndsSystem`.
  action mutantStepReturnedDropEndsSystem: bool = any { step, mutantReturnedDropEndsSystem }

  // fraktor-added: walks that may take `mutantKeptDropEndsSystem`.
  action mutantStepKeptDropEndsSystem: bool = any { step, mutantKeptDropEndsSystem }

  // fraktor-added: walks that may take `mutantPanicsAbort`.
  action mutantStepPanicsAbort: bool = any { step, mutantPanicsAbort }

  // fraktor-added: walks that may take `mutantFailureStays`.
  action mutantStepFailureStays: bool = any { step, mutantFailureStays }

  // fraktor-added: all rules of the contract hold in every reachable state.
  val contractKept: bool = contractHolds(view(state))

  // fraktor-added: invariant checked by `quint verify`.
  val invariant: bool = and {
    contractKept,
    state.progress == Started implies (state.starts == 1 and state.received == 0 and state.sunk == 0),
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/actor/FaultHandling.scala:424-427
  run sinkPanicRestartsOnceTest = init
    .then(startWith({ scene: TopLevel, raise: Thrown, handler: Sink, dropPanics: false }))
    .then(supervise)
    .expect(state.starts == 2 and state.stops == 1 and state.sunk == 1 and invariant)
    .then(ask)
    .expect(state.workerGoesOn and state.othersGoOn and state.dropped == 1 and invariant)

  // fraktor-added: the panic of a drop is no failure of the actor.
  run dropPanicRestartsOnceTest = init
    .then(startWith({ scene: TopLevel, raise: Returned, handler: Quiet, dropPanics: true }))
    .then(supervise)
    .expect(state.starts == 2 and state.stops == 1 and state.sunk == 2 and state.dropped == 1 and invariant)
    .then(ask)
    .expect(state.workerGoesOn and state.othersGoOn and invariant)

  // fraktor-added: both at once do not end the process.
  run bothPanicsRestartOnceTest = init
    .then(startWith({ scene: TopLevel, raise: Thrown, handler: Sink, dropPanics: true }))
    .then(supervise)
    .expect(state.system == Running and state.starts == 2 and state.dropped == 1 and invariant)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor-tests/src/test/scala/org/apache/pekko/actor/SupervisorSpec.scala:421-460
  run failedRestartStopsActorTest = init
    .then(startWith({ scene: RestartFails, raise: Thrown, handler: Subscriber, dropPanics: true }))
    .then(supervise)
    .expect(state.starts == 2 and state.stops == 2 and state.sunk == 4 and state.dropped == 2 and invariant)
    .then(ask)
    .expect(not(state.workerGoesOn) and state.othersGoOn and invariant)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/actor/dungeon/FaultHandling.scala:305-314
  run parentKeepsFailureUntilNextMessageTest = init
    .then(startWith({ scene: Stopped, raise: Returned, handler: Sink, dropPanics: true }))
    .then(supervise)
    .expect(state.dropped == 0 and state.stops == 1 and state.sunk == 1 and invariant)
    .then(ask)
    .expect(state.dropped == 1 and state.sunk == 2 and not(state.workerGoesOn) and state.othersGoOn and invariant)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/actor/FaultHandling.scala:365-394
  run escalatedFailureIsLoggedOnceTest = init
    .then(startWith({ scene: Escalated, raise: Thrown, handler: Sink, dropPanics: false }))
    .then(supervise)
    .expect(state.starts == 2 and state.sunk == 1 and state.dropped == 1 and invariant)

  // fraktor-added: negative control breaks `systemGoesOn` alone.
  run mutantSinkFailsSupervisorTest = init
    .then(startWith({ scene: TopLevel, raise: Thrown, handler: Sink, dropPanics: false }))
    .then(mutantSinkFailsSupervisor)
    .expect(not(systemGoesOn(view(state))) and answerIsApplied(view(state)) and not(invariant))

  // fraktor-added: negative control breaks `logHearsEachFailureOnce` alone.
  run mutantSinkMissesEventTest = init
    .then(startWith({ scene: Restarted, raise: Returned, handler: Subscriber, dropPanics: false }))
    .then(mutantSinkMissesEvent)
    .expect(not(logHearsEachFailureOnce(view(state))) and systemGoesOn(view(state)) and not(invariant))

  // fraktor-added: negative control breaks `answerIsApplied` alone.
  run mutantDropFailsActorTest = init
    .then(startWith({ scene: TopLevel, raise: Thrown, handler: Quiet, dropPanics: true }))
    .then(mutantDropFailsActor)
    .expect(not(answerIsApplied(view(state))) and logHearsEachFailureOnce(view(state)) and not(invariant))

  // fraktor-added: negative control breaks `systemGoesOn` by a thrown failure.
  run mutantThrownDropEndsSystemTest = init
    .then(startWith({ scene: Escalated, raise: Thrown, handler: Quiet, dropPanics: true }))
    .then(mutantThrownDropEndsSystem)
    .expect(not(systemGoesOn(view(state))) and failuresGoOnce(view(state)) and not(invariant))

  // fraktor-added: negative control breaks `systemGoesOn` by a returned failure.
  run mutantReturnedDropEndsSystemTest = init
    .then(startWith({ scene: Escalated, raise: Returned, handler: Quiet, dropPanics: true }))
    .then(mutantReturnedDropEndsSystem)
    .expect(not(systemGoesOn(view(state))) and failuresGoOnce(view(state)) and not(invariant))

  // fraktor-added: negative control breaks `systemGoesOn` behind the next message.
  run mutantKeptDropEndsSystemTest = init
    .then(startWith({ scene: Resumed, raise: Thrown, handler: Quiet, dropPanics: true }))
    .then(supervise)
    .then(mutantKeptDropEndsSystem)
    .expect(not(systemGoesOn(view(state))) and actorsGoOn(view(state)) and not(invariant))

  // fraktor-added: negative control breaks `systemGoesOn` by an abort.
  run mutantPanicsAbortTest = init
    .then(startWith({ scene: TopLevel, raise: Thrown, handler: Sink, dropPanics: true }))
    .then(mutantPanicsAbort)
    .expect(state.system == Aborted and not(systemGoesOn(view(state))) and not(invariant))

  // fraktor-added: negative control breaks `failuresGoOnce` alone.
  run mutantFailureStaysTest = init
    .then(startWith({ scene: Stopped, raise: Returned, handler: Quiet, dropPanics: false }))
    .then(supervise)
    .then(mutantFailureStays)
    .expect(not(failuresGoOnce(view(state))) and systemGoesOn(view(state)) and not(invariant))
}
