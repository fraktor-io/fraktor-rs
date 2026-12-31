// SPDX-License-Identifier: Apache-2.0
// spec-kind: boundary
// spec-version: 0.2.0
//
// Boundary between the end of a typed actor and the drops of what waits in its containers: the
// messages in its mailbox and in a stash buffer, the functions of its message adapters, and the
// messages of its timers (#3899).
//
// Pekko leaves such values to the garbage collector. Rust drops them on the thread that ends
// the actor, and a `Drop` of the user may panic. Every value of this model does. A container
// that dropped its values in one go would end the process with the second panic.
//
// Each container drops its values one by one and keeps the panics inside, so `PostStop` still
// runs and the parent is still told. The mailbox hands its messages to the dead letters first.
// A panic there ends the hand-over, as in Pekko, whose `cleanUp` has no `try`. The messages
// behind it are dropped and reach no dead letters. The failure goes to the parent, which has
// forgotten the actor by then and publishes no `Error` (`FaultHandling.scala:321-323`).
//
// Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f
// impl: actor/src/main/scala/org/apache/pekko/dispatch/Mailbox.scala:422-428, actor/src/main/scala/org/apache/pekko/actor/dungeon/FaultHandling.scala:247-276, actor/src/main/scala/org/apache/pekko/actor/dungeon/FaultHandling.scala:321-323, actor-typed/src/main/scala/org/apache/pekko/actor/typed/internal/StashBufferImpl.scala:93-98, actor-typed/src/main/scala/org/apache/pekko/actor/typed/internal/adapter/ActorAdapter.scala:329-340
// spec: actor-typed-tests/src/test/scala/org/apache/pekko/actor/typed/scaladsl/StashBufferSpec.scala:221
// Differences: a value may fail as it is dropped, which the garbage collector never does.
module typed_leftover_drop_rules {
  // fraktor-added: two values in each container, because the second panic ends the process.
  pure val VALUES: int = 2

  // fraktor-added: the containers of a typed actor.
  type Holder = Mailbox | Stash | Adapters | Timers

  // fraktor-added: what the actor shows outside.
  type Contract = {
    hasEnded: bool,
    held: Set[Holder],
    dropped: Holder -> int,
    errors: int,
    deadLetters: int,
    postStops: int,
    parentTold: bool,
    othersRun: bool,
  }

  // fraktor-added: an ended actor keeps nothing, and no value goes twice.
  pure def nothingStaysBehind(c: Contract): bool = and {
    c.hasEnded implies c.held.forall(h => c.dropped.get(h) == VALUES),
    c.dropped.keys().forall(h => c.dropped.get(h) <= VALUES),
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/dispatch/Mailbox.scala:422-428
  pure def handOverStopsAtPanic(c: Contract): bool =
    c.deadLetters == (if (c.hasEnded and c.held.contains(Mailbox)) 1 else 0)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/actor/dungeon/FaultHandling.scala:321-323
  pure def noPanicIsAnError(c: Contract): bool = c.errors == 0

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor-typed/src/main/scala/org/apache/pekko/actor/typed/internal/adapter/ActorAdapter.scala:329-340
  pure def postStopRunsOnce(c: Contract): bool = c.postStops == (if (c.hasEnded) 1 else 0)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/actor/dungeon/FaultHandling.scala:258-266
  pure def endIsTold(c: Contract): bool = c.parentTold == c.hasEnded

  // fraktor-added: the end of one actor never ends the process.
  pure def systemGoesOn(c: Contract): bool = c.othersRun

  // fraktor-added: all six rules together.
  pure def contractHolds(c: Contract): bool = and {
    nothingStaysBehind(c),
    handOverStopsAtPanic(c),
    noPanicIsAnError(c),
    postStopRunsOnce(c),
    endIsTold(c),
    systemGoesOn(c),
  }
}

module typed_leftover_drop_boundary {
  import typed_leftover_drop_rules.*

  // fraktor-added: every container.
  pure val HOLDERS: Set[Holder] = Set(Mailbox, Stash, Adapters, Timers)

  // fraktor-added: the actor runs from the start of the model.
  type Progress = Running | Ended

  // fraktor-added: the actor, and what the system has shown of it.
  type State = {
    progress: Progress,
    held: Set[Holder],
    dropped: Holder -> int,
    errors: int,
    deadLetters: int,
    postStops: int,
    parentTold: bool,
    othersRun: bool,
  }

  // fraktor-added: the single state variable.
  var state: State

  // fraktor-added: an actor that keeps nothing.
  pure val initial: State = {
    progress: Running,
    held: Set(),
    dropped: HOLDERS.mapBy(_ => 0),
    errors: 0,
    deadLetters: 0,
    postStops: 0,
    parentTold: false,
    othersRun: true,
  }

  // fraktor-added: projects the state into the boundary contract.
  pure def view(s: State): Contract = {
    hasEnded: s.progress == Ended,
    held: s.held,
    dropped: s.dropped,
    errors: s.errors,
    deadLetters: s.deadLetters,
    postStops: s.postStops,
    parentTold: s.parentTold,
    othersRun: s.othersRun,
  }

  // fraktor-added: drops each value of `holder` on its own, and keeps the panics inside.
  pure def released(s: State, holder: Holder): State =
    if (s.held.contains(holder)) { ...s, dropped: s.dropped.set(holder, VALUES) } else s

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/dispatch/Mailbox.scala:422-428
  // One message that does not panic stands before each of the two that do.
  pure def handedOver(s: State): State =
    if (s.held.contains(Mailbox)) {
      ...released(s, Mailbox),
      deadLetters: s.deadLetters + 1,
    } else s

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/actor/dungeon/FaultHandling.scala:247-276
  pure def ended(s: State): State = {
    val behindTimers = released(s, Timers)
    val behindHook = { ...behindTimers, postStops: s.postStops + 1 }
    val behindActor = released(released(behindHook, Adapters), Stash)
    { ...handedOver(behindActor), progress: Ended, parentTold: true }
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor-typed/src/main/scala/org/apache/pekko/actor/typed/internal/StashBufferImpl.scala:93-98
  pure def cleared(s: State): State = { ...released(s, Stash), held: s.held.exclude(Set(Stash)) }

  // fraktor-added: the actor runs and keeps values in `holder` alone.
  pure def runsWithOnly(s: State, holder: Holder): bool = s.progress == Running and s.held == Set(holder)

  // fraktor-added: an actor that keeps nothing.
  action init: bool = state' = initial

  // fraktor-added: the actor gets two values to keep in `holder`, once in its life.
  action holdIn(holder: Holder): bool = all {
    state.progress == Running,
    not(state.held.contains(holder)),
    state.dropped.get(holder) == 0,
    state' = { ...state, held: state.held.union(Set(holder)) },
  }

  // fraktor-added: the actor gets values to keep in any container.
  action hold: bool = {
    nondet holder = HOLDERS.oneOf()
    holdIn(holder)
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor-typed/src/main/scala/org/apache/pekko/actor/typed/internal/StashBufferImpl.scala:93-98
  action clear: bool = all {
    state.progress == Running,
    state.held.contains(Stash),
    state' = cleared(state),
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/actor/dungeon/FaultHandling.scala:247-276
  action end: bool = all {
    state.progress == Running,
    state' = ended(state),
  }

  // fraktor-added: stutters behind the end.
  action rest: bool = all {
    state.progress == Ended,
    state' = state,
  }

  // fraktor-added: next-state relation of the model.
  action step: bool = any { hold, clear, end, rest }

  // fraktor-added: negative control, the second panic of one container ends the process (#3899).
  action mutantSecondPanicAborts: bool = all {
    runsWithOnly(state, Stash),
    state' = { ...ended(state), parentTold: false, othersRun: false },
  }

  // fraktor-added: negative control, the values behind the first panic are never dropped.
  action mutantPanicLeavesRest: bool = all {
    runsWithOnly(state, Adapters),
    state' = { ...ended(state), dropped: state.dropped.set(Adapters, 1) },
  }

  // fraktor-added: negative control, messages behind a panic still reach the dead letters.
  action mutantHandOverGoesOn: bool = all {
    runsWithOnly(state, Mailbox),
    state' = { ...ended(state), deadLetters: VALUES },
  }

  // fraktor-added: negative control, every panic of the mailbox is published as an `Error`.
  action mutantEveryPanicIsAnError: bool = all {
    runsWithOnly(state, Mailbox),
    state' = { ...ended(state), errors: VALUES },
  }

  // fraktor-added: negative control, a message of a timer takes the place of `PostStop`.
  action mutantTimersReplacePostStop: bool = all {
    runsWithOnly(state, Timers),
    state' = { ...ended(state), errors: 1, postStops: 0 },
  }

  // fraktor-added: negative control, clearing a buffer fails the actor.
  action mutantClearFailsActor: bool = all {
    runsWithOnly(state, Stash),
    state' = { ...cleared(state), progress: Ended, errors: 1, postStops: 1, parentTold: true },
  }

  // fraktor-added: walks that may take `mutantSecondPanicAborts`.
  action mutantStepSecondPanicAborts: bool = any { step, mutantSecondPanicAborts }

  // fraktor-added: walks that may take `mutantPanicLeavesRest`.
  action mutantStepPanicLeavesRest: bool = any { step, mutantPanicLeavesRest }

  // fraktor-added: walks that may take `mutantHandOverGoesOn`.
  action mutantStepHandOverGoesOn: bool = any { step, mutantHandOverGoesOn }

  // fraktor-added: walks that may take `mutantEveryPanicIsAnError`.
  action mutantStepEveryPanicIsAnError: bool = any { step, mutantEveryPanicIsAnError }

  // fraktor-added: walks that may take `mutantTimersReplacePostStop`.
  action mutantStepTimersReplacePostStop: bool = any { step, mutantTimersReplacePostStop }

  // fraktor-added: walks that may take `mutantClearFailsActor`.
  action mutantStepClearFailsActor: bool = any { step, mutantClearFailsActor }

  // fraktor-added: all rules of the contract hold in every reachable state.
  val contractKept: bool = contractHolds(view(state))

  // fraktor-added: invariant checked by `quint verify`.
  val invariant: bool = and {
    contractKept,
    state.progress == Running implies state.held.forall(h => state.dropped.get(h) == 0),
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/dispatch/Mailbox.scala:422-428
  run mailboxStopsHandOverAtPanicTest = init
    .then(holdIn(Mailbox))
    .then(end)
    .expect(state.dropped.get(Mailbox) == VALUES and state.deadLetters == 1 and state.errors == 0)
    .expect(state.parentTold and state.othersRun and invariant)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/actor/dungeon/FaultHandling.scala:247-276
  run endDropsEveryContainerTest = init
    .then(holdIn(Mailbox))
    .then(holdIn(Stash))
    .then(holdIn(Adapters))
    .then(holdIn(Timers))
    .then(end)
    .expect(HOLDERS.forall(h => state.dropped.get(h) == VALUES))
    .expect(state.postStops == 1 and state.parentTold and invariant)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor-typed-tests/src/test/scala/org/apache/pekko/actor/typed/scaladsl/StashBufferSpec.scala:221
  run clearedBufferKeepsActorRunningTest = init
    .then(holdIn(Stash))
    .then(clear)
    .expect(state.dropped.get(Stash) == VALUES and state.progress == Running and invariant)
    .then(end)
    .expect(state.dropped.get(Stash) == VALUES and state.parentTold and invariant)

  // fraktor-added: negative control breaks `endIsTold` and `systemGoesOn`.
  run mutantSecondPanicAbortsTest = init
    .then(holdIn(Stash))
    .then(mutantSecondPanicAborts)
    .expect(not(endIsTold(view(state))) and not(systemGoesOn(view(state))) and not(invariant))

  // fraktor-added: negative control breaks `nothingStaysBehind`.
  run mutantPanicLeavesRestTest = init
    .then(holdIn(Adapters))
    .then(mutantPanicLeavesRest)
    .expect(not(nothingStaysBehind(view(state))) and not(invariant))

  // fraktor-added: negative control breaks `handOverStopsAtPanic`.
  run mutantHandOverGoesOnTest = init
    .then(holdIn(Mailbox))
    .then(mutantHandOverGoesOn)
    .expect(not(handOverStopsAtPanic(view(state))) and not(invariant))

  // fraktor-added: negative control breaks `noPanicIsAnError` for the mailbox.
  run mutantEveryPanicIsAnErrorTest = init
    .then(holdIn(Mailbox))
    .then(mutantEveryPanicIsAnError)
    .expect(not(noPanicIsAnError(view(state))) and not(invariant))

  // fraktor-added: negative control breaks `postStopRunsOnce`.
  run mutantTimersReplacePostStopTest = init
    .then(holdIn(Timers))
    .then(mutantTimersReplacePostStop)
    .expect(not(postStopRunsOnce(view(state))) and not(noPanicIsAnError(view(state))) and not(invariant))

  // fraktor-added: negative control breaks `noPanicIsAnError` for a cleared buffer.
  run mutantClearFailsActorTest = init
    .then(holdIn(Stash))
    .then(mutantClearFailsActor)
    .expect(not(noPanicIsAnError(view(state))) and not(invariant))
}
