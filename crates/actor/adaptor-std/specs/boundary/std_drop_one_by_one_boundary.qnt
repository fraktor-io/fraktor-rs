// SPDX-License-Identifier: Apache-2.0
// spec-kind: boundary
// spec-version: 0.2.0
//
// What the owner of a `DropOneByOne` of the std adaptor relies on when it lets go of tasks, hooks and posted values whose
// drops panic (#4089).
//
// Pekko keeps them in plain references and leaves them to the garbage collector. Rust drops a value
// on the thread that lets go of it, and its `Drop` is code of the user. It may panic, and so may the
// drop of what it panics with. The second panic that meets another one ends the process.
//
// - Every value is dropped, whatever the drop of another one does.
// - No value panics while the panic of another one unwinds.
// - No such panic reaches the owner, also not the one of a payload, and none takes the place of a
//   panic of the owner.
// - An owner that takes the collection out gets every value alive.
//
// Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f
// impl: actor/src/main/scala/org/apache/pekko/dispatch/affinity/AffinityPool.scala:110, actor/src/main/scala/org/apache/pekko/dispatch/affinity/AffinityPool.scala:151, actor/src/main/scala/org/apache/pekko/dispatch/affinity/AffinityPool.scala:234-245, actor/src/main/scala/org/apache/pekko/actor/CoordinatedShutdown.scala:381
// spec: actor-tests/src/test/scala/org/apache/pekko/dispatch/DispatcherShutdownSpec.scala:32-52
// Differences: a value, and what it panics with, may fail as it is dropped, which the garbage collector never does.
module std_drop_one_by_one_rules {
  // fraktor-added: how a value goes: quietly, with a panic, or with a panic whose payload panics as well.
  type Fate = Quiet | Fails | FailsTwice

  // fraktor-added: the guard is there, or its owner dropped it, or its owner panicked,
  // or its owner took the collection out.
  type Phase = Open | Unused | Unwound | HandedOver

  // fraktor-added: what the owner can see. `held` has the values in the order in which they came.
  // `alive` counts those that are not dropped yet, `met` the panics that met another one with no catch
  // between the two, `callerPanics` the drops that failed the owner, and `lostPanics` the panics of the
  // owner that a drop took the place of.
  type Contract = {
    phase: Phase,
    held: List[Fate],
    alive: int,
    met: int,
    callerPanics: int,
    lostPanics: int,
  }

  // fraktor-added: nothing stays behind, and nothing goes that somebody still holds.
  pure def everyValueGoes(c: Contract): bool = c.alive == c.held.length()

  // fraktor-added: two panics never meet, so the process goes on.
  pure def noTwoPanicsMeet(c: Contract): bool = c.met == 0

  // fraktor-added: the end of a value fails no owner.
  pure def dropsFailNobody(c: Contract): bool = c.callerPanics == 0

  // fraktor-added: an owner that panics gets its own panic back.
  pure def ownPanicGoesOn(c: Contract): bool = c.lostPanics == 0

  // fraktor-added: all four rules together.
  pure def contractHolds(c: Contract): bool = and {
    everyValueGoes(c),
    noTwoPanicsMeet(c),
    dropsFailNobody(c),
    ownPanicGoesOn(c),
  }
}

module std_drop_one_by_one_boundary {
  import std_drop_one_by_one_rules.*

  // fraktor-added: every way in which a value goes.
  pure val FATES: Set[Fate] = Set(Quiet, Fails, FailsTwice)

  // fraktor-added: every way in which the owner drops the guard.
  pure val ENDS: Set[Phase] = Set(Unused, Unwound)

  // fraktor-added: bound of the values in one guard.
  pure val MAX_HELD: int = 3

  // fraktor-added: one guard, and what it has shown.
  type State = {
    phase: Phase,
    held: List[Fate],
    alive: int,
    met: int,
    callerPanics: int,
    lostPanics: int,
  }

  // fraktor-added: the single state variable.
  var state: State

  // fraktor-added: an empty guard.
  pure val initial: State = { phase: Open, held: [], alive: 0, met: 0, callerPanics: 0, lostPanics: 0 }

  // fraktor-added: the state shows every field of the contract as it is.
  pure def view(s: State): Contract = s

  // fraktor-added: the owner lets go of the guard, and every value goes with it.
  pure def endedBy(s: State, end: Phase): State = { ...s, phase: end, held: [], alive: 0 }

  // fraktor-added: the first `count` values panic as they go.
  pure def failFirst(s: State, count: int): bool = and {
    s.held.length() >= count,
    s.held.indices().forall(i => i < count implies s.held[i] != Quiet),
  }

  // fraktor-added: the owner has an empty guard.
  action init: bool = state' = initial

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/dispatch/affinity/AffinityPool.scala:203-205
  // A value comes in behind the others.
  action putOne(fate: Fate): bool = all {
    state.phase == Open,
    state.held.length() < MAX_HELD,
    state' = { ...state, held: state.held.append(fate), alive: state.alive + 1 },
  }

  // fraktor-added: any value comes in.
  action putAny: bool = {
    nondet fate = FATES.oneOf()
    putOne(fate)
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/dispatch/affinity/AffinityPool.scala:277-278
  // The caller takes the first value, whose drop is its own business from then on.
  action takeFirst: bool = all {
    state.phase == Open,
    state.held.length() > 0,
    state' = { ...state, held: state.held.tail(), alive: state.alive - 1 },
  }

  // fraktor-added: the owner takes the collection out, as the hooks that run at the end do. Every
  // value is alive, and its drop is the business of the owner.
  action handOver: bool = all {
    state.phase == Open,
    state.held.length() > 0,
    state' = { ...state, phase: HandedOver },
  }

  // fraktor-added: the owner lets go of the guard.
  action endAt(end: Phase): bool = all {
    state.phase == Open,
    ENDS.contains(end),
    state' = endedBy(state, end),
  }

  // fraktor-added: the owner lets go of the guard in any way.
  action finish: bool = {
    nondet end = ENDS.oneOf()
    endAt(end)
  }

  // fraktor-added: stutters once the guard is gone.
  action rest: bool = all {
    state.phase != Open,
    state' = state,
  }

  // fraktor-added: next-state relation of the model.
  action step: bool = any { putAny, takeFirst, handOver, finish, rest }

  // fraktor-added: a walk gets its first two values.
  action fill: bool = all {
    state.held.length() < 2,
    putAny,
  }

  // fraktor-added: the guard ends with two values or more.
  action finishFull: bool = all {
    state.held.length() > 1,
    finish,
  }

  // fraktor-added: the long walks of the replay, through every call.
  action walk: bool = any { putAny, takeFirst, handOver, finishFull, rest }

  // fraktor-added: the short walks of the replay, in which two values of every kind come to both ends.
  action walkToEnd: bool = any { fill, finishFull, rest }

  // fraktor-added: a walk gets two values that panic.
  action fillFailing: bool = {
    nondet fate = Set(Fails, FailsTwice).oneOf()
    all {
      state.held.length() < 2,
      putOne(fate),
    }
  }

  // fraktor-added: negative control, the first panic ends the drops, and the other values stay.
  action mutantStopsAtFirst: bool = {
    nondet end = ENDS.oneOf()
    all {
      state.phase == Open,
      failFirst(state, 1),
      state.held.length() > 1,
      state' = { ...endedBy(state, end), alive: state.alive - 1 },
    }
  }

  // fraktor-added: negative control, all values are dropped in one go.
  action mutantAllInOneGo: bool = {
    nondet end = ENDS.oneOf()
    all {
      state.phase == Open,
      failFirst(state, 2),
      state' = { ...endedBy(state, end), met: 1 },
    }
  }

  // fraktor-added: negative control, the owner gets the panic of a value in place of its own.
  action mutantHidesOwnPanic: bool = all {
    state.phase == Open,
    failFirst(state, 1),
    state' = { ...endedBy(state, Unwound), callerPanics: 1, lostPanics: 1 },
  }

  // fraktor-added: negative control, the panic of a payload reaches the owner.
  action mutantPayloadEscapes: bool = all {
    state.phase == Open,
    state.held.length() > 0,
    state.held[0] == FailsTwice,
    state' = { ...endedBy(state, Unused), callerPanics: 1 },
  }

  // fraktor-added: negative control, the guard drops the values that it hands over.
  action mutantHandsOverNothing: bool = all {
    state.phase == Open,
    state.held.length() > 0,
    state' = { ...state, phase: HandedOver, alive: 0 },
  }

  // fraktor-added: walks of two values that take `mutantStopsAtFirst`.
  action mutantStepStopsAtFirst: bool = any { fillFailing, mutantStopsAtFirst, rest }

  // fraktor-added: walks of two values that take `mutantAllInOneGo`.
  action mutantStepAllInOneGo: bool = any { fillFailing, mutantAllInOneGo, rest }

  // fraktor-added: walks of two values that take `mutantHidesOwnPanic`.
  action mutantStepHidesOwnPanic: bool = any { fillFailing, mutantHidesOwnPanic, rest }

  // fraktor-added: walks of two values that take `mutantPayloadEscapes`.
  action mutantStepPayloadEscapes: bool = any { fillFailing, mutantPayloadEscapes, rest }

  // fraktor-added: walks of two values that take `mutantHandsOverNothing`.
  action mutantStepHandsOverNothing: bool = any { fillFailing, mutantHandsOverNothing, rest }

  // fraktor-added: all rules of the contract hold in every reachable state.
  val contractKept: bool = contractHolds(view(state))

  // fraktor-added: invariant checked by `quint verify`.
  val invariant: bool = and {
    contractKept,
    ENDS.contains(state.phase) implies state.alive == 0,
    state.held.length() <= MAX_HELD,
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor-tests/src/test/scala/org/apache/pekko/dispatch/DispatcherShutdownSpec.scala:32-52
  // What nobody took goes with its owner.
  run everyValueGoesTest = init
    .then(putOne(Quiet)).then(putOne(Fails)).then(putOne(FailsTwice))
    .expect(state.alive == 3 and invariant)
    .then(endAt(Unused))
    .expect(state.alive == 0 and state.met == 0 and state.callerPanics == 0 and invariant)

  // fraktor-added: the owner gets its own panic back, and every value goes.
  run theOwnPanicComesThroughTest = init
    .then(putOne(FailsTwice)).then(putOne(Fails))
    .then(endAt(Unwound))
    .expect(state.alive == 0 and state.lostPanics == 0 and state.callerPanics == 0 and invariant)

  // fraktor-added: a value that the caller took is not dropped here.
  run aTakenValueBelongsToTheCallerTest = init
    .then(putOne(Fails)).then(putOne(Quiet))
    .then(takeFirst)
    .expect(state.held == [Quiet] and state.alive == 1 and invariant)

  // fraktor-added: the owner gets every value alive.
  run theOwnerTakesEveryValueTest = init
    .then(putOne(Fails)).then(putOne(Fails))
    .then(handOver)
    .expect(state.held == [Fails, Fails] and state.alive == 2 and state.callerPanics == 0 and invariant)

  // fraktor-added: negative control breaks `everyValueGoes`.
  run mutantStopsAtFirstTest = init
    .then(putOne(Fails)).then(putOne(Fails)).then(mutantStopsAtFirst)
    .expect(not(everyValueGoes(view(state))) and not(invariant))

  // fraktor-added: negative control breaks `noTwoPanicsMeet`.
  run mutantAllInOneGoTest = init
    .then(putOne(Fails)).then(putOne(Fails)).then(mutantAllInOneGo)
    .expect(not(noTwoPanicsMeet(view(state))) and not(invariant))

  // fraktor-added: negative control breaks `ownPanicGoesOn`.
  run mutantHidesOwnPanicTest = init
    .then(putOne(Fails)).then(mutantHidesOwnPanic)
    .expect(not(ownPanicGoesOn(view(state))) and not(invariant))

  // fraktor-added: negative control breaks `dropsFailNobody`.
  run mutantPayloadEscapesTest = init
    .then(putOne(FailsTwice)).then(mutantPayloadEscapes)
    .expect(not(dropsFailNobody(view(state))) and not(invariant))

  // fraktor-added: negative control breaks `everyValueGoes` for values that the owner takes.
  run mutantHandsOverNothingTest = init
    .then(putOne(Fails)).then(mutantHandsOverNothing)
    .expect(not(everyValueGoes(view(state))) and not(invariant))
}
