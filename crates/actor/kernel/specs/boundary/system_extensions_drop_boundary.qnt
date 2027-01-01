// SPDX-License-Identifier: Apache-2.0
// spec-kind: boundary
// spec-version: 0.2.0
//
// Boundary between an actor system and the drops of the extensions that it keeps (#4019).
//
// A system keeps every extension until nobody has the system any more. Pekko has them in a map and
// leaves them to the garbage collector, also behind `terminate`. Rust drops them on the thread that
// lets go of the system, and a `Drop` of the user may panic. Every extension of this model does, and so
// does the adapter, which the typed layer keeps among the extensions.
//
// - The system drops its extensions one by one, also when its owner panics. The owner hears of none of
//   these panics.
// - The adapter goes behind every extension, which may use it as it goes.
// - An extension whose id failed while it was created never comes into the map. The caller gets the
//   failure, whatever the drop of the extension does, and the map is not locked in that drop.
//
// The map itself is gone for everyone when the system drops its extensions. So no extension can find it
// locked there, and only the drop of a refused one has a rule for the lock.
//
// Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f
// impl: actor/src/main/scala/org/apache/pekko/actor/ActorSystem.scala:1198-1261, actor-typed/src/main/scala/org/apache/pekko/actor/typed/internal/adapter/ActorSystemAdapter.scala:145-171
// spec: no counterpart.
// Differences: an extension may fail as it is dropped, which the garbage collector never does; an id may fail for good when its creation looks it up, where that lookup of Pekko times out.
module system_extensions_drop_rules {
  // fraktor-added: a system starts and may end. Then its owner drops it, or panics.
  type Phase = Unmade | Running | Ended | Dropped | Unwound

  // fraktor-added: the adapter of a system, which a caller may ask for.
  type Adapter = Absent | Present | Gone

  // fraktor-added: what the owner of a system can see. The numbers follow the order in which the
  // extensions come. `behindAdapter` has the extensions that went after the adapter, and `underLock` the
  // ones that found the map locked as they went. `callerPanics` counts the drops that failed the owner,
  // and `ownPanics` the panics of the owner itself that came through.
  type Contract = {
    phase: Phase,
    held: Set[int],
    created: int,
    dropped: Set[int],
    adapter: Adapter,
    behindAdapter: Set[int],
    underLock: Set[int],
    callerPanics: int,
    ownPanics: int,
    othersRun: bool,
  }

  // fraktor-added: whether nobody has the system any more.
  pure def isGone(phase: Phase): bool = phase == Dropped or phase == Unwound

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/actor/ActorSystem.scala:1198-1202
  // Each extension is in the map or was dropped, and never both. None stays behind the system.
  pure def everyExtensionGoesOnce(c: Contract): bool = {
    val known = c.held.union(c.dropped)
    and {
      c.held.intersect(c.dropped) == Set(),
      known.forall(n => 1 <= n and n <= c.created),
      known.size() == c.created,
      isGone(c.phase) implies c.held == Set(),
    }
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor-typed/src/main/scala/org/apache/pekko/actor/typed/internal/adapter/ActorSystemAdapter.scala:145-171
  // An extension can use the adapter for as long as it lives.
  pure def adapterGoesLast(c: Contract): bool = and {
    c.behindAdapter == Set(),
    c.adapter == Gone implies isGone(c.phase),
    isGone(c.phase) implies c.adapter != Present,
  }

  // fraktor-added: the drop of an extension may ask the system for another one.
  pure def noDropUnderLock(c: Contract): bool = c.underLock == Set()

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/actor/ActorSystem.scala:1229-1253
  // The caller gets the extension or its failure. The end of an extension fails nobody.
  pure def dropsFailNobody(c: Contract): bool = c.callerPanics == 0

  // fraktor-added: an owner that panics gets its own panic back.
  pure def ownPanicGoesOn(c: Contract): bool = c.ownPanics == (if (c.phase == Unwound) 1 else 0)

  // fraktor-added: the end of an extension never ends the process.
  pure def othersGoOn(c: Contract): bool = c.othersRun

  // fraktor-added: all rules together.
  pure def contractHolds(c: Contract): bool = and {
    everyExtensionGoesOnce(c),
    adapterGoesLast(c),
    noDropUnderLock(c),
    dropsFailNobody(c),
    ownPanicGoesOn(c),
    othersGoOn(c),
  }
}

module system_extensions_drop_boundary {
  import system_extensions_drop_rules.*

  // fraktor-added: every way in which the owner loses its system.
  pure val ENDS: Set[Phase] = Set(Dropped, Unwound)

  // fraktor-added: how many extensions one walk creates at most.
  pure val MAX_CREATED: int = 3

  // fraktor-added: one system, and what it has shown.
  type State = {
    phase: Phase,
    held: Set[int],
    created: int,
    dropped: Set[int],
    adapter: Adapter,
    behindAdapter: Set[int],
    underLock: Set[int],
    callerPanics: int,
    ownPanics: int,
    othersRun: bool,
  }

  // fraktor-added: the single state variable.
  var state: State

  // fraktor-added: nobody has started a system yet.
  pure val initial: State = {
    phase: Unmade,
    held: Set(),
    created: 0,
    dropped: Set(),
    adapter: Absent,
    behindAdapter: Set(),
    underLock: Set(),
    callerPanics: 0,
    ownPanics: 0,
    othersRun: true,
  }

  // fraktor-added: the state shows every field of the contract as it is.
  pure def view(s: State): Contract = {
    phase: s.phase,
    held: s.held,
    created: s.created,
    dropped: s.dropped,
    adapter: s.adapter,
    behindAdapter: s.behindAdapter,
    underLock: s.underLock,
    callerPanics: s.callerPanics,
    ownPanics: s.ownPanics,
    othersRun: s.othersRun,
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/actor/ActorSystem.scala:1234-1241
  // The system behind a new extension, which the map keeps.
  pure def registered(s: State): State =
    { ...s, created: s.created + 1, held: s.held.union(Set(s.created + 1)) }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/actor/ActorSystem.scala:1242-1245
  // The system behind an extension whose id has failed. The map keeps the failure.
  pure def refused(s: State): State =
    { ...s, created: s.created + 1, dropped: s.dropped.union(Set(s.created + 1)) }

  // fraktor-added: the owner loses the system at `end`, and every extension goes.
  pure def ended(s: State, end: Phase): State = {
    ...s,
    phase: end,
    held: Set(),
    dropped: s.dropped.union(s.held),
    adapter: if (s.adapter == Present) Gone else s.adapter,
    ownPanics: s.ownPanics + (if (end == Unwound) 1 else 0),
  }

  // fraktor-added: whether the owner has a system.
  pure def isOwned(s: State): bool = s.phase == Running or s.phase == Ended

  // fraktor-added: nobody has started a system yet.
  action init: bool = state' = initial

  // fraktor-added: the owner starts a system without extensions.
  action start: bool = all {
    state.phase == Unmade,
    state' = { ...state, phase: Running },
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/actor/ActorSystem.scala:1229-1241
  action register: bool = all {
    state.phase == Running,
    state.created < MAX_CREATED,
    state' = registered(state),
  }

  // fraktor-added: an extension asks for its own id while it is created, and its id fails for that. Then
  // the creation returns the extension all the same.
  action refuse: bool = all {
    state.phase == Running,
    state.created < MAX_CREATED,
    state' = refused(state),
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor-typed/src/main/scala/org/apache/pekko/actor/typed/internal/adapter/ActorSystemAdapter.scala:145-159
  action adapt: bool = all {
    state.phase == Running,
    state.adapter == Absent,
    state' = { ...state, adapter: Present },
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/actor/ActorSystem.scala:1120-1135
  // The system ends, and its extensions stay.
  action terminate: bool = all {
    state.phase == Running,
    state' = { ...state, phase: Ended },
  }

  // fraktor-added: the owner loses the system at `end`.
  action finishAt(end: Phase): bool = all {
    isOwned(state),
    state' = ended(state, end),
  }

  // fraktor-added: the owner loses the system in any way.
  action finish: bool = {
    nondet end = ENDS.oneOf()
    finishAt(end)
  }

  // fraktor-added: stutters once the system is gone.
  action rest: bool = all {
    isGone(state.phase),
    state' = state,
  }

  // fraktor-added: next-state relation of the model.
  action step: bool = any { start, register, refuse, adapt, terminate, finish, rest }

  // fraktor-added: negative control, the extensions go at once, and the second panic ends the process
  // (#4019).
  action mutantSecondPanicAborts: bool = {
    nondet end = ENDS.oneOf()
    all {
      isOwned(state),
      state.held.size() >= 2,
      state' = { ...ended(state, end), othersRun: false },
    }
  }

  // fraktor-added: negative control, the extension behind the first panic is never dropped.
  action mutantPanicLeavesRest: bool = {
    nondet end = ENDS.oneOf()
    all {
      isOwned(state),
      state.held == Set(1, 2),
      state' = { ...ended(state, end), dropped: Set(1) },
    }
  }

  // fraktor-added: negative control, the panic of a single extension fails the owner (#4019).
  action mutantPanicFailsOwner: bool = all {
    isOwned(state),
    state.held.size() == 1,
    state' = { ...ended(state, Dropped), callerPanics: 1 },
  }

  // fraktor-added: negative control, the owner gets the panic of a drop in place of its own.
  action mutantDropHidesOwnPanic: bool = all {
    isOwned(state),
    state.held != Set(),
    state' = { ...ended(state, Unwound), callerPanics: 1, ownPanics: 0 },
  }

  // fraktor-added: negative control, the adapter goes before the extensions that may use it.
  action mutantAdapterGoesFirst: bool = {
    nondet end = ENDS.oneOf()
    all {
      isOwned(state),
      state.adapter == Present,
      state.held == Set(1),
      state' = { ...ended(state, end), behindAdapter: Set(1) },
    }
  }

  // fraktor-added: negative control, the caller gets the panic of a refused extension in place of the
  // failure.
  action mutantRefusedFailsCaller: bool = all {
    state.phase == Running,
    state.created < MAX_CREATED,
    state' = { ...refused(state), callerPanics: 1 },
  }

  // fraktor-added: negative control, a refused extension goes while the map is locked.
  action mutantRefusedUnderLock: bool = all {
    state.phase == Running,
    state.created == 0,
    state' = { ...refused(state), underLock: Set(1) },
  }

  // fraktor-added: walks that may drop two extensions at once.
  action mutantStepSecondPanicAborts: bool = any { step, mutantSecondPanicAborts }

  // fraktor-added: walks that may leave an extension behind.
  action mutantStepPanicLeavesRest: bool = any { step, mutantPanicLeavesRest }

  // fraktor-added: walks that may fail the owner.
  action mutantStepPanicFailsOwner: bool = any { step, mutantPanicFailsOwner }

  // fraktor-added: walks that may hide the panic of the owner.
  action mutantStepDropHidesOwnPanic: bool = any { step, mutantDropHidesOwnPanic }

  // fraktor-added: walks that may drop the adapter first.
  action mutantStepAdapterGoesFirst: bool = any { step, mutantAdapterGoesFirst }

  // fraktor-added: walks that may fail the caller of a registration.
  action mutantStepRefusedFailsCaller: bool = any { step, mutantRefusedFailsCaller }

  // fraktor-added: walks that may drop an extension under the lock.
  action mutantStepRefusedUnderLock: bool = any { step, mutantRefusedUnderLock }

  // fraktor-added: all rules of the contract hold in every reachable state.
  val contractKept: bool = contractHolds(view(state))

  // fraktor-added: invariant checked by `quint verify`.
  val invariant: bool = and {
    contractKept,
    0 <= state.created and state.created <= MAX_CREATED,
    state.phase == Unmade implies state == initial,
  }

  // fraktor-added: both extensions go with the system, and the adapter goes too.
  run droppedSystemDropsBothExtensionsTest = init
    .then(start)
    .then(register)
    .then(adapt)
    .then(register)
    .expect(state.held == Set(1, 2) and state.adapter == Present and invariant)
    .then(finishAt(Dropped))
    .expect(state.dropped == Set(1, 2) and state.adapter == Gone and state.othersRun and invariant)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/actor/ActorSystem.scala:1120-1135
  // The extensions stay behind `terminate`, and go with the system.
  run endedSystemKeepsItsExtensionsTest = init
    .then(start)
    .then(register)
    .then(register)
    .then(terminate)
    .expect(state.held == Set(1, 2) and state.dropped == Set() and invariant)
    .then(finishAt(Dropped))
    .expect(state.dropped == Set(1, 2) and state.callerPanics == 0 and invariant)

  // fraktor-added: the owner gets its own panic, and both extensions go.
  run ownPanicComesThroughTest = init
    .then(start)
    .then(register)
    .then(register)
    .then(finishAt(Unwound))
    .expect(state.dropped == Set(1, 2) and state.ownPanics == 1 and state.callerPanics == 0 and invariant)

  // fraktor-added: a refused extension goes at once, and the other one stays.
  run refusedExtensionGoesAtOnceTest = init
    .then(start)
    .then(register)
    .then(refuse)
    .expect(state.held == Set(1) and state.dropped == Set(2) and state.underLock == Set() and invariant)
    .then(finishAt(Dropped))
    .expect(state.dropped == Set(1, 2) and invariant)
    .then(rest)
    .expect(state.dropped == Set(1, 2) and invariant)

  // fraktor-added: negative control breaks `othersGoOn`.
  run mutantSecondPanicAbortsTest = init
    .then(start)
    .then(register)
    .then(register)
    .then(mutantSecondPanicAborts)
    .expect(not(othersGoOn(view(state))) and not(invariant))

  // fraktor-added: negative control breaks `everyExtensionGoesOnce`.
  run mutantPanicLeavesRestTest = init
    .then(start)
    .then(register)
    .then(register)
    .then(mutantPanicLeavesRest)
    .expect(not(everyExtensionGoesOnce(view(state))) and not(invariant))

  // fraktor-added: negative control breaks `dropsFailNobody` at the end of the system.
  run mutantPanicFailsOwnerTest = init
    .then(start)
    .then(register)
    .then(mutantPanicFailsOwner)
    .expect(not(dropsFailNobody(view(state))) and not(invariant))

  // fraktor-added: negative control breaks `ownPanicGoesOn`.
  run mutantDropHidesOwnPanicTest = init
    .then(start)
    .then(register)
    .then(mutantDropHidesOwnPanic)
    .expect(not(ownPanicGoesOn(view(state))) and not(invariant))

  // fraktor-added: negative control breaks `adapterGoesLast`.
  run mutantAdapterGoesFirstTest = init
    .then(start)
    .then(register)
    .then(adapt)
    .then(mutantAdapterGoesFirst)
    .expect(not(adapterGoesLast(view(state))) and not(invariant))

  // fraktor-added: negative control breaks `dropsFailNobody` at a registration.
  run mutantRefusedFailsCallerTest = init
    .then(start)
    .then(mutantRefusedFailsCaller)
    .expect(not(dropsFailNobody(view(state))) and not(invariant))

  // fraktor-added: negative control breaks `noDropUnderLock`.
  run mutantRefusedUnderLockTest = init
    .then(start)
    .then(mutantRefusedUnderLock)
    .expect(not(noDropUnderLock(view(state))) and not(invariant))
}
