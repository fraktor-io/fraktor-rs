// SPDX-License-Identifier: Apache-2.0
// spec-kind: boundary
// spec-version: 0.2.0
//
// What the supervisor of an actor hears when the initialization of the actor fails: a `Create` that
// carries a failure raises it, whatever the actor does at that moment, and makes no actor. The failure
// names the actor that it was made with, also when the actor itself raises it from `receive`. What the
// start of the actor throws is wrapped in a failure of that actor, also when it is one already.
//
// Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f
// impl: actor/src/main/scala/org/apache/pekko/actor/ActorCell.scala:661-701, actor/src/main/scala/org/apache/pekko/actor/ActorCell.scala:500-545, actor/src/main/scala/org/apache/pekko/actor/Actor.scala:198-210, actor/src/main/scala/org/apache/pekko/actor/dungeon/Dispatch.scala:90-103, actor/src/main/scala/org/apache/pekko/actor/dungeon/FaultHandling.scala:158-178, actor/src/main/scala/org/apache/pekko/actor/dungeon/FaultHandling.scala:215-233
// spec: actor-tests/src/test/scala/org/apache/pekko/actor/ActorLifeCycleSpec.scala:170-195, actor-tests/src/test/scala/org/apache/pekko/actor/SupervisorSpec.scala:545-570
// Differences: none.
//
// The supervisor restarts an actor whose own start failed, and stops it after every other failure. The
// start that fails has made a child first, so the restart waits until that child has ended. `Create` is
// no `StashWhenWaitingForChildren` (`dispatch/sysmsg/SystemMessage.scala:226`), so one that arrives
// meanwhile is handled at once.
//
// No public call makes a `Create` with a failure, as in Pekko, so this is what the cell promises to its
// mailbox and to its supervisor, and the replay runs inside the crate.
//
// Rust-specific transitions (docs/guides/testing-and-verification.md 4.1): each step is one run of the
// mailbox of the actor, which owns the cell, so no half-done state is seen. A carried failure that no
// step raises would be dropped with its message, which `everyFailureIsTold` forbids.
module create_failure_rules {
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/actor/dungeon/ChildrenContainer.scala:55-64
  type Cell = Unstarted | Alive | WaitsToCreate | WaitsToEnd | Ended

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/actor/Actor.scala:198-210
  type Told = Nothing | StartFailed | ThrownBare | NamesItself | NamesAnother

  // fraktor-added: `raised` and `told` count failures, `made` counts instances.
  type Contract = { cell: Cell, last: Told, raised: int, told: int, made: int }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/actor/dungeon/FaultHandling.scala:215-233
  pure def everyFailureIsTold(c: Contract): bool = c.raised == c.told

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/actor/ActorCell.scala:661-668
  pure def aFailedActorIsGone(c: Contract): bool =
    (c.last == NamesItself or c.last == NamesAnother) implies (c.cell == WaitsToEnd or c.cell == Ended)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/actor/ActorCell.scala:670-673
  pure def onlyAStartMakesAnActor(c: Contract): bool = c.cell == Unstarted implies c.made == 0

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/actor/ActorCell.scala:661-668
  pure def contractHolds(c: Contract): bool = and {
    everyFailureIsTold(c),
    aFailedActorIsGone(c),
    onlyAStartMakesAnActor(c),
  }
}

module create_failure_boundary {
  import create_failure_rules.*

  // fraktor-added: the state of the contract, which the replay compares.
  type State = { cell: Cell, last: Told, raised: int, told: int, made: int }

  // fraktor-added: the step that a replay plays.
  type Action =
    | Init
    | Start | StartFails | StartRaisesInitialization
    | CreateNamesItself | CreateNamesAnother
    | ReceiveNamesItself | ReceiveNamesAnother
    | ChildEnds
    | Rests

  // fraktor-added: the one state variable.
  var state: State

  // fraktor-added: names the step for the replay.
  var lastAction: Action

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/actor/dungeon/Dispatch.scala:90-103
  pure val initial: State = { cell: Unstarted, last: Nothing, raised: 0, told: 0, made: 0 }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/actor/dungeon/FaultHandling.scala:215-233
  pure def tell(s: State, told: Told): State =
    { ...s, last: told, raised: s.raised + 1, told: s.told + 1 }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/actor/dungeon/FaultHandling.scala:180-205
  pure def stopped(s: State): State =
    { ...s, cell: if (s.cell == WaitsToCreate) WaitsToEnd else Ended }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/actor/ActorCell.scala:661-668
  pure def carried(s: State, named: Told): State = stopped(tell(s, named))

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/actor/ActorCell.scala:670-673
  pure def takesCreate(s: State): bool = Set(Unstarted, Alive, WaitsToCreate).contains(s.cell)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/actor/dungeon/Dispatch.scala:90-103
  action init: bool = all { state' = initial, lastAction' = Init }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/actor/ActorCell.scala:670-673
  action start: bool = all {
    state.cell == Unstarted,
    state' = { ...state, cell: Alive, made: state.made + 1 },
    lastAction' = Start,
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/actor/dungeon/FaultHandling.scala:158-178
  action startFails: bool = all {
    state.cell == Unstarted,
    state' = { ...tell(state, StartFailed), cell: WaitsToCreate, made: state.made + 1 },
    lastAction' = StartFails,
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/actor/ActorCell.scala:694-699
  action startRaisesInitialization: bool = all {
    state.cell == Unstarted,
    state' = { ...tell(state, StartFailed), cell: WaitsToCreate, made: state.made + 1 },
    lastAction' = StartRaisesInitialization,
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/actor/ActorCell.scala:661-668
  action createNamesItself: bool = all {
    takesCreate(state),
    state' = carried(state, NamesItself),
    lastAction' = CreateNamesItself,
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/actor/ActorCell.scala:661-668
  action createNamesAnother: bool = all {
    takesCreate(state),
    state' = carried(state, NamesAnother),
    lastAction' = CreateNamesAnother,
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/actor/Actor.scala:198-210
  action receiveNamesItself: bool = all {
    state.cell == Alive,
    state' = carried(state, NamesItself),
    lastAction' = ReceiveNamesItself,
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/actor/Actor.scala:198-210
  action receiveNamesAnother: bool = all {
    state.cell == Alive,
    state' = carried(state, NamesAnother),
    lastAction' = ReceiveNamesAnother,
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/actor/dungeon/FaultHandling.scala:158-178
  action childEnds: bool = all {
    state.cell == WaitsToCreate or state.cell == WaitsToEnd,
    state' = if (state.cell == WaitsToCreate) { ...state, cell: Alive, made: state.made + 1 }
      else { ...state, cell: Ended },
    lastAction' = ChildEnds,
  }

  // fraktor-added: an actor that has ended does nothing more, so that no state is without a next one.
  action rests: bool = all {
    state.cell == Ended,
    state' = state,
    lastAction' = Rests,
  }

  // fraktor-added: next-state relation of the model.
  action step: bool = any {
    start, startFails, startRaisesInitialization, createNamesItself, createNamesAnother, receiveNamesItself,
    receiveNamesAnother, childEnds, rests,
  }

  // fraktor-added: negative control, a waiting actor drops the failure that `Create` carries.
  action mutantDropWhileWaiting: bool = all {
    state.cell == WaitsToCreate,
    state' = { ...state, raised: state.raised + 1 },
    lastAction' = CreateNamesItself,
  }

  // fraktor-added: negative control, a live actor drops the failure that `Create` carries.
  action mutantDropWhileAlive: bool = all {
    state.cell == Alive,
    state' = { ...state, raised: state.raised + 1 },
    lastAction' = CreateNamesItself,
  }

  // fraktor-added: negative control, `Create` makes the actor in place of raising its failure.
  action mutantMakeTheActor: bool = all {
    state.cell == Unstarted,
    state' = { ...state, cell: Alive, raised: state.raised + 1, made: state.made + 1 },
    lastAction' = CreateNamesItself,
  }

  // fraktor-added: negative control, a carried failure names the actor that raises it.
  action mutantCreateRenames: bool = all {
    takesCreate(state),
    state' = carried(state, NamesItself),
    lastAction' = CreateNamesAnother,
  }

  // fraktor-added: negative control, the supervisor is told what the start threw, without the wrapper.
  action mutantStartIsBare: bool = all {
    state.cell == Unstarted,
    state' = { ...tell(state, ThrownBare), cell: WaitsToCreate, made: state.made + 1 },
    lastAction' = StartFails,
  }

  // fraktor-added: negative control, a start that throws an initialization failure is not wrapped.
  action mutantStartIsNotWrappedAgain: bool = all {
    state.cell == Unstarted,
    state' = { ...tell(state, NamesItself), cell: WaitsToCreate, made: state.made + 1 },
    lastAction' = StartRaisesInitialization,
  }

  // fraktor-added: negative control, a failure from `receive` names the actor that raises it.
  action mutantReceiveRenames: bool = all {
    state.cell == Alive,
    state' = carried(state, NamesItself),
    lastAction' = ReceiveNamesAnother,
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/actor/Actor.scala:198-210
  val theFailureKeepsItsName: bool = match lastAction {
    | CreateNamesItself => state.last == NamesItself
    | ReceiveNamesItself => state.last == NamesItself
    | CreateNamesAnother => state.last == NamesAnother
    | ReceiveNamesAnother => state.last == NamesAnother
    | _ => true
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/actor/ActorCell.scala:694-699
  val aFailedStartIsWrapped: bool = match lastAction {
    | StartFails => state.last == StartFailed
    | StartRaisesInitialization => state.last == StartFailed
    | _ => true
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/actor/ActorCell.scala:661-701
  val invariant: bool = and {
    contractHolds(state),
    theFailureKeepsItsName,
    aFailedStartIsWrapped,
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/actor/dungeon/Dispatch.scala:90-103
  run aCreateWithAFailureMakesNoActorTest = init.then(createNamesItself)
    .expect(state.cell == Ended and state.made == 0 and invariant)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/actor/Actor.scala:198-210
  run aCarriedFailureKeepsItsActorTest = init.then(createNamesAnother)
    .expect(state.last == NamesAnother and state.made == 0 and invariant)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/actor/ActorCell.scala:661-668
  run aLiveActorRaisesTheCarriedFailureTest = init.then(start).then(createNamesAnother)
    .expect(state.cell == Ended and state.told == 1 and invariant)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/actor/ActorCell.scala:661-668
  run aWaitingActorRaisesTheCarriedFailureTest = init.then(startFails).then(createNamesItself).then(childEnds)
    .expect(state.cell == Ended and state.told == 2 and state.made == 1 and invariant)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor-tests/src/test/scala/org/apache/pekko/actor/SupervisorSpec.scala:545-570
  run aRestartedStartWaitsForItsChildTest = init.then(startFails).then(childEnds)
    .expect(state.cell == Alive and state.made == 2 and invariant)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/actor/ActorCell.scala:694-699
  run aStartThatRaisesInitializationIsWrappedTest = init.then(startRaisesInitialization)
    .expect(state.last == StartFailed and state.cell == WaitsToCreate and invariant)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/actor/Actor.scala:198-210
  run aRaisedFailureKeepsItsActorTest = init.then(start).then(receiveNamesAnother)
    .expect(state.last == NamesAnother and state.cell == Ended and invariant)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/actor/Actor.scala:198-210
  run aRaisedFailureNamesItsOwnActorTest = init.then(start).then(receiveNamesItself)
    .expect(state.last == NamesItself and state.cell == Ended and invariant)

  // fraktor-added: the negative control breaks the invariant.
  run mutantDropWhileWaitingTest = init.then(startFails).then(mutantDropWhileWaiting)
    .expect(not(invariant))

  // fraktor-added: the negative control breaks the invariant.
  run mutantDropWhileAliveTest = init.then(start).then(mutantDropWhileAlive)
    .expect(not(invariant))

  // fraktor-added: the negative control breaks the invariant.
  run mutantMakeTheActorTest = init.then(mutantMakeTheActor)
    .expect(not(invariant))

  // fraktor-added: the negative control breaks the invariant.
  run mutantCreateRenamesTest = init.then(mutantCreateRenames)
    .expect(not(invariant))

  // fraktor-added: the negative control breaks the invariant.
  run mutantStartIsBareTest = init.then(mutantStartIsBare)
    .expect(not(invariant))

  // fraktor-added: the negative control breaks the invariant.
  run mutantStartIsNotWrappedAgainTest = init.then(mutantStartIsNotWrappedAgain)
    .expect(not(invariant))

  // fraktor-added: the negative control breaks the invariant.
  run mutantReceiveRenamesTest = init.then(start).then(mutantReceiveRenames)
    .expect(not(invariant))
}
