// SPDX-License-Identifier: Apache-2.0
// spec-kind: interface
// spec-version: 0.2.0
//
// A parent creates pools of two routees under one name with `context.actorOf`, in one turn (#2650,
// #2836).
//
// - A pool whose resizer fails, in the initial resize or on a message that the pool held while it
//   started, is refused with a `ConfigurationException`. Its name is free before the call returns.
// - Nothing stops the routees of such a pool. They go on under the cell that made them.
// - A cell keeps the names of its own children only. So the next pool under the same name makes all
//   of its routees, whatever the routees of the refused pool do.
//
// Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f
// impl: actor/src/main/scala/org/apache/pekko/actor/dungeon/Children.scala:39, actor/src/main/scala/org/apache/pekko/actor/dungeon/Children.scala:313-350, actor/src/main/scala/org/apache/pekko/actor/dungeon/ChildrenContainer.scala:142-150, actor/src/main/scala/org/apache/pekko/actor/ActorRefProvider.scala:745-762, actor/src/main/scala/org/apache/pekko/actor/RepointableActorRef.scala:112-135, actor/src/main/scala/org/apache/pekko/actor/RepointableActorRef.scala:224-250, actor/src/main/scala/org/apache/pekko/routing/RoutedActorCell.scala:114-130, actor/src/main/scala/org/apache/pekko/routing/Resizer.scala:295-325
// spec: no counterpart.
// Differences: none.
module router_resizer_start_contract {
  // fraktor-added: the size of every pool.
  pure val ROUTEES = 2

  // fraktor-added: bound of the refused pools in one run of the model.
  pure val MAX_REFUSED = 2

  // What the last `actorOf` of a pool gave.
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/actor/ActorRefProvider.scala:745-762
  type Spawn = NotSpawned | Created | ConfigurationFailed

  // What an `actorOf` of a plain actor under the name gave.
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/actor/dungeon/ChildrenContainer.scala:142-145
  type Reuse = NotReused | Reused | NameTaken

  // fraktor-added: `routees` are those of the pool that has the name, and `leftRoutees` are those of
  // the refused pools that still take messages.
  type State = { nameTaken: bool, spawn: Spawn, reuse: Reuse, routees: int, refused: int, leftRoutees: int }

  // fraktor-added: the one state variable.
  var state: State

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/actor/dungeon/Children.scala:39
  pure val initial: State =
    { nameTaken: false, spawn: NotSpawned, reuse: NotReused, routees: 0, refused: 0, leftRoutees: 0 }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/actor/dungeon/Children.scala:335-337
  pure def poolRefused(s: State): State = {
    ...s,
    spawn: ConfigurationFailed,
    refused: s.refused + 1,
    leftRoutees: s.leftRoutees + ROUTEES,
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/routing/RoutedActorCell.scala:114-130
  pure def poolCreated(s: State): State = { ...s, nameTaken: true, spawn: Created, routees: ROUTEES }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/actor/dungeon/ChildrenContainer.scala:142-145
  pure def nameReused(s: State): State =
    { ...s, nameTaken: true, reuse: if (s.nameTaken) NameTaken else Reused }

  // fraktor-added: whether the parent may still ask for a pool that is refused.
  pure def mayBeRefused(s: State): bool = not(s.nameTaken) and s.refused < MAX_REFUSED

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/actor/dungeon/Children.scala:39
  action init: bool = state' = initial

  // The resizer fails in `preSuperStart`, after the first routees.
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/routing/Resizer.scala:295-315
  action spawnThrowingInitialResize: bool = all { mayBeRefused(state), state' = poolRefused(state) }

  // The resizer fails as `replaceWith` routes what the pool held.
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/actor/RepointableActorRef.scala:129-131
  action spawnThrowingHeldMessage: bool = all { mayBeRefused(state), state' = poolRefused(state) }

  // The resizer does not fail. After a refusal this is the retry under the same name.
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/routing/RoutedActorCell.scala:114-130
  action spawnHealthyHeldMessage: bool = all { not(state.nameTaken), state' = poolCreated(state) }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/actor/dungeon/Children.scala:313-337
  action reuseSameName: bool = all {
    state.spawn != NotSpawned,
    state.reuse == NotReused,
    state' = nameReused(state),
  }

  // fraktor-added: the end of a walk.
  action done: bool = all { state.reuse != NotReused, state' = state }

  // fraktor-added: next-state relation of the model.
  action step: bool = any {
    spawnThrowingInitialResize,
    spawnThrowingHeldMessage,
    spawnHealthyHeldMessage,
    reuseSameName,
    done,
  }

  // fraktor-added: negative control, the name of a refused pool stays taken.
  action mutantNameStaysTaken: bool = all {
    mayBeRefused(state),
    state' = { ...poolRefused(state), nameTaken: true },
  }

  // fraktor-added: negative control, a name that is free counts as taken.
  action mutantReuseReportsNameTaken: bool = all {
    state.spawn == ConfigurationFailed,
    state.reuse == NotReused,
    not(state.nameTaken),
    state' = { ...nameReused(state), reuse: NameTaken },
  }

  // fraktor-added: negative control, the routees of a refused pool keep their names from those of
  // the next pool, which is created without any, as before #2440.
  action mutantLeftRouteesKeepTheirNames: bool = all {
    not(state.nameTaken),
    state.leftRoutees > 0,
    state' = { ...poolCreated(state), routees: 0 },
  }

  // fraktor-added: the walks that a negative control is in.
  action mutantStepNameStaysTaken: bool = any { step, mutantNameStaysTaken }

  // fraktor-added: the walks that a negative control is in.
  action mutantStepReuseReportsNameTaken: bool = any { step, mutantReuseReportsNameTaken }

  // fraktor-added: the walks that a negative control is in.
  action mutantStepLeftRouteesKeepTheirNames: bool = any { step, mutantLeftRouteesKeepTheirNames }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/actor/dungeon/Children.scala:335-337
  val failedStartFreesName: bool =
    (state.spawn == ConfigurationFailed and state.reuse == NotReused) implies not(state.nameTaken)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/actor/dungeon/ChildrenContainer.scala:142-145
  val reuseFindsTheNameOfAPool: bool =
    state.reuse != NotReused implies (state.reuse == NameTaken iff state.spawn == Created)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/routing/RoutedActorCell.scala:114-121
  val poolHasAllItsRoutees: bool = state.routees == (if (state.spawn == Created) ROUTEES else 0)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/routing/RoutedActorCell.scala:114-130
  val leftRouteesGoOn: bool = state.leftRoutees == state.refused * ROUTEES

  // fraktor-added: every rule of the contract.
  val invariant: bool = and {
    failedStartFreesName,
    reuseFindsTheNameOfAPool,
    poolHasAllItsRoutees,
    leftRouteesGoOn,
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/actor/dungeon/Children.scala:335-337
  run throwingHeldMessageFreesNameTest = init
    .then(spawnThrowingHeldMessage)
    .expect(invariant and not(state.nameTaken) and state.spawn == ConfigurationFailed)
    .then(reuseSameName)
    .expect(invariant and state.nameTaken and state.reuse == Reused)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/actor/dungeon/ChildrenContainer.scala:142-145
  run healthyHeldMessageKeepsNameTest = init
    .then(spawnHealthyHeldMessage)
    .expect(invariant and state.nameTaken and state.spawn == Created)
    .then(reuseSameName)
    .expect(invariant and state.nameTaken and state.reuse == NameTaken)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/routing/RoutedActorCell.scala:114-130
  run retriedPoolHasAllItsRouteesTest = init
    .then(spawnThrowingInitialResize)
    .then(spawnThrowingHeldMessage)
    .expect(invariant and state.leftRoutees == 2 * ROUTEES)
    .then(spawnHealthyHeldMessage)
    .expect(invariant and state.routees == ROUTEES and state.leftRoutees == 2 * ROUTEES)

  // fraktor-added: the negative control breaks the contract.
  run mutantNameStaysTakenTest = init.then(mutantNameStaysTaken).expect(not(failedStartFreesName))

  // fraktor-added: the negative control breaks the contract.
  run mutantReuseReportsNameTakenTest = init
    .then(spawnThrowingHeldMessage)
    .then(mutantReuseReportsNameTaken)
    .expect(not(reuseFindsTheNameOfAPool))

  // fraktor-added: the negative control breaks the contract.
  run mutantLeftRouteesKeepTheirNamesTest = init
    .then(spawnThrowingInitialResize)
    .then(mutantLeftRouteesKeepTheirNames)
    .expect(not(poolHasAllItsRoutees))
}
