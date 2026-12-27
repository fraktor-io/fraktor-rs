// SPDX-License-Identifier: Apache-2.0
// spec-kind: interface
// spec-version: 0.2.0
//
// The states of an entity as its shard keeps them: which changes the shard accepts with and without
// remembered entities, who waits for the answer of a start, and what a forbidden change leads to.
//
// Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f
// impl: cluster-sharding/src/main/scala/org/apache/pekko/cluster/sharding/Shard.scala:177-191, cluster-sharding/src/main/scala/org/apache/pekko/cluster/sharding/Shard.scala:198-287
// spec: cluster-sharding/src/test/scala/org/apache/pekko/cluster/sharding/EntitiesSpec.scala:39-119
// Differences: none.
module entity_state_table_contract {
  // fraktor-added: two callers that ask for a start, and as many incarnations of the entity.
  pure val REFS = Set(1, 2)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f cluster-sharding/src/main/scala/org/apache/pekko/cluster/sharding/Shard.scala:198-287
  type EntityState =
    | NoState
    | RememberedButNotCreated
    | RememberingStart(Set[int])
    | RememberingStop
    | Active(int)
    | Passivating(int)
    | WaitingForRestart

  // fraktor-added: the names of the states.
  type Kind = KNone | KRemembered | KStarting | KStopping | KActive | KPassivating | KRestarting

  // fraktor-added: what the last change led to.
  type Answer = Created | Changed | Forbidden

  // fraktor-added: one entity, whether the shard remembers its entities, and the last change with the state before it.
  type State = { entity: EntityState, remembers: bool, before: EntityState, answer: Answer }

  // fraktor-added: the call that a replay makes. A mutant makes the same call and expects another answer.
  type Action =
    | Init
    | Create({ remembers: bool })
    | Change({ target: EntityState })
    | MutantActiveBeforeTheStoreKnows({ target: EntityState })
    | MutantForgetsWhoWaits({ target: EntityState })
    | MutantRevivesDuringStop({ target: EntityState })
    | MutantRemovedWithoutStop({ target: EntityState })

  // fraktor-added: the one state variable.
  var state: State

  // fraktor-added: names the call for the replay.
  var lastAction: Action

  // fraktor-added: the name of a state.
  pure def kindOf(s: EntityState): Kind = match s {
    | NoState => KNone
    | RememberedButNotCreated => KRemembered
    | RememberingStart(ackTo) => KStarting
    | RememberingStop => KStopping
    | Active(ref) => KActive
    | Passivating(ref) => KPassivating
    | WaitingForRestart => KRestarting
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f cluster-sharding/src/main/scala/org/apache/pekko/cluster/sharding/Shard.scala:198-287
  pure def allows(source: Kind, target: Kind, remembers: bool): bool = match source {
    | KNone => (target == KRemembered and remembers) or target == KStarting or (target == KActive and not(remembers))
    | KRemembered => target == KActive or target == KStopping
    | KStarting => target == KActive or target == KStarting
    | KStopping => target == KNone
    | KActive => target == KPassivating or target == KRestarting or (target == KNone and not(remembers))
    | KPassivating => target == KStopping or (target == KNone and not(remembers))
    | KRestarting => target == KStarting or target == KActive
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f cluster-sharding/src/main/scala/org/apache/pekko/cluster/sharding/Shard.scala:221-228
  pure def waiting(s: EntityState): Set[int] = match s {
    | RememberingStart(ackTo) => ackTo
    | _ => Set()
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f cluster-sharding/src/main/scala/org/apache/pekko/cluster/sharding/Shard.scala:238-245
  pure def after(source: EntityState, target: EntityState): EntityState =
    if (kindOf(source) == KStarting and kindOf(target) == KStarting)
      RememberingStart(waiting(source).union(waiting(target)))
    else target

  // fraktor-added: an entity that the shard does not know.
  pure def unknown(remembers: bool): State =
    { entity: NoState, remembers: remembers, before: NoState, answer: Created }

  // fraktor-added: the state after a change that a broken shard accepts.
  pure def broken(s: State, target: EntityState): State =
    { entity: target, remembers: s.remembers, before: s.entity, answer: Changed }

  // fraktor-added: starts with remembered entities.
  action init: bool = all { state' = unknown(true), lastAction' = Init }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f cluster-sharding/src/main/scala/org/apache/pekko/cluster/sharding/Shard.scala:198-205
  action create(remembers: bool): bool = all {
    state' = unknown(remembers),
    lastAction' = Create({ remembers: remembers }),
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f cluster-sharding/src/main/scala/org/apache/pekko/cluster/sharding/Shard.scala:178-191
  action change(target: EntityState): bool = all {
    state' = {
      entity: after(state.entity, target),
      remembers: state.remembers,
      before: state.entity,
      answer: if (allows(kindOf(state.entity), kindOf(target), state.remembers)) Changed else Forbidden,
    },
    lastAction' = Change({ target: target }),
  }

  // fraktor-added: next-state relation of the model.
  action step: bool = {
    nondet remembers = Set(true, false).oneOf()
    nondet target = Set(NoState, RememberedButNotCreated, RememberingStop, WaitingForRestart,
      RememberingStart(Set()), RememberingStart(Set(1)), RememberingStart(Set(2)),
      Active(1), Active(2), Passivating(1), Passivating(2)).oneOf()
    any {
      create(remembers),
      change(target),
    }
  }

  // fraktor-added: negative control, an entity that runs before the store knows it.
  action mutantActiveBeforeTheStoreKnows(ref: int): bool = all {
    state.remembers and state.entity == NoState,
    state' = broken(state, Active(ref)),
    lastAction' = MutantActiveBeforeTheStoreKnows({ target: Active(ref) }),
  }

  // fraktor-added: negative control, a second start that drops the caller of the first one.
  action mutantForgetsWhoWaits(ref: int): bool = all {
    waiting(state.entity).exclude(Set(ref)).size() > 0,
    state' = broken(state, RememberingStart(Set(ref))),
    lastAction' = MutantForgetsWhoWaits({ target: RememberingStart(Set(ref)) }),
  }

  // fraktor-added: negative control, an entity that runs again while the store records its stop.
  action mutantRevivesDuringStop(ref: int): bool = all {
    state.entity == RememberingStop,
    state' = broken(state, Active(ref)),
    lastAction' = MutantRevivesDuringStop({ target: Active(ref) }),
  }

  // fraktor-added: negative control, a remembered entity that disappears without a record of its stop.
  action mutantRemovedWithoutStop: bool = all {
    state.remembers and kindOf(state.entity) == KPassivating,
    state' = broken(state, NoState),
    lastAction' = MutantRemovedWithoutStop({ target: NoState }),
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f cluster-sharding/src/main/scala/org/apache/pekko/cluster/sharding/Shard.scala:141-173
  val runningEntitiesHadAStart: bool =
    (state.answer == Changed and kindOf(state.entity) == KActive and state.remembers)
      implies Set(KRemembered, KStarting, KRestarting).contains(kindOf(state.before))

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f cluster-sharding/src/main/scala/org/apache/pekko/cluster/sharding/Shard.scala:255-260
  val aStopIsStoredBeforeAnythingElse: bool =
    (state.answer == Changed and kindOf(state.before) == KStopping) implies state.entity == NoState

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f cluster-sharding/src/main/scala/org/apache/pekko/cluster/sharding/Shard.scala:265-278
  val rememberedEntitiesLeaveThroughAStop: bool =
    (state.answer == Changed and state.remembers and state.entity == NoState) implies state.before == RememberingStop

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f cluster-sharding/src/main/scala/org/apache/pekko/cluster/sharding/Shard.scala:238-245
  val nobodyWhoWaitsIsForgotten: bool =
    (state.answer == Changed and kindOf(state.entity) == KStarting)
      implies waiting(state.before).subseteq(waiting(state.entity))

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f cluster-sharding/src/main/scala/org/apache/pekko/cluster/sharding/Shard.scala:179-191
  val aForbiddenChangeIsNoArrowOfTheTable: bool =
    state.answer == Forbidden implies not(allows(kindOf(state.before), kindOf(state.entity), state.remembers))

  // fraktor-added: everything that a shard can rely on.
  val invariant: bool = and {
    runningEntitiesHadAStart,
    aStopIsStoredBeforeAnythingElse,
    rememberedEntitiesLeaveThroughAStop,
    nobodyWhoWaitsIsForgotten,
    aForbiddenChangeIsNoArrowOfTheTable,
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f cluster-sharding/src/test/scala/org/apache/pekko/cluster/sharding/EntitiesSpec.scala:46-55
  run alreadyRememberedTest = init
    .then(change(RememberedButNotCreated)).expect(state.answer == Changed and invariant)
    .then(change(Active(1))).expect(state.answer == Changed and invariant)
    .then(change(WaitingForRestart)).expect(state.answer == Changed and invariant)
    .then(change(RememberingStart(Set()))).expect(state.answer == Changed and invariant)
    .then(change(Active(2))).expect(state.answer == Changed and state.entity == Active(2) and invariant)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f cluster-sharding/src/test/scala/org/apache/pekko/cluster/sharding/EntitiesSpec.scala:88-99
  run fullyRemovedTest = init
    .then(change(RememberingStart(Set()))).expect(state.answer == Changed and invariant)
    .then(change(Active(1))).expect(state.answer == Changed and invariant)
    .then(change(Passivating(1))).expect(state.answer == Changed and invariant)
    .then(change(RememberingStop)).expect(state.answer == Changed and invariant)
    .then(change(NoState)).expect(state.answer == Changed and state.entity == NoState and invariant)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f cluster-sharding/src/test/scala/org/apache/pekko/cluster/sharding/EntitiesSpec.scala:100-119
  run withoutRememberedEntitiesTest = init
    .then(create(false)).expect(invariant)
    .then(change(RememberedButNotCreated)).expect(state.answer == Forbidden and invariant)
    .then(create(false))
    .then(change(Active(1))).expect(state.answer == Changed and invariant)
    .then(change(Passivating(1))).expect(state.answer == Changed and state.entity == Passivating(1) and invariant)
    .then(change(NoState)).expect(state.answer == Changed and invariant)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f cluster-sharding/src/main/scala/org/apache/pekko/cluster/sharding/Shard.scala:235-247
  run twoCallersWaitTest = init
    .then(change(RememberingStart(Set(1)))).expect(waiting(state.entity) == Set(1) and invariant)
    .then(change(RememberingStart(Set()))).expect(waiting(state.entity) == Set(1) and invariant)
    .then(change(RememberingStart(Set(2)))).expect(waiting(state.entity) == Set(1, 2) and invariant)
    .then(change(Active(1))).expect(state.answer == Changed and invariant)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f cluster-sharding/src/main/scala/org/apache/pekko/cluster/sharding/Shard.scala:179-191
  run forbiddenChangeTest = init
    .then(change(Active(1))).expect(state.answer == Forbidden and state.entity == Active(1) and invariant)
    .then(change(NoState)).expect(state.answer == Forbidden and invariant)
    .then(change(RememberingStop)).expect(state.answer == Forbidden and invariant)
    .then(change(Active(1))).expect(state.answer == Forbidden and invariant)

  // fraktor-added: this negative control breaks the contract.
  run mutantActiveBeforeTheStoreKnowsTest = init.then(mutantActiveBeforeTheStoreKnows(1))
    .expect(not(runningEntitiesHadAStart))

  // fraktor-added: this negative control breaks the contract.
  run mutantForgetsWhoWaitsTest = init.then(change(RememberingStart(Set(1)))).then(mutantForgetsWhoWaits(2))
    .expect(not(nobodyWhoWaitsIsForgotten))

  // fraktor-added: this negative control breaks the contract.
  run mutantRevivesDuringStopTest = init.then(change(RememberedButNotCreated)).then(change(RememberingStop))
    .then(mutantRevivesDuringStop(1)).expect(not(aStopIsStoredBeforeAnythingElse))

  // fraktor-added: this negative control breaks the contract.
  run mutantRemovedWithoutStopTest = init.then(change(RememberingStart(Set()))).then(change(Active(1)))
    .then(change(Passivating(1))).then(mutantRemovedWithoutStop).expect(not(rememberedEntitiesLeaveThroughAStop))
}
