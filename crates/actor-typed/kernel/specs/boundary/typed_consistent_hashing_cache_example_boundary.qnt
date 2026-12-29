// SPDX-License-Identifier: Apache-2.0
// spec-kind: boundary
// spec-version: 0.2.0
//
// The cache `cache_pool` of the `typed_consistent_hashing_router` example, as those who send it commands see
// it: whatever routee a key belongs to, the pool answers like one map.
//
// Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f
// impl: docs/src/test/scala/docs/routing/ConsistentHashingRouterDocSpec.scala:29-37
// spec: docs/src/test/scala/docs/routing/ConsistentHashingRouterDocSpec.scala:72-83
// Differences: the commands are typed and carry a `reply_to`, and the answer also names the routee.
//
// Keys: `KeyA` and `KeyB` belong to one routee, and `KeyC` to another. The replay looks for such keys.
//
// Actions and what the replay sends to the pool:
// - `insert`, `replace` -> `Entry` for a key without and with a value
// - `lookup` -> `Get`
// - `evict` -> `Evict`, also for a key without a value
// - `idle` -> nothing. The cache waits, so the model never runs out of steps.
// After each step the replay sends `Get` for every key to read the cache.
//
// Left out: the choice of the routee and the end of a routee, which `typed_pool_router_contract` has.
module typed_consistent_hashing_cache_example_rules {
  // fraktor-added: three keys on two routees.
  type Key = KeyA | KeyB | KeyC

  // fraktor-added: what the cache has for a key, out of two values.
  type Slot = Empty | One | Two

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f docs/src/test/scala/docs/routing/ConsistentHashingRouterDocSpec.scala:30
  type Cache = { a: Slot, b: Slot, c: Slot }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f docs/src/test/scala/docs/routing/ConsistentHashingRouterDocSpec.scala:34
  type Answer = NotAsked | Missing | FoundOne | FoundTwo

  // fraktor-added: what the cache has to hold after all commands, and the answer to the last step. `broken` notes a
  // wrong answer.
  type Contract = { wanted: Cache, answer: Answer, broken: bool }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f docs/src/test/scala/docs/routing/ConsistentHashingRouterDocSpec.scala:30
  pure val NO_ENTRIES: Cache = { a: Empty, b: Empty, c: Empty }

  // fraktor-added: nobody has sent a command.
  pure val initial: Contract = { wanted: NO_ENTRIES, answer: NotAsked, broken: false }

  // fraktor-added: reads one key.
  pure def slotOf(cache: Cache, key: Key): Slot = match key {
    | KeyA => cache.a
    | KeyB => cache.b
    | KeyC => cache.c
  }

  // fraktor-added: changes one key and leaves the others.
  pure def withSlot(cache: Cache, key: Key, slot: Slot): Cache = match key {
    | KeyA => { ...cache, a: slot }
    | KeyB => { ...cache, b: slot }
    | KeyC => { ...cache, c: slot }
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f docs/src/test/scala/docs/routing/ConsistentHashingRouterDocSpec.scala:34
  pure def answerFor(slot: Slot): Answer = match slot {
    | Empty => Missing
    | One => FoundOne
    | Two => FoundTwo
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f docs/src/test/scala/docs/routing/ConsistentHashingRouterDocSpec.scala:33
  pure def stores(c: Contract, key: Key, value: Slot): Contract =
    { wanted: withSlot(c.wanted, key, value), answer: NotAsked, broken: c.broken }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f docs/src/test/scala/docs/routing/ConsistentHashingRouterDocSpec.scala:35
  pure def evicts(c: Contract, key: Key): Contract =
    { wanted: withSlot(c.wanted, key, Empty), answer: NotAsked, broken: c.broken }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f docs/src/test/scala/docs/routing/ConsistentHashingRouterDocSpec.scala:34
  pure def looksUp(c: Contract, key: Key, answer: Answer): Contract =
    { wanted: c.wanted, answer: answer, broken: c.broken or answer != answerFor(slotOf(c.wanted, key)) }

  // fraktor-added: a step without a command gets no answer.
  pure def waits(c: Contract): Contract = { ...c, answer: NotAsked }

  // fraktor-added: every answer was right, and the cache holds the last value of each key.
  pure def contractHolds(c: Contract, cache: Cache): bool = and { not(c.broken), cache == c.wanted }
}

module typed_consistent_hashing_cache_example_boundary {
  import typed_consistent_hashing_cache_example_rules as contract

  // fraktor-added: what the routees hold together, and what their users have seen.
  type State = { cache: contract::Cache, seen: contract::Contract }

  // fraktor-added: the one state variable.
  var state: State

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f docs/src/test/scala/docs/routing/ConsistentHashingRouterDocSpec.scala:30
  pure val initial: State = { cache: contract::NO_ENTRIES, seen: contract::initial }

  // fraktor-added: the cache is `cache` after an `Entry`.
  pure def stored(s: State, key: contract::Key, value: contract::Slot, cache: contract::Cache): State =
    { cache: cache, seen: contract::stores(s.seen, key, value) }

  // fraktor-added: the cache is `cache` after an `Evict`.
  pure def evicted(s: State, key: contract::Key, cache: contract::Cache): State =
    { cache: cache, seen: contract::evicts(s.seen, key) }

  // fraktor-added: the cache is `cache` after a `Get` with `answer`.
  pure def lookedUp(s: State, key: contract::Key, answer: contract::Answer, cache: contract::Cache): State =
    { cache: cache, seen: contract::looksUp(s.seen, key, answer) }

  // fraktor-added: start of every walk.
  action init: bool = state' = initial

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f docs/src/test/scala/docs/routing/ConsistentHashingRouterDocSpec.scala:33
  action insert: bool = {
    nondet key = Set(contract::KeyA, contract::KeyB, contract::KeyC).oneOf()
    nondet value = Set(contract::One, contract::Two).oneOf()
    all {
      contract::slotOf(state.cache, key) == contract::Empty,
      state' = stored(state, key, value, contract::withSlot(state.cache, key, value)),
    }
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f docs/src/test/scala/docs/routing/ConsistentHashingRouterDocSpec.scala:33
  action replace: bool = {
    nondet key = Set(contract::KeyA, contract::KeyB, contract::KeyC).oneOf()
    nondet value = Set(contract::One, contract::Two).oneOf()
    all {
      contract::slotOf(state.cache, key) != contract::Empty,
      state' = stored(state, key, value, contract::withSlot(state.cache, key, value)),
    }
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f docs/src/test/scala/docs/routing/ConsistentHashingRouterDocSpec.scala:34
  action lookup: bool = {
    nondet key = Set(contract::KeyA, contract::KeyB, contract::KeyC).oneOf()
    val answer = contract::answerFor(contract::slotOf(state.cache, key))
    state' = lookedUp(state, key, answer, state.cache)
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f docs/src/test/scala/docs/routing/ConsistentHashingRouterDocSpec.scala:35
  action evict: bool = {
    nondet key = Set(contract::KeyA, contract::KeyB, contract::KeyC).oneOf()
    state' = evicted(state, key, contract::withSlot(state.cache, key, contract::Empty))
  }

  // fraktor-added: nobody sends a command.
  action idle: bool = state' = { ...state, seen: contract::waits(state.seen) }

  // fraktor-added: next-state relation of the model.
  action step: bool = any { insert, replace, lookup, evict, idle }

  // fraktor-added: a fixed command, for walks that need this entry.
  action storeOneAtA: bool =
    state' = stored(state, contract::KeyA, contract::One, { ...state.cache, a: contract::One })

  // fraktor-added: a fixed command, for walks that need an entry on the routee of `KeyA`.
  action storeOneAtB: bool =
    state' = stored(state, contract::KeyB, contract::One, { ...state.cache, b: contract::One })

  // fraktor-added: negative control, a new entry is not kept.
  action mutantInsertIsLost: bool = all {
    state.cache.a == contract::Empty,
    state' = stored(state, contract::KeyA, contract::One, state.cache),
  }

  // fraktor-added: next-state relation with `mutantInsertIsLost`.
  action mutantInsertIsLostStep: bool = any { idle, mutantInsertIsLost }

  // fraktor-added: negative control, a new entry drops the other entry of its routee.
  action mutantInsertDropsNeighbour: bool = all {
    all { state.cache.a == contract::Empty, state.cache.b == contract::One },
    state' = stored(state, contract::KeyA, contract::One, { ...state.cache, a: contract::One, b: contract::Empty }),
  }

  // fraktor-added: next-state relation with `mutantInsertDropsNeighbour`.
  action mutantInsertDropsNeighbourStep: bool = any { storeOneAtB, mutantInsertDropsNeighbour }

  // fraktor-added: negative control, an entry for a key in use does not replace the old value.
  action mutantReplaceKeepsOld: bool = all {
    state.cache.a == contract::One,
    state' = stored(state, contract::KeyA, contract::Two, state.cache),
  }

  // fraktor-added: next-state relation with `mutantReplaceKeepsOld`.
  action mutantReplaceKeepsOldStep: bool = any { storeOneAtA, mutantReplaceKeepsOld }

  // fraktor-added: negative control, an evicted entry stays.
  action mutantEvictKeepsEntry: bool = all {
    state.cache.a == contract::One,
    state' = evicted(state, contract::KeyA, state.cache),
  }

  // fraktor-added: next-state relation with `mutantEvictKeepsEntry`.
  action mutantEvictKeepsEntryStep: bool = any { storeOneAtA, mutantEvictKeepsEntry }

  // fraktor-added: negative control, an eviction takes the other entry of the routee along.
  action mutantEvictClearsRoutee: bool = all {
    all { state.cache.a == contract::One, state.cache.b == contract::One },
    state' = evicted(state, contract::KeyA, { ...state.cache, a: contract::Empty, b: contract::Empty }),
  }

  // fraktor-added: next-state relation with `mutantEvictClearsRoutee`.
  action mutantEvictClearsRouteeStep: bool = any { storeOneAtA, storeOneAtB, mutantEvictClearsRoutee }

  // fraktor-added: negative control, a lookup does not find the entry.
  action mutantLookupMisses: bool = all {
    state.cache.a == contract::One,
    state' = lookedUp(state, contract::KeyA, contract::Missing, state.cache),
  }

  // fraktor-added: next-state relation with `mutantLookupMisses`.
  action mutantLookupMissesStep: bool = any { storeOneAtA, mutantLookupMisses }

  // fraktor-added: negative control, a lookup takes the entry out.
  action mutantLookupRemoves: bool = all {
    state.cache.a == contract::One,
    state' = lookedUp(state, contract::KeyA, contract::FoundOne, { ...state.cache, a: contract::Empty }),
  }

  // fraktor-added: next-state relation with `mutantLookupRemoves`.
  action mutantLookupRemovesStep: bool = any { storeOneAtA, mutantLookupRemoves }

  // fraktor-added: entry point for bounded verification.
  val invariant: bool = contract::contractHolds(state.seen, state.cache)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f docs/src/test/scala/docs/routing/ConsistentHashingRouterDocSpec.scala:72-83
  run lastValueIsFoundUntilItIsEvictedTest = init
    .then(storeOneAtA).then(storeOneAtB)
    .then(state' = lookedUp(state, contract::KeyA, contract::answerFor(state.cache.a), state.cache))
    .expect(state.seen.answer == contract::FoundOne and invariant)
    .then(state' = stored(state, contract::KeyA, contract::Two, { ...state.cache, a: contract::Two }))
    .then(state' = lookedUp(state, contract::KeyA, contract::answerFor(state.cache.a), state.cache))
    .expect(state.seen.answer == contract::FoundTwo and invariant)
    .then(state' = evicted(state, contract::KeyA, { ...state.cache, a: contract::Empty }))
    .then(state' = lookedUp(state, contract::KeyA, contract::answerFor(state.cache.a), state.cache))
    .expect(state.seen.answer == contract::Missing and state.cache.b == contract::One and invariant)

  // fraktor-added: each negative control breaks the invariant.
  run mutantsBreakTheInvariantTest = init
    .then(mutantInsertIsLost).expect(not(invariant))
    .then(init).then(storeOneAtB).then(mutantInsertDropsNeighbour).expect(not(invariant))
    .then(init).then(storeOneAtA).then(mutantReplaceKeepsOld).expect(not(invariant))
    .then(init).then(storeOneAtA).then(mutantEvictKeepsEntry).expect(not(invariant))
    .then(init).then(storeOneAtA).then(storeOneAtB).then(mutantEvictClearsRoutee).expect(not(invariant))
    .then(init).then(storeOneAtA).then(mutantLookupMisses).expect(not(invariant))
    .then(init).then(storeOneAtA).then(mutantLookupRemoves).expect(not(invariant))
}
