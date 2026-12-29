// SPDX-License-Identifier: Apache-2.0
// spec-kind: interface
// spec-version: 0.2.0
//
// Which keys and values a `TypedMultiMap` holds after each of its operations.
//
// Every operation gives a new map, so `state.before` is the map that it was called on and `state.held` the map that it
// gave. A replay compares both, which shows that no operation changes its receiver. The two cases of the `*Spec` that
// say what does not compile (TypedMultiMapSpec.scala:71-77) have no state and are not modelled.
//
// Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f
// impl: actor/src/main/scala/org/apache/pekko/util/TypedMultiMap.scala:41-125
// spec: actor-tests/src/test/scala-2/org/apache/pekko/util/TypedMultiMapSpec.scala:34-69
// Differences: none.
module typed_multi_map_contract {
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor-tests/src/test/scala-2/org/apache/pekko/util/TypedMultiMapSpec.scala:36-46
  pure val KEYS = Set(1, 2)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor-tests/src/test/scala-2/org/apache/pekko/util/TypedMultiMapSpec.scala:36-41
  pure val VALUES = Set(42, 43)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/util/TypedMultiMap.scala:119
  pure val EMPTY: Entries = KEYS.mapBy(_ => Absent)

  // The underlying map of the original has a set for a key, or no entry.
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/util/TypedMultiMap.scala:41
  type Entry = Absent | Present(Set[int])

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/util/TypedMultiMap.scala:41
  type Entries = int -> Entry

  // fraktor-added: the map that the last operation was called on, and the map that it gave.
  type State = { before: Entries, held: Entries }

  // fraktor-added: the step that a replay plays, with its arguments. `Concat` has the entries of the other map.
  type Action =
    | Init
    | Inserted({ key: int, value: int })
    | Removed({ key: int, value: int })
    | ValueRemoved({ value: int })
    | KeyRemoved({ key: int })
    | SetAll({ key: int, values: Set[int] })
    | Concat({ other: Entries })

  // fraktor-added: the one state variable.
  var state: State

  // fraktor-added: names the step for the replay.
  var lastAction: Action

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/util/TypedMultiMap.scala:124
  pure val initial: State = { before: EMPTY, held: EMPTY }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/util/TypedMultiMap.scala:62-66
  pure def valuesOf(entry: Entry): Set[int] = match entry {
    | Absent => Set()
    | Present(values) => values
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/util/TypedMultiMap.scala:46
  pure def keySet(entries: Entries): Set[int] = KEYS.filter(key => entries.get(key) != Absent)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/util/TypedMultiMap.scala:71-77
  pure def withoutValue(entries: Entries, value: int): Entries = KEYS.mapBy(key =>
    match entries.get(key) {
      | Absent => Absent
      | Present(values) => if (values == Set(value)) Absent else Present(values.exclude(Set(value)))
    })

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/util/TypedMultiMap.scala:87-97
  pure def withoutMapping(entries: Entries, key: int, value: int): Entries =
    entries.set(key, match entries.get(key) {
      | Absent => Absent
      | Present(values) =>
        if (values.contains(value) and values == Set(value)) Absent else Present(values.exclude(Set(value)))
    })

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/util/TypedMultiMap.scala:107-108
  pure def joined(entries: Entries, other: Entries): Entries =
    KEYS.mapBy(key => if (other.get(key) == Absent) entries.get(key) else other.get(key))

  // fraktor-added: every key with each of its values, which is what the rules below speak about.
  pure def mappings(entries: Entries): Set[(int, int)] =
    tuples(KEYS, VALUES).filter(((key, value)) => valuesOf(entries.get(key)).contains(value))

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/util/TypedMultiMap.scala:119-124
  action init: bool = all { state' = initial, lastAction' = Init }

  // fraktor-added: the map becomes the receiver of the operation that gave `result`.
  action gives(result: Entries, called: Action): bool = all {
    state' = { before: state.held, held: result },
    lastAction' = called,
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/util/TypedMultiMap.scala:51-57
  action inserted(key: int, value: int): bool = gives(
    state.held.set(key, Present(valuesOf(state.held.get(key)).union(Set(value)))),
    Inserted({ key: key, value: value }),
  )

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/util/TypedMultiMap.scala:87-97
  action removed(key: int, value: int): bool =
    gives(withoutMapping(state.held, key, value), Removed({ key: key, value: value }))

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/util/TypedMultiMap.scala:71-77
  action valueRemoved(value: int): bool = gives(withoutValue(state.held, value), ValueRemoved({ value: value }))

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/util/TypedMultiMap.scala:82
  action keyRemoved(key: int): bool = gives(state.held.set(key, Absent), KeyRemoved({ key: key }))

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/util/TypedMultiMap.scala:99-100
  action setAll(key: int, values: Set[int]): bool =
    gives(state.held.set(key, Present(values)), SetAll({ key: key, values: values }))

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/util/TypedMultiMap.scala:107-108
  action concatenated(other: Entries): bool = gives(joined(state.held, other), Concat({ other: other }))

  // fraktor-added: next-state relation of the model.
  action step: bool = {
    nondet key = KEYS.oneOf()
    nondet value = VALUES.oneOf()
    nondet values = VALUES.powerset().oneOf()
    any {
      inserted(key, value),
      removed(key, value),
      valueRemoved(value),
      keyRemoved(key),
      setAll(key, values),
      concatenated(EMPTY.set(key, Present(values))),
    }
  }

  // fraktor-added: negative control, an insertion replaces the values of the key.
  action mutantInsertedReplaces(key: int, value: int): bool =
    gives(state.held.set(key, Present(Set(value))), Inserted({ key: key, value: value }))

  // fraktor-added: negative control, a key stays without its last value after `removed`.
  action mutantRemovedKeepsTheKey(key: int, value: int): bool = gives(
    state.held.set(key, Present(valuesOf(state.held.get(key)).exclude(Set(value)))),
    Removed({ key: key, value: value }),
  )

  // fraktor-added: negative control, a key stays without its last value after `valueRemoved`.
  action mutantValueRemovedKeepsTheKey(value: int): bool = gives(
    KEYS.mapBy(key => match state.held.get(key) {
      | Absent => Absent
      | Present(values) => Present(values.exclude(Set(value)))
    }),
    ValueRemoved({ value: value }),
  )

  // fraktor-added: negative control, `++` merges the values of a key that is in both maps.
  action mutantConcatMerges(other: Entries): bool = gives(
    KEYS.mapBy(key =>
      if (state.held.get(key) == Absent and other.get(key) == Absent) Absent
      else Present(valuesOf(state.held.get(key)).union(valuesOf(other.get(key))))),
    Concat({ other: other }),
  )

  // Each operation changes the mappings that its name says, and no others.
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/util/TypedMultiMap.scala:48-108
  val mappingsFollowTheOperation: bool = {
    val before = mappings(state.before)
    mappings(state.held) == match lastAction {
      | Init => Set()
      | Inserted(call) => before.union(Set((call.key, call.value)))
      | Removed(call) => before.exclude(Set((call.key, call.value)))
      | ValueRemoved(call) => before.filter(mapping => mapping._2 != call.value)
      | KeyRemoved(call) => before.filter(mapping => mapping._1 != call.key)
      | SetAll(call) => before.filter(mapping => mapping._1 != call.key)
          .union(call.values.map(value => (call.key, value)))
      | Concat(call) => before.filter(mapping => not(keySet(call.other).contains(mapping._1)))
          .union(mappings(call.other))
    }
  }

  // A key leaves the map with its last value. Only `setAll` and `++` bring a key without a value.
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/util/TypedMultiMap.scala:43-108
  val keysFollowTheOperation: bool = {
    val before = keySet(state.before)
    keySet(state.held) == match lastAction {
      | Init => Set()
      | Inserted(call) => before.union(Set(call.key))
      | Removed(call) => before.filter(key => key != call.key or valuesOf(state.before.get(key)) != Set(call.value))
      | ValueRemoved(call) => before.filter(key => valuesOf(state.before.get(key)) != Set(call.value))
      | KeyRemoved(call) => before.exclude(Set(call.key))
      | SetAll(call) => before.union(Set(call.key))
      | Concat(call) => before.union(keySet(call.other))
    }
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/util/TypedMultiMap.scala:41-125
  val invariant: bool = mappingsFollowTheOperation and keysFollowTheOperation

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor-tests/src/test/scala-2/org/apache/pekko/util/TypedMultiMapSpec.scala:34-42
  run sameKeyTest = init
    .then(inserted(1, 42)).expect(valuesOf(state.held.get(1)) == Set(42) and invariant)
    .then(inserted(1, 43)).expect(valuesOf(state.held.get(1)) == Set(42, 43) and invariant)
    .then(removed(1, 42)).expect(valuesOf(state.held.get(1)) == Set(43) and invariant)
    .then(removed(1, 43)).expect(valuesOf(state.held.get(1)) == Set() and keySet(state.held) == Set() and invariant)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor-tests/src/test/scala-2/org/apache/pekko/util/TypedMultiMapSpec.scala:44-51
  run multipleKeysTest = init
    .then(inserted(1, 42)).then(inserted(2, 43))
    .expect(valuesOf(state.held.get(1)) == Set(42) and valuesOf(state.held.get(2)) == Set(43) and invariant)
    .then(removed(1, 42))
    .expect(valuesOf(state.held.get(1)) == Set() and valuesOf(state.held.get(2)) == Set(43) and invariant)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor-tests/src/test/scala-2/org/apache/pekko/util/TypedMultiMapSpec.scala:53-60
  run valueFromAllKeysTest = init
    .then(inserted(1, 42)).then(inserted(2, 43)).then(inserted(2, 42)).then(valueRemoved(42))
    .expect(valuesOf(state.held.get(1)) == Set() and valuesOf(state.held.get(2)) == Set(43) and invariant)
    .then(valueRemoved(42)).expect(keySet(state.held) == Set(2) and invariant)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor-tests/src/test/scala-2/org/apache/pekko/util/TypedMultiMapSpec.scala:62-69
  run allValuesOfAKeyTest = init
    .then(inserted(1, 42)).then(inserted(2, 43)).then(inserted(2, 42)).then(keyRemoved(1))
    .expect(valuesOf(state.held.get(1)) == Set() and valuesOf(state.held.get(2)) == Set(42, 43) and invariant)
    .then(keyRemoved(1)).expect(keySet(state.held) == Set(2) and invariant)

  // fraktor-added: `setAll` keeps a key without a value, and no removal of a value takes it away.
  run keyWithoutAValueTest = init
    .then(setAll(1, Set(42, 43))).expect(valuesOf(state.held.get(1)) == Set(42, 43) and invariant)
    .then(setAll(1, Set())).then(valueRemoved(42)).then(removed(1, 42))
    .expect(keySet(state.held) == Set(1) and valuesOf(state.held.get(1)) == Set() and invariant)
    .then(removed(2, 42)).then(inserted(1, 42)).expect(valuesOf(state.held.get(1)) == Set(42) and invariant)

  // fraktor-added: the entries of the other map take the place of the entries of the first.
  run concatTest = init
    .then(inserted(1, 42)).then(inserted(2, 42)).then(concatenated(EMPTY.set(1, Present(Set(43)))))
    .expect(valuesOf(state.held.get(1)) == Set(43) and valuesOf(state.held.get(2)) == Set(42) and invariant)
    .then(concatenated(EMPTY)).then(concatenated(EMPTY.set(2, Present(Set()))))
    .expect(keySet(state.held) == Set(1, 2) and valuesOf(state.held.get(2)) == Set() and invariant)

  // fraktor-added: the first negative control breaks the invariant.
  run mutantInsertedReplacesTest = init
    .then(inserted(1, 42)).then(mutantInsertedReplaces(1, 43)).expect(not(mappingsFollowTheOperation))

  // fraktor-added: the second negative control breaks the invariant.
  run mutantRemovedKeepsTheKeyTest = init
    .then(inserted(1, 42)).then(mutantRemovedKeepsTheKey(1, 42)).expect(not(keysFollowTheOperation))

  // fraktor-added: the third negative control breaks the invariant.
  run mutantValueRemovedKeepsTheKeyTest = init
    .then(inserted(1, 42)).then(inserted(2, 43)).then(mutantValueRemovedKeepsTheKey(42))
    .expect(not(keysFollowTheOperation))

  // fraktor-added: the fourth negative control breaks the invariant.
  run mutantConcatMergesTest = init
    .then(inserted(1, 42)).then(mutantConcatMerges(EMPTY.set(1, Present(Set(43)))))
    .expect(not(mappingsFollowTheOperation))
}
