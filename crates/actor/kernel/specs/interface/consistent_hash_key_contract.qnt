// SPDX-License-Identifier: Apache-2.0
// spec-kind: interface
// spec-version: 0.2.0
//
// Which data of a hash key a consistent-hashing router hashes. It takes bytes and a string as they are,
// and the bytes that the serializer writes for any other key. A key that cannot be serialized gives a
// warning and no routee.
//
// Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f
// impl: actor/src/main/scala/org/apache/pekko/routing/ConsistentHashing.scala:205-255
// spec: actor-tests/src/test/scala/org/apache/pekko/routing/ConsistentHashingRouterSpec.scala:83-122
// Differences: none.
//
// Left out: which routee owns a hash, the address of the system, and a message without a key.
module consistent_hash_key_contract {
  // The type of the key. A serializer writes a `BoundKey`, answers a `RefusedKey` with an error and throws
  // for a `ThrowingKey`. No serializer is bound to an `UnboundKey`.
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/routing/ConsistentHashing.scala:231-237
  type Key = BytesKey | StringKey | BoundKey | UnboundKey | RefusedKey | ThrowingKey | NullKey

  // Where the router finds the key.
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/routing/ConsistentHashing.scala:244-246
  type Source = FromMapping | FromMessage | FromEnvelope

  // The routee that gets the message, named by what was hashed to find it.
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/routing/ConsistentHashing.scala:231-241
  type Answer = NotAsked | NoRoutee | OwnerOfBytes | OwnerOfString | OwnerOfWireBytes

  // The answer to the last message, and how many warnings about its key the router logged.
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/routing/ConsistentHashing.scala:238-242
  type Seen = { answer: Answer, warned: int }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/routing/ConsistentHashing.scala:205-206
  type State = { hasRoutees: bool, seen: Seen }

  // fraktor-added: the one state variable.
  var state: State

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/routing/ConsistentHashing.scala:231-242
  pure def answerTo(key: Key): Answer = match key {
    | BytesKey => OwnerOfBytes
    | StringKey => OwnerOfString
    | BoundKey => OwnerOfWireBytes
    | UnboundKey => NoRoutee
    | RefusedKey => NoRoutee
    | ThrowingKey => NoRoutee
    | NullKey => NoRoutee
  }

  // Without routees the router does not look at the key.
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/routing/ConsistentHashing.scala:205-207
  pure def seenFor(hasRoutees: bool, key: Key): Seen =
    if (not(hasRoutees)) { answer: NoRoutee, warned: 0 }
    else { answer: answerTo(key), warned: if (answerTo(key) == NoRoutee) 1 else 0 }

  // fraktor-added: the start of a named run.
  action initWith(hasRoutees: bool): bool =
    state' = { hasRoutees: hasRoutees, seen: { answer: NotAsked, warned: 0 } }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/routing/ConsistentHashing.scala:205-206
  action init: bool = {
    nondet hasRoutees = Set(true, false).oneOf()
    initWith(hasRoutees)
  }

  // A message arrives with `key`, which the router finds in `source`.
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/routing/ConsistentHashing.scala:205-255
  action route(source: Source, key: Key): bool = all {
    Set(FromMapping, FromMessage, FromEnvelope).contains(source),
    state' = { ...state, seen: seenFor(state.hasRoutees, key) },
  }

  // fraktor-added: next-state relation of the model.
  action step: bool = {
    nondet source = Set(FromMapping, FromMessage, FromEnvelope).oneOf()
    nondet key = Set(BytesKey, StringKey, BoundKey, UnboundKey, RefusedKey, ThrowingKey, NullKey).oneOf()
    any { route(source, key) }
  }

  // fraktor-added: what a negative control claims for a message with one of `chosen`.
  action mutantClaims(hasRoutees: bool, chosen: Set[Key], key: Key, seen: Seen): bool = all {
    state.hasRoutees == hasRoutees,
    chosen.contains(key),
    state' = { ...state, seen: seen },
  }

  // fraktor-added: negative control, a key that is hashed by its text although it has a serializer.
  action mutantHashesTheText(key: Key): bool =
    mutantClaims(true, Set(BoundKey), key, { answer: OwnerOfString, warned: 0 })

  // fraktor-added: next-state relation with `mutantHashesTheText`.
  action mutantHashesTheTextStep: bool = {
    nondet wrong = Set(BoundKey).oneOf()
    any { step, mutantHashesTheText(wrong) }
  }

  // fraktor-added: negative control, a failed serialization that nobody hears of.
  action mutantFailsSilently(key: Key): bool =
    mutantClaims(true, Set(UnboundKey, RefusedKey, ThrowingKey, NullKey), key, { answer: NoRoutee, warned: 0 })

  // fraktor-added: next-state relation with `mutantFailsSilently`.
  action mutantFailsSilentlyStep: bool = {
    nondet wrong = Set(UnboundKey, RefusedKey, ThrowingKey, NullKey).oneOf()
    any { step, mutantFailsSilently(wrong) }
  }

  // fraktor-added: negative control, a failed serialization whose message goes to a routee all the same.
  action mutantRoutesAFailedKey(key: Key): bool =
    mutantClaims(true, Set(UnboundKey, RefusedKey, ThrowingKey, NullKey), key, { answer: OwnerOfWireBytes, warned: 1 })

  // fraktor-added: next-state relation with `mutantRoutesAFailedKey`.
  action mutantRoutesAFailedKeyStep: bool = {
    nondet wrong = Set(UnboundKey, RefusedKey, ThrowingKey, NullKey).oneOf()
    any { step, mutantRoutesAFailedKey(wrong) }
  }

  // fraktor-added: negative control, a router that serializes the key before it looks for routees.
  action mutantWarnsWithoutRoutees(key: Key): bool =
    mutantClaims(false, Set(UnboundKey, RefusedKey, ThrowingKey, NullKey), key, { answer: NoRoutee, warned: 1 })

  // fraktor-added: next-state relation with `mutantWarnsWithoutRoutees`.
  action mutantWarnsWithoutRouteesStep: bool = {
    nondet wrong = Set(UnboundKey, RefusedKey, ThrowingKey, NullKey).oneOf()
    any { step, mutantWarnsWithoutRoutees(wrong) }
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/routing/ConsistentHashing.scala:238-242
  val aWarningMeansNoRoutee: bool = state.seen.warned > 0 implies state.seen.answer == NoRoutee

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/routing/ConsistentHashing.scala:229-242
  val noRouteeIsExplained: bool =
    (state.hasRoutees and state.seen.answer == NoRoutee) implies state.seen.warned == 1

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/routing/ConsistentHashing.scala:205-206
  val nobodyWithoutRoutees: bool =
    not(state.hasRoutees) implies (state.seen.warned == 0 and Set(NotAsked, NoRoutee).contains(state.seen.answer))

  // fraktor-added: entry point for bounded verification.
  val invariant: bool = and { aWarningMeansNoRoutee, noRouteeIsExplained, nobodyWithoutRoutees }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor-tests/src/test/scala/org/apache/pekko/routing/ConsistentHashingRouterSpec.scala:83-99
  run theMessageAndTheEnvelopeAgreeTest = initWith(true)
    .then(route(FromMessage, StringKey)).expect(state.seen == { answer: OwnerOfString, warned: 0 } and invariant)
    .then(route(FromEnvelope, StringKey)).expect(state.seen == { answer: OwnerOfString, warned: 0 } and invariant)
    .then(route(FromMessage, BoundKey)).expect(state.seen == { answer: OwnerOfWireBytes, warned: 0 } and invariant)
    .then(route(FromEnvelope, BoundKey)).expect(state.seen == { answer: OwnerOfWireBytes, warned: 0 } and invariant)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor-tests/src/test/scala/org/apache/pekko/routing/ConsistentHashingRouterSpec.scala:101-121
  run theMappingAndTheEnvelopeAgreeTest = initWith(true)
    .then(route(FromMapping, BoundKey)).expect(state.seen == { answer: OwnerOfWireBytes, warned: 0 } and invariant)
    .then(route(FromEnvelope, BoundKey)).expect(state.seen == { answer: OwnerOfWireBytes, warned: 0 } and invariant)
    .then(route(FromMapping, BytesKey)).expect(state.seen == { answer: OwnerOfBytes, warned: 0 } and invariant)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/routing/ConsistentHashing.scala:234-242
  run aFailedSerializationWarnsTest = initWith(true)
    .then(route(FromEnvelope, UnboundKey)).expect(state.seen == { answer: NoRoutee, warned: 1 } and invariant)
    .then(route(FromMessage, RefusedKey)).expect(state.seen == { answer: NoRoutee, warned: 1 } and invariant)
    .then(route(FromMapping, ThrowingKey)).expect(state.seen == { answer: NoRoutee, warned: 1 } and invariant)
    .then(route(FromEnvelope, NullKey)).expect(state.seen == { answer: NoRoutee, warned: 1 } and invariant)
    .then(route(FromEnvelope, BoundKey)).expect(state.seen == { answer: OwnerOfWireBytes, warned: 0 } and invariant)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/routing/ConsistentHashing.scala:205-206
  run withoutRouteesNothingIsSerializedTest = initWith(false)
    .then(route(FromEnvelope, ThrowingKey)).expect(state.seen == { answer: NoRoutee, warned: 0 } and invariant)
    .then(route(FromMessage, BoundKey)).expect(state.seen == { answer: NoRoutee, warned: 0 } and invariant)

  // fraktor-added: each negative control ends elsewhere than the rule that it breaks.
  run mutantsPartFromTheRulesTest = initWith(true)
    .then(mutantHashesTheText(BoundKey)).expect(state.seen != seenFor(true, BoundKey))
    .then(mutantFailsSilently(RefusedKey)).expect(not(noRouteeIsExplained))
    .then(mutantRoutesAFailedKey(ThrowingKey)).expect(not(aWarningMeansNoRoutee))
    .then(initWith(false))
    .then(mutantWarnsWithoutRoutees(UnboundKey)).expect(not(nobodyWithoutRoutees))
}
