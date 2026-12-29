// SPDX-License-Identifier: Apache-2.0
// spec-kind: boundary
// spec-version: 0.2.0
//
// Which address places the routees of a consistent-hashing router in its hash ring (#455).
//
// A local routee has no host and port in its path, so the text that places it in the ring gets the
// address of the system. The provider knows that address only once its transport listens, and a
// router may route before that. The routing logic keeps its ring for the next message, and promises
// that no message is placed by a ring of an address that the provider no longer has. Otherwise this
// system and another one that knows the same routees would choose differently for the same key.
//
// The model has one set of routees and one message at a time. A change of the routees, the key of a
// message and an empty ring are in `consistent_hashing_router_contract.qnt`.
//
// Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f
// impl: actor/src/main/scala/org/apache/pekko/routing/ConsistentHashing.scala:173-184, actor/src/main/scala/org/apache/pekko/routing/ConsistentHashing.scala:201-242, actor/src/main/scala/org/apache/pekko/routing/ConsistentHashing.scala:443-457
// spec: remote/src/test/scala/org/apache/pekko/remote/RemoteConsistentHashingRouterSpec.scala:30-45
// Differences: Until the transport has an address, Pekko routes no message (`NoRoutee`) and builds no
// ring, and it tries again with the next message. Its ring therefore never has another address than
// that of the transport. Here `ActorRefProvider::default_address` always gives an address, and it is
// the local one until then. So a message is routed by a ring of the local address, and that ring has
// to go when the transport listens. From then on both place a routee alike.
module consistent_hashing_address_rules {
  // What the provider gives as the address of its system: the local address before its transport
  // listens, and the one with host and port afterwards.
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/routing/ConsistentHashing.scala:173-183
  type SystemAddress = LocalAddress | TransportAddress

  // fraktor-added: the address of the provider, and whether a ring of another one placed a message.
  type Contract = { address: SystemAddress, misplaced: bool }

  // fraktor-added: a system that starts, with a transport that does not listen yet.
  pure val STARTING: Contract = { address: LocalAddress, misplaced: false }

  // fraktor-added: the transport listens, and the provider gives its address.
  pure def listens(c: Contract): Contract = { ...c, address: TransportAddress }

  // A message goes to the routee that a ring of the address `by` gives.
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/routing/ConsistentHashing.scala:219
  pure def places(c: Contract, by: SystemAddress): Contract =
    { ...c, misplaced: c.misplaced or by != c.address }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/routing/ConsistentHashing.scala:443-457
  pure def contractHolds(c: Contract): bool = not(c.misplaced)
}

module consistent_hashing_address_boundary {
  import consistent_hashing_address_rules.*

  // The ring that the logic keeps for the next message.
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/routing/ConsistentHashing.scala:201-203
  type Ring = NoRing | RingOf(SystemAddress)

  // fraktor-added: the address in the ring that placed the last message.
  type Placement = NotRouted | PlacedBy(SystemAddress)

  // fraktor-added: one record for the logic, its last answer and its promise.
  type State = { ring: Ring, placement: Placement, promise: Contract }

  // fraktor-added: the one state variable.
  var state: State

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/routing/ConsistentHashing.scala:203
  pure val initial: State = { ring: NoRing, placement: NotRouted, promise: STARTING }

  // The kept ring serves again while it has the address of the provider. Otherwise a new one replaces it.
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/routing/ConsistentHashing.scala:211-224
  pure def ringFor(ring: Ring, address: SystemAddress): Ring = match ring {
    | NoRing => RingOf(address)
    | RingOf(kept) => if (kept == address) ring else RingOf(address)
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/routing/ConsistentHashing.scala:226-235
  pure def routedWith(s: State, ring: Ring): State = match ring {
    | NoRing => s
    | RingOf(by) => { ring: ring, placement: PlacedBy(by), promise: places(s.promise, by) }
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/routing/ConsistentHashing.scala:203
  action init: bool = state' = initial

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/routing/ConsistentHashing.scala:205-235
  action route: bool = state' = routedWith(state, ringFor(state.ring, state.promise.address))

  // The transport listens at its address. No message is routed here, so the logic keeps its ring.
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f remote/src/main/scala/org/apache/pekko/remote/RemoteActorRefProvider.scala:278-280
  action transportListens: bool = all {
    state.promise.address == LocalAddress,
    state' = { ...state, promise: listens(state.promise) },
  }

  // fraktor-added: next-state relation of the model.
  action step: bool = any { route, transportListens }

  // fraktor-added: negative control, the ring from before the address of the transport serves for ever.
  action mutantRouteByStaleRing: bool = all {
    state.ring == RingOf(LocalAddress),
    state.promise.address == TransportAddress,
    state' = routedWith(state, state.ring),
  }

  // fraktor-added: the walks that the negative control is in.
  action mutantRouteByStaleRingStep: bool = any { step, mutantRouteByStaleRing }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/routing/ConsistentHashing.scala:219-224
  val keepsTheRingThatRouted: bool = match state.placement {
    | NotRouted => state.ring == NoRing
    | PlacedBy(by) => state.ring == RingOf(by)
  }

  // fraktor-added: the contract and what the model adds to it.
  val invariant: bool = and { contractHolds(state.promise), keepsTheRingThatRouted }

  // fraktor-added: a ring of the local address is replaced once the transport listens, and the new one stays.
  run addressChangeRebuildsTheRingTest = init
    .then(route).expect(state.placement == PlacedBy(LocalAddress) and invariant)
    .then(transportListens).expect(state.ring == RingOf(LocalAddress) and invariant)
    .then(route).expect(state.placement == PlacedBy(TransportAddress) and invariant)
    .then(route).expect(state.ring == RingOf(TransportAddress) and invariant)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f remote/src/test/scala/org/apache/pekko/remote/RemoteConsistentHashingRouterSpec.scala:30-45
  run firstMessageAfterTheStartTest = init
    .then(transportListens).expect(state.ring == NoRing and invariant)
    .then(route).expect(state.placement == PlacedBy(TransportAddress) and invariant)

  // fraktor-added: the negative control places a message by an address that the provider no longer has.
  run mutantRouteByStaleRingTest = init
    .then(route).then(transportListens).then(mutantRouteByStaleRing)
    .expect(state.placement == PlacedBy(LocalAddress) and not(invariant))
}
