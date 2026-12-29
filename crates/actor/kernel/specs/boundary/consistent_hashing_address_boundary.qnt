// SPDX-License-Identifier: Apache-2.0
// spec-kind: boundary
// spec-version: 0.2.0
//
// Which address places the routees of a consistent-hashing router in its hash ring (#455).
//
// A local routee has no host and port in its path, so the text that places it in the ring gets the
// address of the system. A remote provider has that address only once its transport listens, and a
// router may be asked before that. The routing logic promises two things:
//
// - While the provider has no address, no message gets a routee, and the next message tries again.
// - Once it has one, each message is placed by a ring of the address that the provider has then.
//
// Otherwise a key would change its routee when the transport starts, and this system and another one
// that knows the same routees would choose differently for the same key.
//
// The model has one set of routees and one message at a time. A change of the routees, the key of a
// message and an empty ring are in `consistent_hashing_router_contract.qnt`. The model also leaves out the
// warning that Pekko logs for a message without a routee (`ConsistentHashing.scala:240`). The routing
// logic here logs no warning, also not for a message without a key.
//
// Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f
// impl: actor/src/main/scala/org/apache/pekko/routing/ConsistentHashing.scala:173-183, actor/src/main/scala/org/apache/pekko/routing/ConsistentHashing.scala:201-242, actor/src/main/scala/org/apache/pekko/routing/ConsistentHashing.scala:443-457, remote/src/main/scala/org/apache/pekko/remote/RemoteActorRefProvider.scala:664, remote/src/main/scala/org/apache/pekko/remote/artery/ArteryTransport.scala:328
// spec: remote/src/test/scala/org/apache/pekko/remote/RemoteConsistentHashingRouterSpec.scala:30-45
// Differences: Pekko's logic reads the address once (`lazy val`), and no transport of Pekko changes the
// address that it has. Here the logic compares the address for each message, so a transport that moves
// to another address gets a new ring. With a transport that keeps its address both behave alike.
module consistent_hashing_address_rules {
  // `LocalAddress` has no host and port. No ring may have it, and only a negative control uses it.
  // The other two are addresses of the transport.
  // fraktor-added: the addresses that can place a routee.
  type Address = LocalAddress | FirstAddress | SecondAddress

  // What the provider gives as the address of its system: nothing until its transport has one.
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f remote/src/main/scala/org/apache/pekko/remote/artery/ArteryTransport.scala:328
  type SystemAddress = Unavailable | Available(Address)

  // What a message gets from the logic: no routee, or the one that a ring of this address gives.
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/routing/ConsistentHashing.scala:226-242
  type Answer = NoRoutee | PlacedBy(Address)

  // fraktor-added: the address of the provider, and whether a message got a wrong answer.
  type Contract = { address: SystemAddress, isBroken: bool }

  // fraktor-added: a system that starts, with a transport that does not listen yet.
  pure val STARTING: Contract = { address: Unavailable, isBroken: false }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f remote/src/main/scala/org/apache/pekko/remote/artery/ArteryTransport.scala:420-423
  pure def listensAt(c: Contract, address: Address): Contract = { ...c, address: Available(address) }

  // The answer that a message has to get now.
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/routing/ConsistentHashing.scala:173-183
  pure def due(address: SystemAddress): Answer = match address {
    | Unavailable => NoRoutee
    | Available(own) => PlacedBy(own)
  }

  // fraktor-added: a message gets `answer`.
  pure def answers(c: Contract, answer: Answer): Contract =
    { ...c, isBroken: c.isBroken or answer != due(c.address) }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/routing/ConsistentHashing.scala:443-457
  pure def contractHolds(c: Contract): bool = not(c.isBroken)
}

module consistent_hashing_address_boundary {
  import consistent_hashing_address_rules.*

  // The ring that the logic keeps for the next message.
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/routing/ConsistentHashing.scala:201-203
  type Ring = NoRing | RingOf(Address)

  // fraktor-added: what the last message got.
  type Placement = NotAsked | Answered(Answer)

  // fraktor-added: one record for the logic, its last answer and its promise.
  type State = { ring: Ring, placement: Placement, promise: Contract }

  // fraktor-added: the one state variable.
  var state: State

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/routing/ConsistentHashing.scala:203
  pure val initial: State = { ring: NoRing, placement: NotAsked, promise: STARTING }

  // The kept ring serves again while it has the address of the provider. Otherwise a new one replaces it.
  // Without an address no ring is built.
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/routing/ConsistentHashing.scala:211-224
  pure def ringFor(ring: Ring, address: SystemAddress): Ring = match address {
    | Unavailable => NoRing
    | Available(own) => if (ring == RingOf(own)) ring else RingOf(own)
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/routing/ConsistentHashing.scala:226-242
  pure def answeredWith(s: State, ring: Ring): State = {
    val answer = match ring {
      | NoRing => NoRoutee
      | RingOf(by) => PlacedBy(by)
    }
    { ring: ring, placement: Answered(answer), promise: answers(s.promise, answer) }
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/routing/ConsistentHashing.scala:203
  action init: bool = state' = initial

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/routing/ConsistentHashing.scala:205-242
  action route: bool = state' = answeredWith(state, ringFor(state.ring, state.promise.address))

  // The transport listens, and the provider has its address from then on.
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f remote/src/main/scala/org/apache/pekko/remote/artery/ArteryTransport.scala:420-423
  action transportListens: bool = all {
    state.promise.address == Unavailable,
    state' = { ...state, promise: listensAt(state.promise, FirstAddress) },
  }

  // fraktor-added: the transport moves to another address. The logic keeps its ring until the next message.
  action transportMoves: bool = all {
    state.promise.address == Available(FirstAddress),
    state' = { ...state, promise: listensAt(state.promise, SecondAddress) },
  }

  // fraktor-added: next-state relation of the model.
  action step: bool = any { route, transportListens, transportMoves }

  // fraktor-added: negative control, the ring of the address before serves for ever.
  action mutantRouteByStaleRing: bool = all {
    state.ring == RingOf(FirstAddress),
    state.promise.address == Available(SecondAddress),
    state' = answeredWith(state, state.ring),
  }

  // fraktor-added: negative control, a ring of the local address serves until the transport listens.
  action mutantRouteBeforeTransport: bool = all {
    state.promise.address == Unavailable,
    state' = answeredWith(state, RingOf(LocalAddress)),
  }

  // fraktor-added: the walks that the stale ring is in.
  action mutantRouteByStaleRingStep: bool = any { step, mutantRouteByStaleRing }

  // fraktor-added: the walks that the early ring is in.
  action mutantRouteBeforeTransportStep: bool = any { step, mutantRouteBeforeTransport }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/routing/ConsistentHashing.scala:219-224
  val keepsTheRingThatRouted: bool = match state.placement {
    | NotAsked => state.ring == NoRing
    | Answered(answer) => match answer {
        | NoRoutee => state.ring == NoRing
        | PlacedBy(by) => state.ring == RingOf(by)
      }
  }

  // fraktor-added: the contract and what the model adds to it.
  val invariant: bool = and { contractHolds(state.promise), keepsTheRingThatRouted }

  // No message is routed before the transport has an address, and the next one after that is.
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/routing/ConsistentHashing.scala:173-183
  run unroutedUntilTheTransportListensTest = init
    .then(route).expect(state.placement == Answered(NoRoutee) and state.ring == NoRing and invariant)
    .then(route).expect(state.placement == Answered(NoRoutee) and invariant)
    .then(transportListens).expect(state.ring == NoRing and invariant)
    .then(route).expect(state.placement == Answered(PlacedBy(FirstAddress)) and invariant)
    .then(route).expect(state.ring == RingOf(FirstAddress) and invariant)

  // fraktor-added: the ring of the first address is replaced once the transport has moved.
  run addressChangeRebuildsTheRingTest = init
    .then(transportListens).then(route)
    .then(transportMoves).expect(state.ring == RingOf(FirstAddress) and invariant)
    .then(route).expect(state.placement == Answered(PlacedBy(SecondAddress)) and invariant)

  // fraktor-added: the negative control places a message by an address that the provider no longer has.
  run mutantRouteByStaleRingTest = init
    .then(transportListens).then(route).then(transportMoves).then(mutantRouteByStaleRing)
    .expect(state.placement == Answered(PlacedBy(FirstAddress)) and not(invariant))

  // fraktor-added: the negative control places a message although the provider has no address.
  run mutantRouteBeforeTransportTest = init
    .then(mutantRouteBeforeTransport)
    .expect(state.placement == Answered(PlacedBy(LocalAddress)) and not(invariant))
}
