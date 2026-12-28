// SPDX-License-Identifier: Apache-2.0
// spec-kind: interface
// spec-version: 0.2.0
//
// How the helpers of the Protobuf serializer write an actor reference as `ActorRefData`, and which actor
// such data leads to, also after the actor has stopped and another one has taken its name.
//
// One name is used by two actors in turn. The system keeps what a path led to, by the text of the path,
// so the path with the uid of an actor and the path without a uid are kept apart.
//
// Left out: the eviction of kept paths and temporary actors, which
// `remote_actor_ref_resolve_cache_contract.qnt` has, and `null`, which has no path.
//
// Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f
// impl: remote/src/main/scala/org/apache/pekko/remote/serialization/ProtobufSerializer.scala:91-105, remote/src/main/scala/org/apache/pekko/remote/RemoteActorRefProvider.scala:573-615, remote/src/main/scala/org/apache/pekko/remote/serialization/ActorRefResolveCache.scala:78-115, actor/src/main/scala/org/apache/pekko/serialization/Serialization.scala:69-92
// spec: remote/src/test/scala/org/apache/pekko/remote/artery/RemoteActorRefProviderSpec.scala:45-74
// Differences: none.
module remote_protobuf_actor_ref_data_contract {
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/actor/dungeon/Children.scala:230-244
  type Reference = Nobody | First | Second | Peer | DeadLetters

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f remote/src/main/protobuf/WireFormats.proto:50-52
  type Data =
    | NoData
    | BarePath
    | PathOfFirst
    | PathOfSecond
    | PathOfPeer
    | PathWithoutAddress
    | TextWithoutPath
    | MissingPath

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f remote/src/main/scala/org/apache/pekko/remote/serialization/ProtobufSerializer.scala:99-105
  type Outcome = Idle | LedTo(Reference) | Refused

  // fraktor-added: the actors, the data, and what the system keeps for each path of the name. `found` is the actor
  // that had the name at the last reading.
  type State = {
    living: Reference,
    hasSecond: bool,
    keptOfBare: Reference,
    keptOfFirst: Reference,
    keptOfSecond: Reference,
    sent: Reference,
    written: Data,
    asked: Data,
    found: Reference,
    outcome: Outcome,
  }

  // fraktor-added: the one state variable.
  var state: State

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f remote/src/test/scala/org/apache/pekko/remote/artery/RemoteActorRefProviderSpec.scala:45-48
  pure val initial: State = {
    living: First,
    hasSecond: false,
    keptOfBare: Nobody,
    keptOfFirst: Nobody,
    keptOfSecond: Nobody,
    sent: Nobody,
    written: NoData,
    asked: NoData,
    found: Nobody,
    outcome: Idle,
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/serialization/Serialization.scala:69-92
  pure def pathOf(reference: Reference): Data =
    match reference {
      | First => PathOfFirst
      | Second => PathOfSecond
      | Peer => PathOfPeer
      | _ => NoData
    }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/actor/dungeon/Children.scala:230-244
  pure def lookedUp(s: State, data: Data): Reference =
    match data {
      | BarePath => s.living
      | PathOfFirst => if (s.living == First) First else Nobody
      | PathOfSecond => if (s.living == Second) Second else Nobody
      | PathOfPeer => Peer
      | _ => DeadLetters
    }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f remote/src/main/scala/org/apache/pekko/remote/serialization/ActorRefResolveCache.scala:92-115
  pure def kept(s: State, data: Data): Reference =
    match data {
      | BarePath => s.keptOfBare
      | PathOfFirst => s.keptOfFirst
      | PathOfSecond => s.keptOfSecond
      | _ => Nobody
    }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f remote/src/main/scala/org/apache/pekko/remote/RemoteActorRefProvider.scala:573-615
  pure def resolved(s: State, data: Data): Reference =
    if (kept(s, data) != Nobody) kept(s, data) else lookedUp(s, data)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f remote/src/main/scala/org/apache/pekko/remote/serialization/ProtobufSerializer.scala:95-97
  pure def serialized(s: State, reference: Reference, data: Data): State =
    { ...s, sent: reference, written: data }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f remote/src/main/scala/org/apache/pekko/remote/serialization/ProtobufSerializer.scala:104-105
  pure def deserialized(s: State, data: Data, target: Reference): State = {
    ...s,
    keptOfBare: if (data == BarePath) target else s.keptOfBare,
    keptOfFirst: if (data == PathOfFirst) target else s.keptOfFirst,
    keptOfSecond: if (data == PathOfSecond) target else s.keptOfSecond,
    asked: data,
    found: s.living,
    outcome: if (data == MissingPath) Refused else LedTo(target),
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f remote/src/test/scala/org/apache/pekko/remote/artery/RemoteActorRefProviderSpec.scala:45-48
  action init: bool = state' = initial

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f remote/src/main/scala/org/apache/pekko/remote/serialization/ProtobufSerializer.scala:95-97
  action serialize(reference: Reference): bool = all {
    reference != Second or state.hasSecond,
    state' = serialized(state, reference, pathOf(reference)),
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f remote/src/main/scala/org/apache/pekko/remote/serialization/ProtobufSerializer.scala:104-105
  action deserialize(data: Data): bool = all {
    data != PathOfSecond or state.hasSecond,
    state' = deserialized(state, data, resolved(state, data)),
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/actor/dungeon/Children.scala:246-262
  action stop: bool = all {
    state.living != Nobody,
    state' = { ...state, living: Nobody },
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/actor/dungeon/Children.scala:159-167
  action start: bool = all {
    state.living == Nobody and not(state.hasSecond),
    state' = { ...state, living: Second, hasSecond: true },
  }

  // fraktor-added: next-state relation of the model.
  action step: bool = any {
    {
      nondet reference = Set(First, Second, Peer).oneOf()
      serialize(reference)
    },
    {
      nondet data = Set(BarePath, PathOfFirst, PathOfSecond, PathOfPeer, TextWithoutPath, MissingPath).oneOf()
      deserialize(data)
    },
    stop,
    start,
  }

  // fraktor-added: negative control, a reading that finds the actor of today although the path is kept.
  action mutantDeserializeBypassesCache(data: Data): bool = all {
    kept(state, data) == First and state.living == Second and data == BarePath,
    state' = { ...deserialized(state, data, First), outcome: LedTo(Second) },
  }

  // fraktor-added: negative control, a cache that forgets an actor when it stops.
  action mutantDeserializeForgetsStopped(data: Data): bool = all {
    kept(state, data) == First and state.living == Nobody,
    state' = { ...deserialized(state, data, First), outcome: LedTo(Nobody) },
  }

  // fraktor-added: negative control, a cache that keeps that a path led to nobody.
  action mutantDeserializeKeepsNobody(data: Data): bool = all {
    state.asked == data and state.outcome == LedTo(Nobody),
    state.living == Second and data == BarePath,
    state' = deserialized(state, data, Nobody),
  }

  // fraktor-added: negative control, a reading that takes the next actor of the name for the one with the uid.
  action mutantDeserializeIgnoresUid(data: Data): bool = all {
    data == PathOfFirst and state.keptOfFirst == Nobody and state.living == Second,
    state' = deserialized(state, data, Second),
  }

  // fraktor-added: negative control, data without the uid of the actor.
  action mutantSerializeDropsUid(reference: Reference): bool = all {
    reference == First,
    state' = serialized(state, reference, BarePath),
  }

  // fraktor-added: negative control, data without the address of the system.
  action mutantSerializeDropsAddress(reference: Reference): bool = all {
    reference == First,
    state' = serialized(state, reference, PathWithoutAddress),
  }

  // fraktor-added: the walks of `mutantDeserializeBypassesCache`.
  action mutantStepDeserializeBypassesCache: bool = {
    nondet data = Set(BarePath).oneOf()
    any { deserialize(data), stop, start, mutantDeserializeBypassesCache(data) }
  }

  // fraktor-added: the walks of `mutantDeserializeForgetsStopped`.
  action mutantStepDeserializeForgetsStopped: bool = {
    nondet data = Set(BarePath, PathOfFirst).oneOf()
    any { deserialize(data), stop, mutantDeserializeForgetsStopped(data) }
  }

  // fraktor-added: the walks of `mutantDeserializeKeepsNobody`.
  action mutantStepDeserializeKeepsNobody: bool = {
    nondet data = Set(BarePath).oneOf()
    any { deserialize(data), stop, start, mutantDeserializeKeepsNobody(data) }
  }

  // fraktor-added: the walks of `mutantDeserializeIgnoresUid`.
  action mutantStepDeserializeIgnoresUid: bool = {
    nondet data = Set(PathOfFirst).oneOf()
    any { deserialize(data), stop, start, mutantDeserializeIgnoresUid(data) }
  }

  // fraktor-added: the walks of `mutantSerializeDropsUid`.
  action mutantStepSerializeDropsUid: bool = {
    nondet reference = Set(First, Peer).oneOf()
    any { serialize(reference), stop, mutantSerializeDropsUid(reference) }
  }

  // fraktor-added: the walks of `mutantSerializeDropsAddress`.
  action mutantStepSerializeDropsAddress: bool = {
    nondet reference = Set(First, Peer).oneOf()
    any { serialize(reference), stop, mutantSerializeDropsAddress(reference) }
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/serialization/Serialization.scala:69-92
  val dataNamesTheActorThatWasSent: bool = state.written == pathOf(state.sent)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f remote/src/main/scala/org/apache/pekko/remote/serialization/ActorRefResolveCache.scala:92-102
  val aReadingLeadsToWhatIsKept: bool = and {
    state.asked == BarePath implies state.outcome == LedTo(state.keptOfBare),
    state.asked == PathOfFirst implies state.outcome == LedTo(state.keptOfFirst),
    state.asked == PathOfSecond implies state.outcome == LedTo(state.keptOfSecond),
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/actor/dungeon/Children.scala:238-243
  val aUidLeadsToNoOtherActor: bool = and {
    state.keptOfFirst == Nobody or state.keptOfFirst == First,
    state.keptOfSecond == Nobody or state.keptOfSecond == Second,
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f remote/src/main/scala/org/apache/pekko/remote/serialization/ActorRefResolveCache.scala:109-111
  val nobodyIsFoundOnlyWithoutAnActor: bool =
    state.asked == BarePath and state.outcome == LedTo(Nobody) implies state.found == Nobody

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f remote/src/main/scala/org/apache/pekko/remote/RemoteActorRefProvider.scala:573-615
  val invariant: bool = and {
    dataNamesTheActorThatWasSent,
    aReadingLeadsToWhatIsKept,
    aUidLeadsToNoOtherActor,
    nobodyIsFoundOnlyWithoutAnActor,
    state.asked == MissingPath iff state.outcome == Refused,
    state.living == First implies not(state.hasSecond),
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f remote/src/main/scala/org/apache/pekko/remote/serialization/ProtobufSerializer.scala:91-105
  run roundTripTest = init
    .then(serialize(First)).expect(state.written == PathOfFirst and invariant)
    .then(deserialize(PathOfFirst)).expect(state.outcome == LedTo(First) and invariant)
    .then(serialize(Peer)).expect(state.written == PathOfPeer and invariant)
    .then(deserialize(PathOfPeer)).expect(state.outcome == LedTo(Peer) and invariant)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f remote/src/test/scala/org/apache/pekko/remote/artery/RemoteActorRefProviderSpec.scala:45-54
  run aKeptPathLeadsToTheFirstActorTest = init
    .then(deserialize(BarePath)).expect(state.outcome == LedTo(First) and invariant)
    .then(stop).then(deserialize(BarePath)).expect(state.outcome == LedTo(First) and invariant)
    .then(start).then(deserialize(BarePath)).expect(state.outcome == LedTo(First) and invariant)
    .then(serialize(Second)).then(deserialize(PathOfSecond))
    .expect(state.outcome == LedTo(Second) and invariant)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f remote/src/test/scala/org/apache/pekko/remote/artery/RemoteActorRefProviderSpec.scala:56-64
  run nobodyIsNotKeptTest = init
    .then(stop).then(deserialize(BarePath)).expect(state.outcome == LedTo(Nobody) and invariant)
    .then(start).then(deserialize(BarePath)).expect(state.outcome == LedTo(Second) and invariant)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/actor/dungeon/Children.scala:238-243
  run aUidLeadsToNoOtherActorTest = init
    .then(serialize(First)).then(stop).then(start)
    .then(deserialize(PathOfFirst)).expect(state.outcome == LedTo(Nobody) and invariant)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f remote/src/main/scala/org/apache/pekko/remote/RemoteActorRefProvider.scala:612-614
  run dataWithoutAnActorPathTest = init
    .then(deserialize(TextWithoutPath)).expect(state.outcome == LedTo(DeadLetters) and invariant)
    .then(deserialize(MissingPath)).expect(state.outcome == Refused and invariant)

  // fraktor-added: the negative control breaks the invariant.
  run mutantDeserializeBypassesCacheTest = init
    .then(deserialize(BarePath)).then(stop).then(start)
    .then(mutantDeserializeBypassesCache(BarePath)).expect(not(invariant))

  // fraktor-added: the negative control breaks the invariant.
  run mutantDeserializeForgetsStoppedTest = init
    .then(deserialize(PathOfFirst)).then(stop)
    .then(mutantDeserializeForgetsStopped(PathOfFirst)).expect(not(invariant))

  // fraktor-added: the negative control breaks the invariant.
  run mutantDeserializeKeepsNobodyTest = init
    .then(stop).then(deserialize(BarePath)).then(start)
    .then(mutantDeserializeKeepsNobody(BarePath)).expect(not(invariant))

  // fraktor-added: the negative control breaks the invariant.
  run mutantDeserializeIgnoresUidTest = init
    .then(stop).then(start).then(mutantDeserializeIgnoresUid(PathOfFirst)).expect(not(invariant))

  // fraktor-added: the negative control breaks the invariant.
  run mutantSerializeDropsUidTest = init.then(mutantSerializeDropsUid(First)).expect(not(invariant))

  // fraktor-added: the negative control breaks the invariant.
  run mutantSerializeDropsAddressTest = init.then(mutantSerializeDropsAddress(First)).expect(not(invariant))
}
