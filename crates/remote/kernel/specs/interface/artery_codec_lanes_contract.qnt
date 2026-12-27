// SPDX-License-Identifier: Apache-2.0
// spec-kind: interface
// spec-version: 0.2.0
//
// One pooled frame is either discarded or delivered to the two-lane inbound stream.
// Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f
// impl: remote/src/main/scala/org/apache/pekko/remote/artery/Codecs.scala:126-217, remote/src/main/scala/org/apache/pekko/remote/artery/Codecs.scala:420-564, remote/src/main/scala/org/apache/pekko/remote/artery/Codecs.scala:671-857, remote/src/main/scala/org/apache/pekko/remote/artery/ArteryTransport.scala:484-497
// spec: remote/src/test/scala/org/apache/pekko/remote/artery/DuplicateHandshakeSpec.scala:76-115, remote/src/test/scala/org/apache/pekko/remote/artery/DuplicateFlushSpec.scala:75-90
// Differences: none.
module artery_codec_lanes_contract {
  // fraktor-added: smallest parallel configuration.
  pure val LANES = 2

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f remote/src/main/scala/org/apache/pekko/remote/artery/ArteryTransport.scala:1039-1042
  // Destination 2 and origin 4 give 23 * (23 + 2) + 4, positive before remainder.
  pure val DESTINATION = (23 * (23 + 2) + 4) % LANES

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f remote/src/main/scala/org/apache/pekko/remote/artery/Codecs.scala:764-777
  type Message = InitialHandshake | KnownHandshake | Flush | OrderedPair | BadPayload | BadHeader | EncodeError | Cancel

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f remote/src/main/scala/org/apache/pekko/remote/artery/Codecs.scala:126-177
  type Phase = Idle | Encoded | Finished

  // fraktor-added: observe one transaction, including both successive deliveries for a fixed key.
  type State = { phase: Phase, message: Message, held: int, lanes: List[int], sequence: List[int] }

  // fraktor-added: stream observations.
  var state: State

  // fraktor-added: empty pipeline.
  pure val initial: State = { phase: Idle, message: Flush, held: 0, lanes: [], sequence: [] }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f remote/src/main/scala/org/apache/pekko/remote/artery/Codecs.scala:762-777
  pure def deliveries(m: Message): List[int] =
    if (m == InitialHandshake or m == Flush) [0, 1]
    else if (m == KnownHandshake) [0]
    else if (m == OrderedPair) [DESTINATION, DESTINATION]
    else []

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f remote/src/main/scala/org/apache/pekko/remote/artery/Codecs.scala:126-217
  pure def encoded(m: Message): State =
    { ...initial, message: m, phase: if (m == EncodeError) Finished else Encoded,
      held: if (m == EncodeError) 0 else 1 }

  // fraktor-added: start with a full pool.
  action init: bool = state' = initial

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f remote/src/main/scala/org/apache/pekko/remote/artery/Codecs.scala:126-217
  action encode: bool = {
    nondet m = Set(InitialHandshake, KnownHandshake, Flush, OrderedPair, BadPayload, BadHeader, EncodeError, Cancel).oneOf()
    all { state.phase != Encoded, state' = encoded(m) }
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f remote/src/main/scala/org/apache/pekko/remote/artery/Codecs.scala:671-710
  action consume: bool = all {
    state.phase == Encoded,
    state' = { ...state, phase: Finished, held: state.held - 1, lanes: deliveries(state.message),
               sequence: if (state.message == OrderedPair) [1, 2] else [] }
  }

  // fraktor-added: next stream operation.
  action step: bool = any { encode, consume }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f remote/src/main/scala/org/apache/pekko/remote/artery/Codecs.scala:831-843
  val fanout = state.phase == Finished and (state.message == InitialHandshake or state.message == Flush)
    implies state.lanes == [0, 1]

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f remote/src/main/scala/org/apache/pekko/remote/artery/ArteryTransport.scala:484-497
  val ordered = state.phase == Finished and state.message == OrderedPair implies
    (state.lanes == [1, 1] and state.sequence == [1, 2])

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f remote/src/main/scala/org/apache/pekko/remote/artery/Codecs.scala:706-710
  val balance = state.held == (if (state.phase == Encoded) 1 else 0)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f remote/src/test/scala/org/apache/pekko/remote/artery/DuplicateHandshakeSpec.scala:95-115
  val knownHandshake = state.phase == Finished and state.message == KnownHandshake implies state.lanes == [0]

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f remote/src/main/scala/org/apache/pekko/remote/artery/Codecs.scala:693-710
  val noDelivery = Set(BadHeader, BadPayload, EncodeError, Cancel).contains(state.message) implies
    (state.lanes == [] and state.sequence == [])

  // fraktor-added: all observations after every step.
  val invariant: bool = fanout and ordered and balance and knownHandshake and noDelivery

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f remote/src/test/scala/org/apache/pekko/remote/artery/DuplicateHandshakeSpec.scala:95-115
  run handshakeTest = init
    .then(state' = encoded(InitialHandshake)).then(consume)
    .then(all { assert(state.lanes == [0, 1] and balance), state' = encoded(KnownHandshake) })
    .then(consume).then(all { assert(state.lanes == [0] and balance), state' = state })

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f remote/src/test/scala/org/apache/pekko/remote/artery/DuplicateFlushSpec.scala:75-90
  run flushTest = init
    .then(state' = encoded(Flush)).then(consume)
    .then(all { assert(state.lanes == [0, 1] and balance), state' = encoded(OrderedPair) })
    .then(consume).then(all { assert(ordered and balance), state' = state })

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f remote/src/main/scala/org/apache/pekko/remote/artery/Codecs.scala:693-710
  run releaseTest = init
    .then(state' = encoded(BadPayload)).then(consume)
    .then(all { assert(noDelivery and state.held == 0), state' = encoded(Cancel) })
    .then(consume).then(all { assert(noDelivery and state.held == 0), state' = state })
}
