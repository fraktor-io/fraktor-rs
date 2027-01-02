// SPDX-License-Identifier: Apache-2.0
// spec-kind: interface
// spec-version: 0.2.0
//
// One pooled frame is either discarded or delivered to the two-lane inbound stream.
// A frame for an actor that a peer deploys waits until the actor exists or the retries are used up.
// What a serializer throws costs its own message and is logged with its class. Only a system message stops the stage.
// Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f
// impl: remote/src/main/scala/org/apache/pekko/remote/artery/Codecs.scala:126-217, remote/src/main/scala/org/apache/pekko/remote/artery/Codecs.scala:393-396, remote/src/main/scala/org/apache/pekko/remote/artery/Codecs.scala:420-627, remote/src/main/scala/org/apache/pekko/remote/artery/Codecs.scala:671-857, remote/src/main/scala/org/apache/pekko/remote/artery/ArteryTransport.scala:484-497, remote/src/main/scala/org/apache/pekko/remote/artery/Association.scala:965-1075
// spec: remote/src/test/scala/org/apache/pekko/remote/artery/SerializationErrorSpec.scala:47-80, remote/src/test/scala/org/apache/pekko/remote/artery/DuplicateHandshakeSpec.scala:76-115, remote/src/test/scala/org/apache/pekko/remote/artery/DuplicateFlushSpec.scala:75-90
// Differences: none.
module artery_codec_lanes_contract {
  // fraktor-added: smallest parallel configuration.
  pure val LANES = 2

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f remote/src/main/scala/org/apache/pekko/remote/artery/ArteryTransport.scala:1039-1042
  // Destination 2 and origin 4 give 23 * (23 + 2) + 4, positive before remainder.
  pure val DESTINATION = (23 * (23 + 2) + 4) % LANES

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f remote/src/main/scala/org/apache/pekko/remote/artery/Codecs.scala:396
  // How many failed retries are followed by another one.
  pure val ATTEMPTS = 20

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f remote/src/main/scala/org/apache/pekko/remote/artery/Codecs.scala:764-777
  type Message = InitialHandshake | KnownHandshake | Flush | OrderedPair | BadPayload | BadHeader | EncodeError | Cancel | Deployed
    | EncodePanic | DecodePanic | SystemError | SystemPanic

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f remote/src/test/scala/org/apache/pekko/remote/artery/SerializationErrorSpec.scala:57
  // The class of the exception that the serializer threw, which the log event of a lost message carries.
  // A serializer of fraktor returns the first one, and panics with the second one.
  type Cause = NoCause | NotSerializable | IllegalState

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f remote/src/main/scala/org/apache/pekko/remote/artery/Codecs.scala:549-555
  type Phase = Idle | Encoded | Waiting | Finished

  // fraktor-added: observe one transaction, including both successive deliveries for a fixed key.
  // `created` and `banned` are about the one actor that the peer deploys, and outlive a transaction.
  // `reached` says that the message got the reference of that actor.
  // `cause` is what the log says of the message, and `stopped` that the encoder failed with it.
  type State = { phase: Phase, message: Message, held: int, lanes: List[int], sequence: List[int],
                 attempts: int, created: bool, banned: bool, reached: bool,
                 cause: Cause, stopped: bool }

  // fraktor-added: stream observations.
  var state: State

  // fraktor-added: empty pipeline.
  pure val initial: State = { phase: Idle, message: Flush, held: 0, lanes: [], sequence: [],
                                attempts: 0, created: false, banned: false, reached: false,
                                cause: NoCause, stopped: false }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f remote/src/main/scala/org/apache/pekko/remote/artery/Codecs.scala:762-777
  pure def deliveries(m: Message): List[int] =
    if (m == InitialHandshake or m == Flush) [0, 1]
    else if (m == KnownHandshake) [0]
    else if (m == OrderedPair) [DESTINATION, DESTINATION]
    else if (m == Deployed) [DESTINATION]
    else []

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f remote/src/main/scala/org/apache/pekko/remote/artery/Codecs.scala:175-210
  pure def isSystem(m: Message): bool = m == SystemError or m == SystemPanic

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f remote/src/main/scala/org/apache/pekko/remote/artery/Codecs.scala:175-210
  // The messages that get no frame.
  pure def isUnencodable(m: Message): bool = m == EncodeError or m == EncodePanic or isSystem(m)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f remote/src/main/scala/org/apache/pekko/remote/artery/Codecs.scala:693-705
  // Both catch blocks log the exception itself.
  pure def thrown(m: Message): Cause =
    if (m == EncodeError or m == BadPayload or m == SystemError) NotSerializable
    else if (m == EncodePanic or m == DecodePanic or m == SystemPanic) IllegalState
    else NoCause

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f remote/src/main/scala/org/apache/pekko/remote/artery/Codecs.scala:126-217
  // An ordinary message that fails is logged, and the next one is pulled. A system message rethrows.
  pure def encoded(s: State, m: Message): State =
    { ...initial, created: s.created, banned: s.banned, message: m, phase: if (isUnencodable(m)) Finished else Encoded,
      held: if (isUnencodable(m)) 0 else 1, cause: if (isUnencodable(m)) thrown(m) else NoCause,
      stopped: isSystem(m) }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f remote/src/main/scala/org/apache/pekko/remote/artery/Codecs.scala:671-710
  pure def delivered(s: State): State =
    { ...s, phase: Finished, held: 0, lanes: deliveries(s.message),
      sequence: if (s.message == OrderedPair) [1, 2] else if (s.message == Deployed) [1] else [],
      reached: s.message == Deployed and s.created, cause: thrown(s.message) }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f remote/src/main/scala/org/apache/pekko/remote/artery/Codecs.scala:524-560
  pure def decoded(s: State): State =
    if (s.message == Deployed and not(s.created) and not(s.banned)) { ...s, phase: Waiting, attempts: ATTEMPTS }
    else delivered(s)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f remote/src/main/scala/org/apache/pekko/remote/artery/Codecs.scala:605-627
  pure def retried(s: State): State =
    if (s.created) delivered(s)
    else if (s.attempts > 0) { ...s, attempts: s.attempts - 1 }
    else { ...delivered(s), banned: true }

  // fraktor-added: start with a full pool.
  action init: bool = state' = initial

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f remote/src/main/scala/org/apache/pekko/remote/artery/Codecs.scala:126-217
  action encode: bool = {
    nondet m = Set(InitialHandshake, KnownHandshake, Flush, OrderedPair, BadPayload, BadHeader, EncodeError, Cancel, Deployed,
      EncodePanic, DecodePanic, SystemError, SystemPanic).oneOf()
    all { state.phase == Idle or state.phase == Finished, not(state.stopped), state' = encoded(state, m) }
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f remote/src/main/scala/org/apache/pekko/remote/artery/Codecs.scala:671-710
  action consume: bool = all { state.phase == Encoded, state' = decoded(state) }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f remote/src/main/scala/org/apache/pekko/remote/artery/Codecs.scala:605-627
  action retry: bool = all { state.phase == Waiting, state' = retried(state) }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f remote/src/main/scala/org/apache/pekko/remote/RemoteDaemon.scala:239-272
  // The daemon creates the actor, before or after the decoder gave it up.
  action create: bool = all {
    not(state.created),
    state.phase == Waiting or state.banned,
    state' = { ...state, created: true }
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f remote/src/main/scala/org/apache/pekko/remote/artery/Association.scala:965-1075
  // The association runs a new stream in the place of the one that failed.
  action restart: bool = all { state.stopped, state' = initial }

  // fraktor-added: the message for the deployed actor alone, for the walk that uses up the retries.
  action encodeDeployed: bool = all { state.phase == Idle, state' = encoded(state, Deployed) }

  // fraktor-added: next stream operation.
  action step: bool = any { encode, consume, retry, create, restart }

  // fraktor-added: the actor is not created before the decoder gives it up.
  action absentStep: bool = any {
    encodeDeployed,
    consume,
    retry,
    all { state.banned, encode },
    all { state.banned, create },
    restart,
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f remote/src/main/scala/org/apache/pekko/remote/artery/Codecs.scala:831-843
  val fanout = state.phase == Finished and (state.message == InitialHandshake or state.message == Flush)
    implies state.lanes == [0, 1]

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f remote/src/main/scala/org/apache/pekko/remote/artery/ArteryTransport.scala:484-497
  val ordered = state.phase == Finished and state.message == OrderedPair implies
    (state.lanes == [1, 1] and state.sequence == [1, 2])

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f remote/src/main/scala/org/apache/pekko/remote/artery/Codecs.scala:706-710
  val balance = state.held == (if (state.phase == Encoded or state.phase == Waiting) 1 else 0)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f remote/src/test/scala/org/apache/pekko/remote/artery/DuplicateHandshakeSpec.scala:95-115
  val knownHandshake = state.phase == Finished and state.message == KnownHandshake implies state.lanes == [0]

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f remote/src/main/scala/org/apache/pekko/remote/artery/Codecs.scala:693-710
  val noDelivery = (Set(BadHeader, BadPayload, DecodePanic, Cancel).contains(state.message) or isUnencodable(state.message)) implies
    (state.lanes == [] and state.sequence == [])

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f remote/src/main/scala/org/apache/pekko/remote/artery/Codecs.scala:605-627
  val bounded = (state.phase == Waiting implies (state.message == Deployed and 0 <= state.attempts
    and state.attempts <= ATTEMPTS and state.lanes == []))

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f remote/src/main/scala/org/apache/pekko/remote/artery/Codecs.scala:605-627
  val answered = state.phase == Finished and state.message == Deployed implies
    (state.lanes == [DESTINATION] and (state.reached or state.banned))

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f remote/src/test/scala/org/apache/pekko/remote/artery/SerializationErrorSpec.scala:47-80
  // A lost message has the class of its exception in the log, and no other message has one.
  val reported = (state.cause == NotSerializable iff
      (state.phase == Finished and Set(EncodeError, BadPayload, SystemError).contains(state.message)))
    and (state.cause == IllegalState iff
      (state.phase == Finished and Set(EncodePanic, DecodePanic, SystemPanic).contains(state.message)))

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f remote/src/main/scala/org/apache/pekko/remote/artery/Codecs.scala:179-184
  val onlySystemStops = state.stopped iff Set(SystemError, SystemPanic).contains(state.message)

  // fraktor-added: all observations after every step.
  val invariant: bool = fanout and ordered and balance and knownHandshake and noDelivery and bounded and answered
    and reported and onlySystemStops

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f remote/src/test/scala/org/apache/pekko/remote/artery/DuplicateHandshakeSpec.scala:95-115
  run handshakeTest = init
    .then(state' = encoded(state, InitialHandshake)).then(consume)
    .then(all { assert(state.lanes == [0, 1] and balance), state' = encoded(state, KnownHandshake) })
    .then(consume).then(all { assert(state.lanes == [0] and balance), state' = state })

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f remote/src/test/scala/org/apache/pekko/remote/artery/DuplicateFlushSpec.scala:75-90
  run flushTest = init
    .then(state' = encoded(state, Flush)).then(consume)
    .then(all { assert(state.lanes == [0, 1] and balance), state' = encoded(state, OrderedPair) })
    .then(consume).then(all { assert(ordered and balance), state' = state })

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f remote/src/main/scala/org/apache/pekko/remote/artery/Codecs.scala:693-710
  run releaseTest = init
    .then(state' = encoded(state, BadPayload)).then(consume)
    .then(all { assert(noDelivery and state.held == 0), state' = encoded(state, Cancel) })
    .then(consume).then(all { assert(noDelivery and state.held == 0), state' = state })

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f remote/src/main/scala/org/apache/pekko/remote/artery/Codecs.scala:605-611
  run createdWhileWaitingTest = init
    .then(encodeDeployed).then(consume).then(retry)
    .then(all { assert(state.phase == Waiting and state.attempts == 19), create })
    .then(retry).then(all { assert(state.reached and not(state.banned) and balance), state' = state })

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f remote/src/main/scala/org/apache/pekko/remote/artery/Codecs.scala:612-627
  run givenUpTest = init
    .then(encodeDeployed).then(consume).then(20.reps(_ => retry))
    .then(all { assert(state.phase == Waiting and state.attempts == 0), retry })
    .then(all { assert(state.banned and not(state.reached)), state' = encoded(state, Deployed) })
    .then(consume)
    .then(all { assert(state.phase == Finished and not(state.reached) and balance), state' = state })

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f remote/src/test/scala/org/apache/pekko/remote/artery/SerializationErrorSpec.scala:47-80
  run serializationErrorTest = init
    .then(state' = encoded(state, EncodePanic))
    .then(all { assert(state.cause == IllegalState and not(state.stopped) and balance), state' = encoded(state, DecodePanic) })
    .then(consume)
    .then(all { assert(state.cause == IllegalState and noDelivery and balance), state' = encoded(state, OrderedPair) })
    .then(consume).then(all { assert(ordered and state.cause == NoCause), state' = state })

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f remote/src/main/scala/org/apache/pekko/remote/artery/Codecs.scala:179-184
  run systemErrorTest = init
    .then(state' = encoded(state, SystemError))
    .then(all { assert(state.stopped and state.cause == NotSerializable), restart })
    .then(all { assert(not(state.stopped)), state' = state })
}
