// SPDX-License-Identifier: Apache-2.0
// spec-kind: interface
// spec-version: 0.2.0
//
// What the encoder does with each message that its serializer or its frame refuses.
// Only a system message ends the stream. An oversized message is published as dropped.
// Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f
// impl: remote/src/main/scala/org/apache/pekko/remote/artery/Codecs.scala:126-217, remote/src/main/scala/org/apache/pekko/remote/MessageSerializer.scala:81-103
// spec: remote/src/test/scala/org/apache/pekko/remote/artery/RemoteMessageSerializationSpec.scala:46-74, remote/src/test/scala/org/apache/pekko/remote/TransientSerializationErrorSpec.scala:102-124
// Differences: none.
module artery_encode_failure_contract {
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f remote/src/main/scala/org/apache/pekko/remote/artery/Codecs.scala:179-184
  type Kind = Ordinary | SystemEnvelope

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f remote/src/main/scala/org/apache/pekko/remote/MessageSerializer.scala:87-100
  // `BufferFull` is an overflow while the serializer writes, and `FrameFull` one with the header added.
  type Outcome = Written | NoSerializer | NoManifest | NoBytes | BufferFull | FrameFull

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f remote/src/main/scala/org/apache/pekko/remote/artery/Codecs.scala:181-208
  type Report = Silent | SystemError | OversizedError | PlainError

  // fraktor-added: what the last message led to. `framed` says that it went on, and `dropped` that it was
  // published as dropped. `held` counts the buffers that the stage keeps.
  type State = { running: bool, report: Report, framed: bool, dropped: bool, held: int }

  // fraktor-added: observations of the stage.
  var state: State

  // fraktor-added: a stream that has sent nothing.
  pure val initial: State = { running: true, report: Silent, framed: false, dropped: false, held: 0 }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f remote/src/main/scala/org/apache/pekko/remote/artery/Codecs.scala:185
  pure def overflows(o: Outcome): bool = o == BufferFull or o == FrameFull

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f remote/src/main/scala/org/apache/pekko/remote/artery/Codecs.scala:173-209
  pure def encoded(k: Kind, o: Outcome): State =
    if (o == Written) { ...initial, framed: true }
    else if (k == SystemEnvelope) { ...initial, running: false, report: SystemError }
    else if (overflows(o)) { ...initial, report: OversizedError, dropped: true }
    else { ...initial, report: PlainError }

  // fraktor-added: a stream that has just started.
  action init: bool = state' = initial

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f remote/src/main/scala/org/apache/pekko/remote/artery/Codecs.scala:126-217
  action encode: bool = {
    nondet k = Set(Ordinary, SystemEnvelope).oneOf()
    nondet o = Set(Written, NoSerializer, NoManifest, NoBytes, BufferFull, FrameFull).oneOf()
    all { state.running, state' = encoded(k, o) }
  }

  // fraktor-added: another materialization takes the place of a failed stream.
  action restart: bool = all { not(state.running), state' = initial }

  // fraktor-added: next stream operation.
  action step: bool = any { encode, restart }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f remote/src/main/scala/org/apache/pekko/remote/artery/Codecs.scala:179-184
  val onlySystemMessagesEndTheStream = state.running iff state.report != SystemError

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f remote/src/main/scala/org/apache/pekko/remote/artery/Codecs.scala:193-205
  val onlyOversizedMessagesAreDropped = state.dropped iff state.report == OversizedError

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f remote/src/main/scala/org/apache/pekko/remote/artery/Codecs.scala:173-209
  val everyLossIsReported = state.framed implies state.report == Silent

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f remote/src/main/scala/org/apache/pekko/remote/artery/Codecs.scala:177-178
  val balance = state.held == 0

  // fraktor-added: all observations after every step.
  val invariant: bool = onlySystemMessagesEndTheStream and onlyOversizedMessagesAreDropped and everyLossIsReported and balance

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f remote/src/test/scala/org/apache/pekko/remote/artery/RemoteMessageSerializationSpec.scala:46-53
  run dropUnserializableTest = init
    .then(state' = encoded(Ordinary, NoSerializer))
    .then(all { assert(state.running and state.report == PlainError and not(state.dropped)), state' = state })

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f remote/src/test/scala/org/apache/pekko/remote/artery/RemoteMessageSerializationSpec.scala:63-74
  run dropOversizedTest = init
    .then(state' = encoded(Ordinary, BufferFull))
    .then(all { assert(state.running and state.report == OversizedError and state.dropped), state' = encoded(Ordinary, FrameFull) })
    .then(all { assert(state.running and state.report == OversizedError and state.dropped), state' = state })

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f remote/src/test/scala/org/apache/pekko/remote/TransientSerializationErrorSpec.scala:102-124
  run transientErrorTest = init
    .then(state' = encoded(Ordinary, NoManifest))
    .then(all { assert(state.running and state.report == PlainError), state' = encoded(Ordinary, NoBytes) })
    .then(all { assert(state.running and state.report == PlainError), state' = encoded(Ordinary, Written) })
    .then(all { assert(state.framed and state.report == Silent), state' = state })

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f remote/src/main/scala/org/apache/pekko/remote/artery/Codecs.scala:179-184
  run systemMessageTest = init
    .then(state' = encoded(SystemEnvelope, BufferFull))
    .then(all { assert(not(state.running) and not(state.dropped)), restart })
    .then(all { assert(state == initial), state' = state })
}
