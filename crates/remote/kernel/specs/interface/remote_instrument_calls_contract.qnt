// SPDX-License-Identifier: Apache-2.0
// spec-kind: interface
// spec-version: 0.2.0
//
// When a connection calls its remote instruments. The encoder and the deserializer are part of every
// stream, so an instrument hears of handshake, `Quarantined`, compression and system messages as well as
// of user messages. The receiver calls it before the origin of a message is checked.
//
// The messages without a frame in the kernel yet, such as `Flush` and `ArteryHeartbeat`, have no value
// here. `remote_instruments_contract.qnt` models what several instruments do with the metadata.
//
// Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f
// impl: remote/src/main/scala/org/apache/pekko/remote/artery/Codecs.scala:120-215, remote/src/main/scala/org/apache/pekko/remote/artery/Codecs.scala:671-711, remote/src/main/scala/org/apache/pekko/remote/artery/ArteryTransport.scala:961-992
// spec: remote/src/test/scala/org/apache/pekko/remote/artery/MetadataCarryingSpec.scala:104-162
// Differences: none.
module remote_instrument_calls_contract {
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f remote/src/main/scala/org/apache/pekko/remote/serialization/ArteryMessageSerializer.scala:98-119
  type Message =
    | UserMessage
    | HandshakeReq
    | HandshakeRsp
    | Quarantined
    | Compression
    | SystemEnvelope
    | SystemReply

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f remote/src/main/scala/org/apache/pekko/remote/artery/ArteryTransport.scala:961-992
  type Stream = Control | Ordinary | Large

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f remote/src/main/scala/org/apache/pekko/remote/artery/Handshake.scala:318-335
  type Origin = UnknownOrigin | KnownOrigin | QuarantinedOrigin

  // What goes wrong on the way: the serializer fails, the metadata leaves no room for what follows it, or
  // the serializer of the receiver fails.
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f remote/src/main/scala/org/apache/pekko/remote/artery/Codecs.scala:175-209
  type Fault = NoFault | Unserializable | NoRoom | Unreadable

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f remote/src/main/scala/org/apache/pekko/remote/artery/RemoteInstrument.scala:66-106
  type Hook = WriteMetadata | MessageSent | ReadMetadata | MessageReceived

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f remote/src/main/scala/org/apache/pekko/remote/artery/RemoteInstrument.scala:66-106
  type Call = { hook: Hook, message: Message }

  // fraktor-added: a frame, with what the receiver finds in it.
  type Frame = { message: Message, stream: Stream, metadata: bool, readable: bool }

  // fraktor-added: the connection carries at most one frame in this model.
  type Wire = Empty | Carries(Frame) | Taken(Frame)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f remote/src/main/scala/org/apache/pekko/remote/artery/ArteryTransport.scala:961-969
  type Outcome = NothingYet | Sent | NotSent | Handled | Refused | Rejected

  // `calls` holds the calls of the last step.
  // fraktor-added: one record for the receiver, the wire, and what the last step did.
  type State = { origin: Origin, wire: Wire, calls: List[Call], outcome: Outcome }

  // fraktor-added: the one state variable.
  var state: State

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f remote/src/main/scala/org/apache/pekko/remote/artery/Handshake.scala:242-260
  pure val initial: State = { origin: UnknownOrigin, wire: Empty, calls: [], outcome: NothingYet }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f remote/src/main/scala/org/apache/pekko/remote/artery/Association.scala:337-420
  pure def travelsOn(message: Message, stream: Stream): bool = match message {
    | UserMessage => stream != Control
    | HandshakeReq => true
    | _ => stream == Control
  }

  // The serializer of the user takes part in these messages, so it can fail on them.
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f remote/src/main/scala/org/apache/pekko/remote/serialization/ArteryMessageSerializer.scala:259-286
  pure def hasPayload(message: Message): bool = message == UserMessage or message == SystemEnvelope

  // fraktor-added: tells which faults a message can meet.
  pure def canMeet(message: Message, fault: Fault, writes: bool): bool = match fault {
    | NoFault => true
    | NoRoom => writes
    | _ => hasPayload(message)
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f remote/src/main/scala/org/apache/pekko/remote/artery/Codecs.scala:151-175
  pure def encoded(s: State, frame: Frame, fault: Fault): State = {
    val asked = { hook: WriteMetadata, message: frame.message }
    if (fault == Unserializable or fault == NoRoom) { ...s, wire: Empty, calls: [asked], outcome: NotSent }
    else {
      ...s,
      wire: Carries(frame),
      calls: [asked, { hook: MessageSent, message: frame.message }],
      outcome: Sent,
    }
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f remote/src/main/scala/org/apache/pekko/remote/artery/Codecs.scala:687-691
  pure def heard(frame: Frame): List[Call] = {
    val read = if (frame.metadata) [{ hook: ReadMetadata, message: frame.message }] else []
    read.append({ hook: MessageReceived, message: frame.message })
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f remote/src/main/scala/org/apache/pekko/remote/artery/Handshake.scala:262-316
  pure def isHandshake(message: Message): bool = message == HandshakeReq or message == HandshakeRsp

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f remote/src/main/scala/org/apache/pekko/remote/artery/ArteryTransport.scala:961-992
  pure def decoded(s: State, frame: Frame): State = {
    val taken = { ...s, wire: Taken(frame) }
    if (not(frame.readable)) { ...taken, calls: [], outcome: Rejected }
    else if (isHandshake(frame.message)) {
      ...taken,
      origin: if (s.origin == UnknownOrigin) KnownOrigin else s.origin,
      calls: heard(frame),
      outcome: Handled,
    }
    else { ...taken, calls: heard(frame), outcome: if (s.origin == KnownOrigin) Handled else Refused }
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f remote/src/main/scala/org/apache/pekko/remote/artery/Handshake.scala:242-260
  action init: bool = state' = initial

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f remote/src/main/scala/org/apache/pekko/remote/artery/Codecs.scala:120-215
  action sendWith(message: Message, stream: Stream, fault: Fault, writes: bool): bool = all {
    travelsOn(message, stream),
    canMeet(message, fault, writes),
    val frame = { message: message, stream: stream, metadata: writes, readable: fault != Unreadable }
    state' = encoded(state, frame, fault),
  }

  // fraktor-added: any message of any stream, by an instrument that writes metadata or not.
  action send: bool = {
    nondet message = Set(UserMessage, HandshakeReq, HandshakeRsp, Quarantined, Compression, SystemEnvelope,
      SystemReply).oneOf()
    nondet stream = Set(Control, Ordinary, Large).filter(s => travelsOn(message, s)).oneOf()
    nondet writes = Set(true, false).oneOf()
    nondet fault = Set(NoFault, Unserializable, NoRoom, Unreadable).filter(f => canMeet(message, f, writes)).oneOf()
    sendWith(message, stream, fault, writes)
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f remote/src/main/scala/org/apache/pekko/remote/artery/Codecs.scala:671-711
  action receive: bool = match state.wire {
    | Carries(frame) => state' = decoded(state, frame)
    | _ => all { false, state' = state }
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f remote/src/main/scala/org/apache/pekko/remote/artery/InboundQuarantineCheck.scala:43-76
  action quarantine: bool = all {
    state.origin == KnownOrigin,
    val waiting = match state.wire {
      | Carries(frame) => Carries(frame)
      | _ => Empty
    }
    state' = { origin: QuarantinedOrigin, wire: waiting, calls: [], outcome: NothingYet },
  }

  // fraktor-added: next-state relation of the model.
  action step: bool = any { send, receive, quarantine }

  // fraktor-added: negative control, the messages of Artery itself pass the instruments by.
  action mutantSkipsArteryMessages: bool = match state.wire {
    | Carries(frame) => all {
        frame.message != UserMessage and frame.readable,
        state' = { ...decoded(state, frame), calls: [] },
      }
    | _ => all { false, state' = state }
  }

  // fraktor-added: negative control, the origin is checked before the instruments are called.
  action mutantChecksOriginFirst: bool = match state.wire {
    | Carries(frame) => all {
        decoded(state, frame).outcome == Refused,
        state' = { ...decoded(state, frame), calls: [] },
      }
    | _ => all { false, state' = state }
  }

  // fraktor-added: negative control, an instrument hears of a message that nobody could read.
  action mutantReportsRejected: bool = match state.wire {
    | Carries(frame) => all {
        not(frame.readable),
        state' = { ...decoded(state, frame), calls: heard(frame) },
      }
    | _ => all { false, state' = state }
  }

  // fraktor-added: negative control, a message without room for its payload goes out without metadata.
  action mutantSendsWithoutMetadata: bool = {
    val frame = { message: UserMessage, stream: Ordinary, metadata: false, readable: true }
    state' = encoded(state, frame, NoFault)
  }

  // fraktor-added: next-state relation with the first negative control.
  action mutantSkipsArteryMessagesStep: bool = any { step, mutantSkipsArteryMessages }

  // fraktor-added: next-state relation with the second negative control.
  action mutantChecksOriginFirstStep: bool = any { step, mutantChecksOriginFirst }

  // fraktor-added: next-state relation with the third negative control.
  action mutantReportsRejectedStep: bool = any { step, mutantReportsRejected }

  // fraktor-added: next-state relation with the fourth negative control.
  action mutantSendsWithoutMetadataStep: bool = any { step, mutantSendsWithoutMetadata }

  // Every message that goes out was offered to the instruments and then reported, and one that does not go
  // out is not reported.
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f remote/src/main/scala/org/apache/pekko/remote/artery/Codecs.scala:151-175
  val sentIsReported: bool = match state.wire {
    | Carries(frame) => state.outcome == Sent implies
        state.calls.select(call => call.hook == MessageSent) == [{ hook: MessageSent, message: frame.message }]
    | _ => state.calls.select(call => call.hook == MessageSent) == []
  }

  // Every message that is decoded is reported, whatever its stream, its kind and its origin, and its
  // metadata is read exactly when there is some.
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f remote/src/main/scala/org/apache/pekko/remote/artery/Codecs.scala:675-692
  val receivedIsReported: bool = match state.wire {
    | Taken(frame) => state.calls == (if (frame.readable) heard(frame) else [])
    | _ => state.calls.select(call => call.hook == MessageReceived) == []
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f remote/src/main/scala/org/apache/pekko/remote/artery/Codecs.scala:151-175
  val invariant: bool = and { sentIsReported, receivedIsReported }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f remote/src/test/scala/org/apache/pekko/remote/artery/MetadataCarryingSpec.scala:104-137
  run userMessageCarriesMetadataTest = init
    .then(sendWith(HandshakeReq, Ordinary, NoFault, false)).then(receive)
    .then(sendWith(UserMessage, Ordinary, NoFault, true))
    .expect(state.calls == [
      { hook: WriteMetadata, message: UserMessage },
      { hook: MessageSent, message: UserMessage },
    ] and invariant)
    .then(receive)
    .expect(state.outcome == Handled and state.calls == [
      { hook: ReadMetadata, message: UserMessage },
      { hook: MessageReceived, message: UserMessage },
    ] and invariant)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f remote/src/main/scala/org/apache/pekko/remote/artery/ArteryTransport.scala:981-992
  run systemMessageIsReportedTest = init
    .then(sendWith(HandshakeRsp, Control, NoFault, true)).then(receive)
    .expect(state.origin == KnownOrigin and state.calls.length() == 2 and invariant)
    .then(sendWith(SystemEnvelope, Control, NoFault, true)).then(receive)
    .expect(state.outcome == Handled and state.calls.length() == 2 and invariant)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f remote/src/main/scala/org/apache/pekko/remote/artery/ArteryTransport.scala:961-969
  run refusedOriginIsReportedTest = init
    .then(sendWith(Quarantined, Control, NoFault, false)).then(receive)
    .expect(state.outcome == Refused and state.calls == [{ hook: MessageReceived, message: Quarantined }] and invariant)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f remote/src/main/scala/org/apache/pekko/remote/artery/Codecs.scala:185-209
  run noRoomDropsTheMessageTest = init
    .then(sendWith(Compression, Control, NoRoom, true))
    .expect(state.outcome == NotSent and state.calls == [{ hook: WriteMetadata, message: Compression }] and invariant)

  // fraktor-added: the negative control breaks the invariant.
  run mutantSkipsArteryMessagesTest = init
    .then(sendWith(SystemReply, Control, NoFault, false)).then(mutantSkipsArteryMessages).expect(not(invariant))

  // fraktor-added: the negative control breaks the invariant.
  run mutantChecksOriginFirstTest = init
    .then(sendWith(UserMessage, Large, NoFault, true)).then(mutantChecksOriginFirst).expect(not(invariant))

  // fraktor-added: the negative control breaks the invariant.
  run mutantReportsRejectedTest = init
    .then(sendWith(UserMessage, Ordinary, Unreadable, true)).then(mutantReportsRejected).expect(not(invariant))
}
