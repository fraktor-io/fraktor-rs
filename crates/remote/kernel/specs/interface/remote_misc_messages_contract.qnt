// SPDX-License-Identifier: Apache-2.0
// spec-kind: interface
// spec-version: 0.2.0
//
// How `MiscMessageSerializer` writes and reads `Option`, `Optional`, `NotUsed` and the classic heartbeats: the
// manifest names the type, so a message that is sent back has the type and the manifest it came with.
//
// The bytes stand as what they say. A UID is written as the two 32-bit halves of its `uint64`.
//
// Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f
// impl: remote/src/main/scala/org/apache/pekko/remote/serialization/MiscMessageSerializer.scala:53-126, remote/src/main/scala/org/apache/pekko/remote/serialization/MiscMessageSerializer.scala:392-415, remote/src/main/scala/org/apache/pekko/remote/serialization/MiscMessageSerializer.scala:464-525
// spec: remote/src/test/scala/org/apache/pekko/remote/serialization/MiscMessageSerializerSpec.scala:113-122, remote/src/test/scala/org/apache/pekko/remote/serialization/MiscMessageSerializerSpec.scala:158-160
// Differences: none.
module remote_misc_messages_contract {
  // fraktor-added: two to the power of 32, the size of a half of a `uint64`.
  pure val HALF = 4294967296

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f remote/src/test/scala/org/apache/pekko/remote/serialization/MiscMessageSerializerSpec.scala:113-122
  pure val MESSAGES: Set[Message] = Set(
    ScalaOption(Absent), ScalaOption(Null), ScalaOption(Text), JavaOptional(Absent), JavaOptional(Text), NotUsed,
    Heartbeat, HeartbeatRsp(65537), HeartbeatRsp(0), HeartbeatRsp(1), HeartbeatRsp(-1), HeartbeatRsp(2147483647),
    HeartbeatRsp(-2147483648)
  )

  // fraktor-added: frames that only a peer writes: no value where one is due, a long UID, and bytes that nobody reads.
  pure val PEER_FRAMES: Set[Frame] = Set(
    { manifest: ManifestH, payload: NullPayload }, { manifest: ManifestH, payload: NoValueField },
    { manifest: ManifestC, payload: NoValueField }, { manifest: ManifestRwhr, payload: NoBytes },
    { manifest: ManifestRwhr, payload: Uid({ high: 7, low: 2147483649 }) },
    { manifest: ManifestNu, payload: TextPayload }, { manifest: ManifestRwhb, payload: TextPayload }
  )

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f remote/src/main/scala/org/apache/pekko/remote/serialization/MiscMessageSerializer.scala:111-119
  type Content = Absent | Null | Text

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f remote/src/main/scala/org/apache/pekko/remote/RemoteWatcher.scala:52-53
  type Message = ScalaOption(Content) | JavaOptional(Content) | NotUsed | Heartbeat | HeartbeatRsp(int)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f remote/src/main/scala/org/apache/pekko/remote/serialization/MiscMessageSerializer.scala:323-336
  type Manifest = NoManifest | ManifestC | ManifestH | ManifestNu | ManifestRwhb | ManifestRwhr

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f remote/src/main/protobuf/ContainerFormats.proto:55-67
  type Payload = NoBytes | NoValueField | NullPayload | TextPayload | Uid({ high: int, low: int })

  // fraktor-added: what goes over the wire.
  type Frame = { manifest: Manifest, payload: Payload }

  // fraktor-added: a message that was made or read, or the refusal to do so.
  type Answer = Nothing | Refused | Got(Message)

  // fraktor-added: the last message sent, its frame, and what was read from it. `sent` is `Nothing` for a frame of a peer.
  type State = { sent: Answer, manifest: Manifest, payload: Payload, received: Answer }

  // fraktor-added: the one state variable.
  var state: State

  // fraktor-added: nothing has been sent.
  pure val initial: State = { sent: Nothing, manifest: NoManifest, payload: NoBytes, received: Nothing }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f remote/src/main/scala/org/apache/pekko/remote/serialization/MiscMessageSerializer.scala:392-415
  pure def manifestOf(message: Message): Manifest =
    match message {
      | ScalaOption(_) => ManifestC
      | JavaOptional(_) => ManifestH
      | NotUsed => ManifestNu
      | Heartbeat => ManifestRwhb
      | HeartbeatRsp(_) => ManifestRwhr
    }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f remote/src/main/scala/org/apache/pekko/remote/serialization/MiscMessageSerializer.scala:111-119
  pure def contentPayload(content: Content): Payload =
    match content {
      | Absent => NoBytes
      | Null => NullPayload
      | Text => TextPayload
    }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f remote/src/main/scala/org/apache/pekko/remote/serialization/MiscMessageSerializer.scala:124-126
  pure def widened(uid: int): Payload =
    if (uid < 0) Uid({ high: HALF - 1, low: uid + HALF }) else Uid({ high: 0, low: uid })

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f remote/src/main/scala/org/apache/pekko/remote/serialization/MiscMessageSerializer.scala:53-73
  pure def payloadOf(message: Message): Payload =
    match message {
      | ScalaOption(content) => contentPayload(content)
      | JavaOptional(content) => contentPayload(content)
      | NotUsed => NoBytes
      | Heartbeat => NoBytes
      | HeartbeatRsp(uid) => widened(uid)
    }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f remote/src/main/scala/org/apache/pekko/remote/serialization/MiscMessageSerializer.scala:464-480
  pure def contentOf(payload: Payload): Content =
    if (payload == NoBytes) Absent else if (payload == TextPayload) Text else Null

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f remote/src/main/scala/org/apache/pekko/remote/serialization/MiscMessageSerializer.scala:523-525
  pure def lowHalfAsInt(low: int): int = if (low >= 2147483648) low - HALF else low

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f remote/src/main/scala/org/apache/pekko/remote/serialization/MiscMessageSerializer.scala:464-480
  pure def optionalOf(content: Content): Answer = if (content == Null) Refused else Got(JavaOptional(content))

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f remote/src/main/scala/org/apache/pekko/remote/serialization/MiscMessageSerializer.scala:523-525
  pure def heartbeatRspOf(payload: Payload): Answer =
    match payload {
      | Uid(halves) => Got(HeartbeatRsp(lowHalfAsInt(halves.low)))
      | _ => Refused
    }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f remote/src/main/scala/org/apache/pekko/remote/serialization/MiscMessageSerializer.scala:367-376
  pure def readFrom(manifest: Manifest, payload: Payload): Answer =
    match manifest {
      | NoManifest => Nothing
      | ManifestC => Got(ScalaOption(contentOf(payload)))
      | ManifestH => optionalOf(contentOf(payload))
      | ManifestNu => Got(NotUsed)
      | ManifestRwhb => Got(Heartbeat)
      | ManifestRwhr => heartbeatRspOf(payload)
    }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f remote/src/main/scala/org/apache/pekko/remote/serialization/MiscMessageSerializer.scala:53-73
  pure def written(message: Message): State =
    { sent: Got(message), manifest: manifestOf(message), payload: payloadOf(message), received: Nothing }

  // fraktor-added: a frame that a peer wrote.
  pure def arrived(frame: Frame): State =
    { sent: Nothing, manifest: frame.manifest, payload: frame.payload, received: Nothing }

  // fraktor-added: whether a message was read that can be sent back.
  pure def hasMessage(answer: Answer): bool =
    match answer {
      | Got(_) => true
      | _ => false
    }

  // fraktor-added: the message was read and goes back to where it came from.
  pure def sentBack(s: State): State =
    match s.received {
      | Got(message) => written(message)
      | _ => s
    }

  // fraktor-added: nothing has been sent.
  action init: bool = state' = initial

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f remote/src/test/scala/org/apache/pekko/remote/serialization/MiscMessageSerializerSpec.scala:158-160
  action write: bool = {
    nondet message = MESSAGES.oneOf()
    state' = written(message)
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f remote/src/main/scala/org/apache/pekko/remote/serialization/MiscMessageSerializer.scala:464-525
  action arrive: bool = {
    nondet frame = PEER_FRAMES.oneOf()
    state' = arrived(frame)
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f remote/src/main/scala/org/apache/pekko/remote/serialization/MiscMessageSerializer.scala:478
  action makeNullOptional: bool = state' = { ...initial, sent: Refused }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f remote/src/test/scala/org/apache/pekko/remote/serialization/MiscMessageSerializerSpec.scala:158-160
  action read: bool = all {
    state.manifest != NoManifest,
    state' = { ...state, received: readFrom(state.manifest, state.payload) },
  }

  // fraktor-added: a node answers with the message it got.
  action sendBack: bool = all { hasMessage(state.received), state' = sentBack(state) }

  // fraktor-added: next-state relation of the model.
  action step: bool = any { write, arrive, makeNullOptional, read, sendBack }

  // fraktor-added: negative control, an `Optional` that is sent back as an `Option`.
  action mutantSendBackOptionalAsOption: bool = all {
    state.received == Got(JavaOptional(Text)),
    state' = { ...sentBack(state), manifest: ManifestC },
  }

  // fraktor-added: negative control, an `Optional` that is read as an `Option`.
  action mutantReadOptionalAsOption: bool = all {
    state.manifest == ManifestH and state.payload == TextPayload,
    state' = { ...state, received: Got(ScalaOption(Text)) },
  }

  // fraktor-added: negative control, an `Optional` that is read with null in it.
  action mutantReadNullOptional: bool = all {
    state.manifest == ManifestH and contentOf(state.payload) == Null,
    state' = { ...state, received: Got(JavaOptional(Null)) },
  }

  // fraktor-added: negative control, an `Optional` that is made with null in it.
  action mutantMakeNullOptional: bool = state' = written(JavaOptional(Null))

  // fraktor-added: negative control, a negative UID that is widened with zeros.
  action mutantWriteUidWithoutSign: bool = state' = { ...written(HeartbeatRsp(-1)), payload: Uid({ high: 0, low: HALF - 1 }) }

  // fraktor-added: negative control, a UID that is read as an unsigned number.
  action mutantReadUidWithoutSign: bool = all {
    state.sent == Got(HeartbeatRsp(-1)),
    state' = { ...state, received: Got(HeartbeatRsp(HALF - 1)) },
  }

  // fraktor-added: negative control, a UID that is refused for its high half.
  action mutantReadRefusesLongUid: bool = all {
    state.payload == Uid({ high: 7, low: 2147483649 }),
    state' = { ...state, received: Refused },
  }

  // fraktor-added: negative control, `NotUsed` with the manifest of the heartbeat.
  action mutantWriteNotUsedAsHeartbeat: bool = state' = { ...written(NotUsed), manifest: ManifestRwhb }

  // fraktor-added: negative control, the heartbeat with the manifest of `NotUsed`.
  action mutantWriteHeartbeatAsNotUsed: bool = state' = { ...written(Heartbeat), manifest: ManifestNu }

  // fraktor-added: negative control, the answer to a heartbeat with the manifest of the heartbeat.
  action mutantWriteHeartbeatRspAsHeartbeat: bool = state' = { ...written(HeartbeatRsp(65537)), manifest: ManifestRwhb }

  // fraktor-added: the walks of `mutantSendBackOptionalAsOption`.
  action mutantStepSendBackOptionalAsOption: bool = any { write, read, mutantSendBackOptionalAsOption }

  // fraktor-added: the walks of `mutantReadOptionalAsOption`.
  action mutantStepReadOptionalAsOption: bool = any { write, mutantReadOptionalAsOption }

  // fraktor-added: the walks of `mutantReadNullOptional`.
  action mutantStepReadNullOptional: bool = any { arrive, mutantReadNullOptional }

  // fraktor-added: the walks of `mutantMakeNullOptional`.
  action mutantStepMakeNullOptional: bool = any { write, mutantMakeNullOptional }

  // fraktor-added: the walks of `mutantWriteUidWithoutSign`.
  action mutantStepWriteUidWithoutSign: bool = any { write, read, mutantWriteUidWithoutSign }

  // fraktor-added: the walks of `mutantReadUidWithoutSign`.
  action mutantStepReadUidWithoutSign: bool = any { write, mutantReadUidWithoutSign }

  // fraktor-added: the walks of `mutantReadRefusesLongUid`.
  action mutantStepReadRefusesLongUid: bool = any { arrive, mutantReadRefusesLongUid }

  // fraktor-added: the walks of `mutantWriteNotUsedAsHeartbeat`.
  action mutantStepWriteNotUsedAsHeartbeat: bool = any { write, read, mutantWriteNotUsedAsHeartbeat }

  // fraktor-added: the walks of `mutantWriteHeartbeatAsNotUsed`.
  action mutantStepWriteHeartbeatAsNotUsed: bool = any { write, read, mutantWriteHeartbeatAsNotUsed }

  // fraktor-added: the walks of `mutantWriteHeartbeatRspAsHeartbeat`.
  action mutantStepWriteHeartbeatRspAsHeartbeat: bool = any { write, read, mutantWriteHeartbeatRspAsHeartbeat }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f remote/src/main/scala/org/apache/pekko/remote/serialization/MiscMessageSerializer.scala:392-415
  val manifestNamesTheType: bool = and {
    match state.sent {
      | Got(message) => manifestOf(message) == state.manifest
      | _ => true
    },
    match state.received {
      | Got(message) => manifestOf(message) == state.manifest
      | _ => true
    },
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f remote/src/test/scala/org/apache/pekko/remote/serialization/MiscMessageSerializerSpec.scala:158-160
  val messagesAreKept: bool = hasMessage(state.sent) and state.received != Nothing implies state.received == state.sent

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f remote/src/main/scala/org/apache/pekko/remote/serialization/MiscMessageSerializer.scala:473-480
  val noOptionalHoldsNull: bool =
    state.sent != Got(JavaOptional(Null)) and state.received != Got(JavaOptional(Null))

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f remote/src/main/scala/org/apache/pekko/remote/serialization/MiscMessageSerializer.scala:124-126
  val uidIsWidenedWithItsSign: bool =
    match state.sent {
      | Got(message) => match message {
          | HeartbeatRsp(uid) => state.payload == Uid({
              high: if (uid < 0) 4294967295 else 0,
              low: if (uid < 0) uid + 4294967296 else uid,
            })
          | _ => true
        }
      | _ => true
    }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f remote/src/main/scala/org/apache/pekko/remote/serialization/MiscMessageSerializer.scala:464-525
  val onlyMissingValuesAreRefused: bool = state.received == Refused implies or {
    state.manifest == ManifestH and state.payload.in(Set(NullPayload, NoValueField)),
    state.manifest == ManifestRwhr and state.payload == NoBytes,
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f remote/src/test/scala/org/apache/pekko/remote/serialization/MiscMessageSerializerSpec.scala:158-160
  val invariant: bool = and {
    manifestNamesTheType,
    messagesAreKept,
    noOptionalHoldsNull,
    uidIsWidenedWithItsSign,
    onlyMissingValuesAreRefused,
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f remote/src/test/scala/org/apache/pekko/remote/serialization/MiscMessageSerializerSpec.scala:113-116
  run optionsAndOptionalsStayApartTest = init
    .then(state' = written(ScalaOption(Text))).then(read).then(sendBack)
    .expect(state.manifest == ManifestC and state.payload == TextPayload and invariant)
    .then(state' = written(JavaOptional(Text))).then(read).then(sendBack)
    .expect(state.manifest == ManifestH and state.payload == TextPayload and invariant)
    .then(state' = written(JavaOptional(Absent))).then(read)
    .expect(state.payload == NoBytes and state.received == Got(JavaOptional(Absent)) and invariant)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f remote/src/main/scala/org/apache/pekko/remote/serialization/MiscMessageSerializer.scala:464-480
  run onlyAnOptionHoldsNullTest = init
    .then(state' = written(ScalaOption(Null))).then(read)
    .expect(state.received == Got(ScalaOption(Null)) and invariant)
    .then(state' = arrived({ manifest: ManifestC, payload: NoValueField })).then(read)
    .expect(state.received == Got(ScalaOption(Null)) and invariant)
    .then(state' = arrived({ manifest: ManifestH, payload: NullPayload })).then(read)
    .expect(state.received == Refused and invariant)
    .then(state' = arrived({ manifest: ManifestH, payload: NoValueField })).then(read)
    .expect(state.received == Refused and invariant)
    .then(makeNullOptional).expect(state.sent == Refused and state.manifest == NoManifest and invariant)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f remote/src/test/scala/org/apache/pekko/remote/serialization/MiscMessageSerializerSpec.scala:119-122
  run heartbeatsAndNotUsedTest = init
    .then(state' = written(NotUsed)).then(read).expect(state.received == Got(NotUsed) and invariant)
    .then(state' = written(Heartbeat)).then(read).expect(state.received == Got(Heartbeat) and invariant)
    .then(state' = written(HeartbeatRsp(65537))).then(read)
    .expect(state.received == Got(HeartbeatRsp(65537)) and invariant)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f remote/src/main/scala/org/apache/pekko/remote/serialization/MiscMessageSerializer.scala:124-126
  run uidsKeepTheirSignTest = init
    .then(state' = written(HeartbeatRsp(-1)))
    .expect(state.payload == Uid({ high: 4294967295, low: 4294967295 }))
    .then(read).expect(state.received == Got(HeartbeatRsp(-1)) and invariant)
    .then(state' = written(HeartbeatRsp(-2147483648))).then(read)
    .expect(state.received == Got(HeartbeatRsp(-2147483648)) and invariant)
    .then(state' = arrived({ manifest: ManifestRwhr, payload: Uid({ high: 7, low: 2147483649 }) })).then(read)
    .expect(state.received == Got(HeartbeatRsp(-2147483647)) and invariant)
    .then(state' = arrived({ manifest: ManifestRwhr, payload: NoBytes })).then(read)
    .expect(state.received == Refused and invariant)

  // fraktor-added: the negative control breaks the invariant.
  run mutantSendBackOptionalAsOptionTest = init
    .then(state' = written(JavaOptional(Text))).then(read).then(mutantSendBackOptionalAsOption).expect(not(invariant))

  // fraktor-added: the negative control breaks the invariant.
  run mutantReadOptionalAsOptionTest = init
    .then(state' = written(JavaOptional(Text))).then(mutantReadOptionalAsOption).expect(not(invariant))

  // fraktor-added: the negative control breaks the invariant.
  run mutantReadNullOptionalTest = init
    .then(state' = arrived({ manifest: ManifestH, payload: NullPayload })).then(mutantReadNullOptional).expect(not(invariant))

  // fraktor-added: the negative control breaks the invariant.
  run mutantMakeNullOptionalTest = init
    .then(mutantMakeNullOptional).expect(not(invariant))

  // fraktor-added: the negative control breaks the invariant.
  run mutantWriteUidWithoutSignTest = init
    .then(mutantWriteUidWithoutSign).expect(not(invariant))

  // fraktor-added: the negative control breaks the invariant.
  run mutantReadUidWithoutSignTest = init
    .then(state' = written(HeartbeatRsp(-1))).then(mutantReadUidWithoutSign).expect(not(invariant))

  // fraktor-added: the negative control breaks the invariant.
  run mutantReadRefusesLongUidTest = init
    .then(state' = arrived({ manifest: ManifestRwhr, payload: Uid({ high: 7, low: 2147483649 }) })).then(mutantReadRefusesLongUid).expect(not(invariant))

  // fraktor-added: the negative control breaks the invariant.
  run mutantWriteNotUsedAsHeartbeatTest = init
    .then(mutantWriteNotUsedAsHeartbeat).expect(not(invariant))

  // fraktor-added: the negative control breaks the invariant.
  run mutantWriteHeartbeatAsNotUsedTest = init
    .then(mutantWriteHeartbeatAsNotUsed).expect(not(invariant))

  // fraktor-added: the negative control breaks the invariant.
  run mutantWriteHeartbeatRspAsHeartbeatTest = init
    .then(mutantWriteHeartbeatRspAsHeartbeat).expect(not(invariant))
}
