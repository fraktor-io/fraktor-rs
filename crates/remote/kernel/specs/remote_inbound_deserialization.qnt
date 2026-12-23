// SPDX-License-Identifier: Apache-2.0
// spec-kind: interface
//
// The order in which the inbound side of a connection reads a user message (#446, #1471).
//
// The ids of the header are resolved first, then the serializer decodes the payload, and only then
// does the origin decide whether the message is delivered. The serializer therefore also reads
// messages from before the handshake and from a quarantined peer; those are never delivered, but handed
// over as refused, with the check that refused them.
//
// Pekko v2.0.0 sources (remote/src/main/scala/org/apache/pekko/remote/artery):
// - ArteryTransport.scala:961-969,981-992     -> the order of the three steps in `read`
// - Codecs.scala:430-487                      -> `resolve`, and the drop of an unknown manifest
// - InboundCompressions.scala:422-467         -> `resolve` (a table that is missing or closed)
// - ArteryTcpTransport.scala:398, ArteryTransport.scala:977-979, InboundCompressions.scala:615-633
//                                             -> `resolve` (no table on the control and large streams)
// - Codecs.scala:671-711                      -> `accepts`, and the drop of a rejected payload
// - Handshake.scala:318-335                   -> `known` in `admits`, and `refused` with "unknown"
// - InboundQuarantineCheck.scala:43-76        -> `quarantined` in `admits`, and `refused` with "quarantined"
//
// Deliberate differences from Pekko:
// - One call runs all steps on one frame. In Pekko they are stages, and each of the parallel inbound
//   lanes has its own deserializer, handshake check, and quarantine check. See
//   docs/pekko-differences/446-inbound-lanes.yaml.
// - Pekko creates a table for an unknown origin when it reads an id, and that empty table resolves
//   nothing. Here an origin that is not admitted has no table. The message is dropped either way.
// - Pekko publishes `Dropped` for a message of an unknown origin itself. Here the caller gets the
//   message with the reason and publishes it. See docs/pekko-differences/453-dropped-event.yaml.
// - Pekko answers a message of a quarantined peer with `Quarantined`. The kernel does not yet. See
//   docs/pekko-differences/446-quarantined-origin-reply.yaml.
// - Pekko still knows the UID of a peer that restarted. The model has one incarnation of the peer.
//   See docs/pekko-differences/446-earlier-incarnations.yaml.
// - `mutant`, `read*`, and `observation` exist only to observe the walk. Pekko has no such state.
//
// Actions and the production code they replay on:
// - `handshake`          -> a `HandshakeReq` frame through `InboundConnection::receive`; the replay
//                           then puts table version 1 in use, which maps 0 to "other" and 1 to "s"
// - `quarantine`         -> `ArteryAssociation::quarantine_peer`
// - `receiveLiteral`     -> a frame with a literal manifest through `InboundConnection::receive`
// - `receiveCompressed`  -> a frame with a manifest id through `InboundConnection::receive`
// - `receiveTwoInAChunk` -> two frames in one call of `InboundConnection::receive`
//
// Model bounds: one peer, one stranger, one table version in use, and at most two frames per chunk.
// Actor refs resolve like manifests; remote_compression_wire.qnt covers them. Only frames with an id
// arrive on every stream, as nothing else in this order depends on the stream.
module remote_inbound_deserialization {
  type Call = { serializer: int, manifest: str, bytes: List[int] }
  type Frame = { origin: str, stream: str, version: int, index: int, call: Call }
  type Refusal = { message: str, reason: str }
  type Observation = { calls: List[Call], dropped: List[str], delivered: List[str], refused: List[Refusal] }

  pure val ORIGINS = Set("peer", "stranger")
  pure val STREAMS = Set("ordinary", "control", "large")
  pure val VALID = List(65, 66)
  pure val INVALID = List(255)
  pure val LITERAL = -1

  // Rule that this walk breaks, or "none". Only the `init` actions below choose it.
  var mutant: str
  var known: bool
  var quarantined: bool
  // What the last chunk led to.
  var observation: Observation
  // The frames of the last chunk, and whether the peer was admitted when it arrived.
  var readFrames: List[Frame]
  var readAdmitted: bool

  pure val NOTHING: Observation = { calls: List(), dropped: List(), delivered: List(), refused: List() }

  action initWith(broken: str): bool = all {
    mutant' = broken,
    known' = false,
    quarantined' = false,
    observation' = NOTHING,
    readFrames' = List(),
    readAdmitted' = false,
  }

  action init = initWith("none")
  action initChecksBeforeDeserializing = initWith("checksBeforeDeserializing")
  action initDeliversBeforeHandshake = initWith("deliversBeforeHandshake")
  action initDeliversQuarantined = initWith("deliversQuarantined")
  action initResolvesForAnyOrigin = initWith("resolvesForAnyOrigin")
  action initResolvesOnEveryStream = initWith("resolvesOnEveryStream")
  action initDeliversTwice = initWith("deliversTwice")
  action initDeliversRejected = initWith("deliversRejected")
  action initStopsAfterDrop = initWith("stopsAfterDrop")
  action initIgnoresUnknown = initWith("ignoresUnknown")
  action initReportsQuarantinedAsUnknown = initWith("reportsQuarantinedAsUnknown")

  def admits(origin: str): bool = origin == "peer" and known and not(quarantined)

  // What the broken rules let through as well.
  def delivers(origin: str): bool = or {
    admits(origin),
    mutant == "deliversBeforeHandshake" and not(known),
    mutant == "deliversQuarantined" and origin == "peer" and quarantined,
  }

  def refusal(origin: str): str =
    if (origin == "peer" and quarantined and mutant != "reportsQuarantinedAsUnknown") "quarantined" else "unknown"

  // The manifest of the frame, or "" when it is unknown.
  def resolve(frame: Frame): str =
    if (frame.index == LITERAL) frame.call.manifest
    else if (not(admits(frame.origin)) and mutant != "resolvesForAnyOrigin") ""
    else if (frame.stream != "ordinary" and mutant != "resolvesOnEveryStream") ""
    else if (frame.version != 1) ""
    else if (frame.index == 0) "other"
    else if (frame.index == 1) "s"
    else ""

  pure def accepts(call: Call): bool = call.serializer == 99 and call.manifest == "s" and call.bytes != INVALID

  pure def text(call: Call): str = if (call.bytes == VALID) "AB" else if (call.bytes == List(67)) "C" else "rejected"

  def read(sofar: Observation, frame: Frame): Observation = {
    val manifest = resolve(frame)
    val call = { ...frame.call, manifest: manifest }
    if (mutant == "stopsAfterDrop" and length(sofar.dropped) > 0) sofar
    else if (mutant == "checksBeforeDeserializing" and not(admits(frame.origin))) sofar
    else if (manifest == "") { ...sofar, dropped: sofar.dropped.append("manifest") }
    else {
      val accepted = accepts(call)
      val messages =
        if (not(delivers(frame.origin))) List()
        else if (accepted and mutant == "deliversTwice") List(text(call), text(call))
        else if (accepted or mutant == "deliversRejected") List(text(call))
        else List()
      val reason = refusal(frame.origin)
      val refusals =
        if (not(accepted) or delivers(frame.origin)) List()
        else if (reason == "unknown" and mutant == "ignoresUnknown") List()
        else List({ message: text(call), reason: reason })
      {
        calls: sofar.calls.append(call),
        dropped: if (accepted) sofar.dropped else sofar.dropped.append("payload"),
        delivered: sofar.delivered.concat(messages),
        refused: sofar.refused.concat(refusals),
      }
    }
  }

  action receive(frames: List[Frame]): bool = all {
    mutant' = mutant,
    known' = known,
    quarantined' = quarantined,
    observation' = frames.foldl(NOTHING, (sofar, frame) => read(sofar, frame)),
    readFrames' = frames,
    readAdmitted' = admits("peer"),
  }

  action settle(isKnown: bool, isQuarantined: bool): bool = all {
    mutant' = mutant,
    known' = isKnown,
    quarantined' = isQuarantined,
    observation' = NOTHING,
    readFrames' = List(),
    readAdmitted' = false,
  }

  // A handshake of a quarantined UID completes and leaves it quarantined.
  action handshake = settle(true, quarantined)
  action quarantine = all { known, settle(true, true) }

  pure def literal(origin: str, serializer: int, manifest: str, bytes: List[int]): Frame = {
    origin: origin, stream: "ordinary", version: 0, index: LITERAL,
    call: { serializer: serializer, manifest: manifest, bytes: bytes },
  }

  pure def compressedOn(stream: str, origin: str, version: int, index: int, bytes: List[int]): Frame = {
    origin: origin, stream: stream, version: version, index: index,
    call: { serializer: 99, manifest: "", bytes: bytes },
  }

  pure def compressed(origin: str, version: int, index: int, bytes: List[int]): Frame =
    compressedOn("ordinary", origin, version, index, bytes)

  action receiveLiteral = {
    nondet origin = ORIGINS.oneOf()
    nondet serializer = Set(99, 100).oneOf()
    nondet manifest = Set("s", "other").oneOf()
    nondet bytes = Set(VALID, INVALID).oneOf()
    receive(List(literal(origin, serializer, manifest, bytes)))
  }

  action receiveCompressed = {
    nondet origin = ORIGINS.oneOf()
    nondet stream = STREAMS.oneOf()
    nondet version = Set(1, 2, 255).oneOf()
    nondet index = Set(0, 1, 2).oneOf()
    nondet bytes = Set(VALID, INVALID).oneOf()
    receive(List(compressedOn(stream, origin, version, index, bytes)))
  }

  action receiveTwoInAChunk = {
    nondet origin = ORIGINS.oneOf()
    nondet bytes = Set(VALID, INVALID).oneOf()
    receive(List(literal(origin, 99, "s", bytes), literal("peer", 99, "s", List(67))))
  }

  action step = any { handshake, quarantine, receiveLiteral, receiveCompressed, receiveTwoInAChunk }

  // Nothing of a stranger, from before the handshake, or of a quarantined peer is delivered.
  val deliversOnlyAdmitted = observation.delivered != List() implies
    (readAdmitted and readFrames.select(frame => frame.origin == "peer") != List())
  // Every frame reaches the serializer unless its manifest is unknown, whoever sent it.
  val readsEveryFrame = length(observation.calls)
    + length(observation.dropped.select(reason => reason == "manifest")) == length(readFrames)
  val rejectsUndecodable = not(observation.delivered.indices().exists(i => observation.delivered.nth(i) == "rejected"))
  // Every accepted message is either delivered or refused, once.
  val handedOverOnce = length(observation.delivered) + length(observation.refused)
    == length(observation.calls) - length(observation.dropped.select(reason => reason == "payload"))
  // A message is refused only if its origin is not admitted, and as "quarantined" only if it is.
  val refusesForTheRightReason = and {
    (readAdmitted and readFrames.select(frame => frame.origin == "stranger") == List())
      implies observation.refused == List(),
    observation.refused.select(refused => refused.reason == "quarantined") != List() implies quarantined,
    observation.refused.select(refused => refused.reason == "unknown") != List() implies
      or { not(quarantined), readFrames.select(frame => frame.origin == "stranger") != List() },
  }
  val idsNeedAnAdmittedOrigin = and {
    length(readFrames) == 1,
    readFrames.select(frame => frame.index != LITERAL) != List(),
    or { not(readAdmitted), readFrames.select(frame => frame.origin == "stranger") != List() },
  } implies observation.calls == List()
  val idsNeedTheOrdinaryStream =
    readFrames.select(frame => frame.index != LITERAL and frame.stream != "ordinary") != List()
      implies observation.calls == List()
  val invariant = and {
    deliversOnlyAdmitted,
    readsEveryFrame,
    rejectsUndecodable,
    handedOverOnce,
    refusesForTheRightReason,
    idsNeedAnAdmittedOrigin,
    idsNeedTheOrdinaryStream,
  }

  action first(origin: str): bool = receive(List(literal(origin, 99, "s", VALID)))
  action broken(origin: str): bool = receive(List(literal(origin, 99, "s", INVALID)))

  run decodesBeforeTheHandshakeTest = init
    .then(first("peer")).expect(observation.refused == List({ message: "AB", reason: "unknown" }))
    .then(broken("peer")).expect(observation.dropped == List("payload"))
    .then(receive(List(compressed("peer", 1, 1, VALID)))).expect(observation.dropped == List("manifest"))
    .then(handshake).then(first("peer")).expect(observation.delivered == List("AB"))
    .then(first("stranger")).expect(length(observation.calls) == 1 and observation.delivered == List())

  run decodesOfAQuarantinedPeerTest = init.then(handshake)
    .then(receive(List(compressed("peer", 1, 1, VALID)))).expect(observation.delivered == List("AB"))
    .then(quarantine).then(first("peer"))
    .expect(observation.refused == List({ message: "AB", reason: "quarantined" }))
    .then(receive(List(compressed("peer", 1, 1, VALID)))).expect(observation.dropped == List("manifest"))
    .then(handshake).then(first("peer")).expect(observation.delivered == List())

  run continuesAfterADropTest = init.then(handshake)
    .then(receive(List(literal("peer", 99, "s", INVALID), literal("peer", 99, "s", List(67)))))
    .expect(observation.dropped == List("payload") and observation.delivered == List("C"))

  run resolvesOnTheOrdinaryStreamOnlyTest = init.then(handshake)
    .then(receive(List(compressedOn("control", "peer", 1, 1, VALID)))).expect(observation.dropped == List("manifest"))
    .then(receive(List(compressedOn("large", "peer", 1, 1, VALID)))).expect(observation.dropped == List("manifest"))
    .then(receive(List(compressedOn("ordinary", "peer", 1, 1, VALID)))).expect(observation.delivered == List("AB"))

  run bugChecksBeforeDeserializingTest =
    initChecksBeforeDeserializing.then(first("peer")).expect(not(readsEveryFrame))
  run bugDeliversBeforeHandshakeTest =
    initDeliversBeforeHandshake.then(first("peer")).expect(not(deliversOnlyAdmitted))
  run bugDeliversQuarantinedTest = initDeliversQuarantined
    .then(handshake).then(quarantine).then(first("peer")).expect(not(deliversOnlyAdmitted))
  run bugResolvesForAnyOriginTest = initResolvesForAnyOrigin
    .then(receive(List(compressed("stranger", 1, 1, VALID)))).expect(not(idsNeedAnAdmittedOrigin))
  run bugResolvesOnEveryStreamTest = initResolvesOnEveryStream.then(handshake)
    .then(receive(List(compressedOn("control", "peer", 1, 1, VALID)))).expect(not(idsNeedTheOrdinaryStream))
  run bugDeliversTwiceTest =
    initDeliversTwice.then(handshake).then(first("peer")).expect(not(handedOverOnce))
  run bugDeliversRejectedTest =
    initDeliversRejected.then(handshake).then(broken("peer")).expect(not(rejectsUndecodable))
  run bugIgnoresUnknownTest = initIgnoresUnknown.then(first("peer")).expect(not(handedOverOnce))
  run bugReportsQuarantinedAsUnknownTest = initReportsQuarantinedAsUnknown
    .then(handshake).then(quarantine).then(first("peer")).expect(not(refusesForTheRightReason))
  run bugStopsAfterDropTest = initStopsAfterDrop.then(handshake)
    .then(receive(List(literal("peer", 99, "s", INVALID), literal("peer", 99, "s", List(67)))))
    .expect(not(readsEveryFrame))
}
