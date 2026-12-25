// SPDX-License-Identifier: Apache-2.0
// spec-kind: interface
//
// How a message finds its serializer on the way out, and what the receiver makes of the identifier and
// the manifest in the header (#2803).
//
// Apache Pekko v2.0.0:
//   - remote/src/main/scala/org/apache/pekko/remote/MessageSerializer.scala:81-103 (`send`: the bound
//     serializer gives the identifier, the manifest, and the bytes)
//   - .../remote/MessageSerializer.scala:105-113 and actor/src/main/scala/org/apache/pekko/serialization/
//     Serialization.scala:249-275 (`receive`: the identifier alone chooses the serializer; one that reads
//     a buffer gets the manifest and ignores it when it has none)
//   - .../remote/artery/Codecs.scala:175-209 (a message that cannot be serialized is dropped, and the
//     stream goes on), 693-711 (so is one that cannot be deserialized)
//   - actor/.../serialization/Serializer.scala:98-101 (no manifest for a serializer that needs none)
//   - actor/.../serialization/NestedDeserialization.scala:51-61 (the bound on nested payloads)
//   - remote/src/main/resources/reference.conf:30-97 (the bindings), 115-122 (the identifiers)
//   - specs: MiscMessageSerializerSpec.scala:153-192, NestedPayloadDepthSpec.scala:67-94,
//     MessageContainerSerializerSpec.scala:32-48, SystemMessageSerializationSpec.scala:47-73
module remote_message_serializer {
  type Header = { serializer: int, manifest: str }
  // What becomes of a message at the sender: it has a header, or the named step fails.
  type Kind = { header: Header, fails: str, nesting: int }

  pure val NO_HEADER: Header = { serializer: 0, manifest: "" }
  pure val MAXIMUM_NESTING = 32

  pure def sendable(serializer: int, manifest: str, nesting: int): Kind =
    { header: { serializer: serializer, manifest: manifest }, fails: "nothing", nesting: nesting }
  pure def failing(step: str): Kind = { header: NO_HEADER, fails: step, nesting: 1 }

  // The nesting of a message counts the message itself.
  pure val KINDS: str -> Kind = Map(
    "text" -> sendable(20, "", 1),
    "kill" -> sendable(16, "K", 1),
    "poisonPill" -> sendable(16, "P", 1),
    "selection" -> sendable(6, "", 2),
    "systemMessage" -> sendable(22, "", 1),
    "nested" -> sendable(16, "C", 32),
    "nestedTooDeep" -> sendable(16, "C", 33),
    "unbound" -> failing("binding"),
    "poolWithoutManifest" -> failing("manifest"),
    "addressWithoutHost" -> failing("bytes"),
    "oversizedText" -> failing("bytes")
  )

  // The message on the wire ("" for none), its header, and what has become of the messages so far.
  // `received` is the outcome of the last action: the delivered message, "refused", or "".
  type Wire = { message: str, header: Header, sent: int, dropped: int, received: str }

  var wire: Wire
  // The rule that the replayed walks of a negative control break; "none" otherwise.
  var mutant: str

  action initWith(broken: str): bool = all {
    mutant' = broken,
    wire' = { message: "", header: NO_HEADER, sent: 0, dropped: 0, received: "" },
  }
  action init = initWith("none")
  action initSendsTheUnserializable = initWith("sendsTheUnserializable")
  action initNamesEveryManifest = initWith("namesEveryManifest")
  action initIgnoresTheIdentifier = initWith("ignoresTheIdentifier")
  action initIgnoresTheManifest = initWith("ignoresTheManifest")
  action initNestsWithoutBound = initWith("nestsWithoutBound")

  pure def written(header: Header, broken: str): Header =
    if (broken == "namesEveryManifest" and header.manifest == "") { ...header, manifest: "C" } else header

  action send(name: str): bool = all {
    mutant' = mutant,
    wire.message == "",
    val kind = KINDS.get(name)
    wire' = if (kind.fails == "nothing" or mutant == "sendsTheUnserializable")
      { ...wire, message: name, header: written(kind.header, mutant), sent: wire.sent + 1, received: "" }
      else { ...wire, dropped: wire.dropped + 1, received: "" },
  }

  // The network may change a header, or the peer may run another version.
  pure def reads(header: Header, damage: str, broken: str): bool = or {
    damage == "nothing",
    damage == "identifier" and broken == "ignoresTheIdentifier",
    // Text has no manifest, and its serializer reads a buffer: the manifest is ignored.
    damage == "manifest" and (header.serializer == 20 or broken == "ignoresTheManifest"),
  }

  action receive(damage: str): bool = all {
    mutant' = mutant,
    wire.message != "",
    // Serializers 6 and 22 take no manifest, and Pekko tries to load a class of that name first. Class
    // names are not modelled.
    damage == "manifest" implies wire.header.serializer.in(Set(16, 20)),
    val nests = KINDS.get(wire.message).nesting <= MAXIMUM_NESTING or mutant == "nestsWithoutBound"
    wire' = {
      ...wire,
      message: "",
      header: NO_HEADER,
      received: if (nests and reads(wire.header, damage, mutant)) wire.message else "refused",
    },
  }

  action step = {
    nondet name = KINDS.keys().oneOf()
    nondet damage = Set("nothing", "identifier", "manifest").oneOf()
    any { send(name), receive(damage) }
  }

  val sendsOnlyTheSerializable = wire.message == "" or KINDS.get(wire.message).fails == "nothing"
  val headerIsThatOfTheBinding = wire.message == "" or wire.header == KINDS.get(wire.message).header
  val deliversOnlyWithinTheBound =
    wire.received.in(Set("", "refused")) or KINDS.get(wire.received).nesting <= MAXIMUM_NESTING
  val countsAreNatural = wire.sent >= 0 and wire.dropped >= 0
  val invariant =
    sendsOnlyTheSerializable and headerIsThatOfTheBinding and deliversOnlyWithinTheBound and countsAreNatural

  run roundTripTest =
    init.then(send("systemMessage")).expect(wire.header == { serializer: 22, manifest: "" })
      .then(receive("nothing")).expect(wire.received == "systemMessage")
      .then(send("kill")).expect(wire.header == { serializer: 16, manifest: "K" })
      .then(receive("nothing")).expect(wire.received == "kill" and wire.sent == 2)

  run failuresAreDroppedTest =
    init.then(send("unbound")).then(send("poolWithoutManifest")).then(send("addressWithoutHost"))
      .then(send("oversizedText")).expect(wire.dropped == 4 and wire.sent == 0)
      .then(send("text")).expect(wire.message == "text")

  run damagedHeaderTest =
    init.then(send("kill")).then(receive("identifier")).expect(wire.received == "refused")
      .then(send("kill")).then(receive("manifest")).expect(wire.received == "refused")
      .then(send("text")).then(receive("manifest")).expect(wire.received == "text")

  run nestingBoundTest =
    init.then(send("nested")).then(receive("nothing")).expect(wire.received == "nested")
      .then(send("nestedTooDeep")).then(receive("nothing")).expect(wire.received == "refused")
}
