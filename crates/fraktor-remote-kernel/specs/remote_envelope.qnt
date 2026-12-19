// SPDX-License-Identifier: Apache-2.0
// spec-kind: interface
module remote_envelope {
  // decoder.phase tracks envelope::DecoderPhase.
  // EnvelopeBufferPool.scala:94-116,421-579 and ArteryControlFormats.proto:24-57,75-91.
  // A rejected envelope is dropped and the next one is read (Codecs.scala:420-425,560-564).
  // The fixed header retains every byte. The payload projection keeps Protobuf wire keys
  // and nested required fields. Varint values, text bytes, and metadata bodies are opaque.
  type Header = {
    version: int, flags: int, actorTable: int, manifestTable: int,
    originUid: int, serializer: int, sender: int, recipient: int, manifest: int,
  }
  type Fields = { outer: Set[int], from: Set[int], fromAddress: Set[int], to: Set[int] }
  type Payload = Opaque | Proto(Fields)
  type Wire = {
    fixed: List[int], available: int, metadataWidth: int, literalWidth: int, longestLiteral: int,
    manifest: str, payload: Payload,
  }
  type Phase = Idle | Decoding | Publishing | Stopped
  type Result = Unread | Rejected | Decoded(Header)
  type Decoder = { phase: Phase, ownsBuffer: bool, inCallback: bool, wire: Wire, result: Result }
  type BufferView = { bytes: List[int], cursor: int }

  var decoder: Decoder

  pure val fixedWidth = 28
  pure val highestVersion = 0
  pure val arterySerializer = 17
  pure val wordRange = 4294967296
  // EnvelopeBufferPool.scala:528-536 reads a literal length with the signed getShort.
  pure val longestReadableLiteral = 32767

  pure def word32(bits: int): List[int] =
    List(bits % 256, (bits / 256) % 256, (bits / 65536) % 256, (bits / 16777216) % 256)

  pure def read32(bytes: List[int], offset: int): int =
    bytes.nth(offset) + 256 * bytes.nth(offset + 1) +
      65536 * bytes.nth(offset + 2) + 16777216 * bytes.nth(offset + 3)

  pure def encodeFixed(h: Header): List[int] =
    List(h.version, h.flags, h.actorTable, h.manifestTable)
      .concat(word32(h.originUid)).concat(word32(h.originUid / wordRange))
      .concat(word32(h.serializer)).concat(word32(h.sender))
      .concat(word32(h.recipient)).concat(word32(h.manifest))

  pure def readFixed(bytes: List[int]): Header = {
    version: bytes.nth(0), flags: bytes.nth(1),
    actorTable: bytes.nth(2), manifestTable: bytes.nth(3),
    originUid: read32(bytes, 4) + wordRange * read32(bytes, 8),
    serializer: read32(bytes, 12),
    sender: read32(bytes, 16), recipient: read32(bytes, 20), manifest: read32(bytes, 24),
  }

  pure def compressedTag(index: int): int = 4278190080 + index
  pure def isCompressed(tag: int): bool = tag / 16777216 != 0
  pure def compressedIndex(tag: int): int = tag % 65536
  pure def signedByte(byte: int): int = if (byte >= 128) byte - 256 else byte
  pure def payloadOffset(wire: Wire): int =
    fixedWidth + (if (wire.fixed.nth(1) % 2 == 1) 4 + wire.metadataWidth else 0) + wire.literalWidth

  pure def lengthDelimited(number: int): int = 8 * number + 2
  pure def varint(number: int): int = 8 * number
  pure def protobufWord(raw: int): int = raw % wordRange
  pure def readableDelimitedLength(raw: int, remaining: int): bool = {
    val fieldBytes = protobufWord(raw)
    fieldBytes < wordRange / 2 and fieldBytes <= remaining
  }
  pure val addressKeys = Set(lengthDelimited(1), lengthDelimited(2), lengthDelimited(3), varint(4))
  pure val uniqueAddressKeys = Set(lengthDelimited(1), varint(2))
  pure val addressKey = lengthDelimited(1)
  pure def requiredOuter(manifest: str): Set[int] =
    if (manifest == "d") Set(addressKey, lengthDelimited(2))
    else if (manifest == "e") Set(addressKey)
    else if (Set("f", "h").contains(manifest)) Set(addressKey, varint(2), varint(3))
    else Set(addressKey, varint(2))

  pure def validPayload(h: Header, wire: Wire): bool =
    match wire.payload {
      | Opaque => h.serializer != arterySerializer
      | Proto(wireKeys) => and {
          h.serializer == arterySerializer,
          Set("d", "e", "f", "g", "h", "i").contains(wire.manifest),
          requiredOuter(wire.manifest).subseteq(wireKeys.outer),
          uniqueAddressKeys.subseteq(wireKeys.from),
          addressKeys.subseteq(wireKeys.fromAddress),
          wire.manifest != "d" or addressKeys.subseteq(wireKeys.to),
        }
    }

  pure val exampleHeader = {
    version: 0, flags: 0, actorTable: 127, manifestTable: 255,
    originUid: 578437695752307201, serializer: 258,
    sender: compressedTag(7), recipient: 28, manifest: 33,
  }
  pure val exampleWire = {
    fixed: encodeFixed(exampleHeader), available: 39, metadataWidth: 0, literalWidth: 8, longestLiteral: 3,
    manifest: "app", payload: Opaque,
  }
  pure val controlHeader = {
    ...exampleHeader, actorTable: 0, manifestTable: 0, serializer: arterySerializer,
    sender: 28, recipient: 30, manifest: 32,
  }
  pure val request = {
    outer: Set(10, 18), from: Set(10, 16), fromAddress: Set(10, 18, 26, 32), to: Set(10, 18, 26, 32),
  }
  pure def controlWire(manifest: str, wireKeys: Fields): Wire = {
    fixed: encodeFixed(controlHeader), available: 100, metadataWidth: 0, literalWidth: 7, longestLiteral: 1,
    manifest: manifest, payload: Proto(wireKeys),
  }
  // One conforming layout per shape of control message the decoder accepts, written as the
  // wire keys a sender emits (ArteryControlFormats.proto:29-57 under the manifests of
  // ArteryMessageSerializer.scala:37-42) rather than derived from `requiredOuter`.
  pure val conformingControlWires = Set(
    controlWire("d", request),
    controlWire("e", { ...request, outer: Set(10), to: Set() }),
    controlWire("f", { ...request, outer: Set(10, 16, 24, 34, 40) }),
    controlWire("i", { ...request, outer: Set(10, 16) }),
  )
  pure val shortWire = { ...exampleWire, available: 27 }
  pure val futureWire = { ...exampleWire, fixed: encodeFixed({ ...exampleHeader, version: 1 }) }
  pure val metadataWire = {
    ...exampleWire, fixed: encodeFixed({ ...exampleHeader, flags: 1, recipient: 35, manifest: 40 }),
    available: 46, metadataWidth: 3,
  }
  pure val invalidRequest = controlWire("d", { ...request, outer: Set(10, 16) })
  pure val longLiteralWire = {
    ...exampleWire, fixed: encodeFixed({ ...exampleHeader, manifest: compressedTag(1) }),
    available: 32801, literalWidth: 32770, longestLiteral: 32768,
  }
  pure val maxLiteralWire = { ...longLiteralWire, available: 32800, literalWidth: 32769, longestLiteral: 32767 }

  pure def readableFixed(wire: Wire): bool =
    wire.available >= fixedWidth and signedByte(wire.fixed.nth(0)) <= highestVersion

  pure def readableLiterals(wire: Wire): bool = wire.longestLiteral <= longestReadableLiteral

  pure def readableBody(wire: Wire): bool = payloadOffset(wire) <= wire.available and readableLiterals(wire)

  pure def copyBuffer(source: BufferView): BufferView =
    { bytes: source.bytes.slice(0, source.bytes.length()), cursor: source.cursor }

  action init = decoder' = {
    phase: Idle, ownsBuffer: false, inCallback: false, wire: exampleWire, result: Unread,
  }

  action acquire(wire: Wire): bool = all {
    decoder.phase == Idle,
    decoder' = { ...decoder, phase: Decoding, ownsBuffer: true, wire: wire, result: Unread },
  }

  action decodeWith(checkFixed: bool, checkPayload: bool, preserveUid: bool): bool = {
    val wire = decoder.wire
    val header = readFixed(wire.fixed)
    val decoded = if (preserveUid) header else { ...header, originUid: read32(wire.fixed, 4) }
    all {
      decoder.phase == Decoding,
      decoder' =
        if (checkFixed and not(readableFixed(wire)) or
            checkPayload and (not(readableBody(wire)) or not(validPayload(header, wire))))
          { ...decoder, phase: Idle, ownsBuffer: false, result: Rejected }
        else { ...decoder, phase: Publishing, inCallback: true, result: Decoded(decoded) },
    }
  }

  // The mutant that reads a literal length of 0x8000 or more as unsigned; only the negative
  // control uses it, so `step` keeps the decoder of `decodeWith`.
  action decodeIgnoringLiterals = {
    val wire = decoder.wire
    val header = readFixed(wire.fixed)
    all {
      decoder.phase == Decoding,
      decoder' =
        if (not(readableFixed(wire)) or payloadOffset(wire) > wire.available or not(validPayload(header, wire)))
          { ...decoder, phase: Idle, ownsBuffer: false, result: Rejected }
        else { ...decoder, phase: Publishing, inCallback: true, result: Decoded(header) },
    }
  }

  action decode = decodeWith(true, true, true)

  action finishDelivery = all {
    decoder.phase == Publishing,
    decoder' = { ...decoder, phase: Idle, ownsBuffer: false, inCallback: false },
  }

  action closeWith(release: bool): bool = all {
    decoder.phase != Stopped,
    decoder' = {
      ...decoder, phase: Stopped, inCallback: false,
      ownsBuffer: if (release) false else decoder.ownsBuffer,
    },
  }

  action closeDecoder = closeWith(true)

  action callbackInputWith(deferInput: bool, wire: Wire): bool = all {
    decoder.phase == Publishing,
    decoder' = if (deferInput) decoder else { ...decoder, phase: Decoding, wire: wire },
  }

  action callbackInput = callbackInputWith(true, exampleWire)

  action reopen = all { decoder.phase == Stopped, init }

  action step = any {
    {
      nondet wire = Set(exampleWire, metadataWire, shortWire, futureWire, invalidRequest,
        { ...metadataWire, available: 34 }).union(conformingControlWires).oneOf()
      acquire(wire)
    },
    decode,
    finishDelivery,
    closeDecoder,
    callbackInput,
    reopen,
  }

  val fixedHeaderAdmitted =
    match decoder.result {
      | Decoded(_) => readableFixed(decoder.wire)
      | _ => true
    }

  val fixedHeaderPreserved =
    match decoder.result {
      | Decoded(h) => h == readFixed(decoder.wire.fixed)
      | _ => true
    }

  val payloadAdmitted =
    match decoder.result {
      | Decoded(h) => readableBody(decoder.wire) and validPayload(h, decoder.wire)
      | _ => true
    }

  val conformingControlAccepted =
    decoder.result == Rejected implies not(conformingControlWires.contains(decoder.wire))

  val stoppedBufferReleased = decoder.phase == Stopped implies not(decoder.ownsBuffer)
  val callbackIsExclusive = decoder.inCallback implies decoder.phase == Publishing and decoder.ownsBuffer

  val invariant = and {
    fixedHeaderAdmitted, fixedHeaderPreserved, payloadAdmitted, conformingControlAccepted,
    stoppedBufferReleased, callbackIsExclusive,
  }

  action mutantFixedStep = any { step, decodeWith(false, false, true) }
  action mutantUidStep = any { step, decodeWith(true, true, false) }
  action mutantPayloadStep = any { step, decodeWith(true, false, true) }
  action mutantCloseStep = any { step, closeWith(false) }
  action mutantReentryStep = any { step, callbackInputWith(false, controlWire("d", request)) }
  // Signed literal lengths >= 0x8000 are explored in `remote_inbound_connection.qnt`'s `step`;
  // this mutant verifies `payloadAdmitted` on `EnvelopeDecoder` directly.
  action mutantNegativeLiteralStep = any {
    step, acquire(longLiteralWire), decodeIgnoringLiterals,
  }

  run fixedOffsetsAndMixedTagsTest =
    init.then(acquire(exampleWire)).then(decode).expect(and {
      decoder.result == Decoded(exampleHeader),
      decoder.wire.fixed == List(0, 0, 127, 255, 1, 2, 3, 4, 5, 6, 7, 8, 2, 1, 0, 0,
        7, 0, 0, 255, 28, 0, 0, 0, 33, 0, 0, 0),
      isCompressed(exampleHeader.sender),
      compressedIndex(exampleHeader.sender) == 7,
      not(isCompressed(exampleHeader.recipient)),
      payloadOffset(decoder.wire) == 36,
    })
      .then(finishDelivery).expect(not(decoder.ownsBuffer))

  run literalAndCompressedHeadersTest =
    {
      val literal = { ...exampleHeader, sender: 28, recipient: 30, manifest: 32 }
      val compressed = { ...exampleHeader, recipient: compressedTag(8), manifest: compressedTag(65535) }
      init.then(acquire({ ...exampleWire, fixed: encodeFixed(literal) }))
        .then(decode).expect(decoder.result == Decoded(literal))
        .then(finishDelivery)
        .then(acquire({ ...exampleWire, literalWidth: 0, fixed: encodeFixed(compressed) }))
        .then(decode).expect(decoder.result == Decoded(compressed) and payloadOffset(decoder.wire) == 28)
    }

  run metadataAndDeferredInputTest =
    init.then(acquire(metadataWire)).then(decode)
      .expect(payloadOffset(decoder.wire) == 43 and decoder.result == Decoded(readFixed(metadataWire.fixed)))
      .then(callbackInput).expect(decoder.wire == metadataWire and decoder.inCallback)
      .then(finishDelivery).expect(not(decoder.ownsBuffer))

  run bufferCopyTest = {
    val encoded = exampleWire.fixed.concat(List(3, 0, 65, 66, 67, 1, 0, 97, 7, 8, 9))
    val copied = copyBuffer({ bytes: encoded, cursor: 36 })
    copied.bytes.length() == 39 and copied.cursor == 36 and
      readFixed(copied.bytes) == exampleHeader and copied.bytes.slice(copied.cursor, 39) == List(7, 8, 9)
  }

  run rejectShortOrFutureHeaderTest =
    init.then(acquire(shortWire)).then(decode).expect(decoder.result == Rejected and not(decoder.ownsBuffer))
      .then(acquire(futureWire)).then(decode).expect(decoder.result == Rejected)

  run protobufControlLayoutsTest =
    init.then(acquire(controlWire("d", request))).then(decode).expect(decoder.result == Decoded(controlHeader))
      .then(finishDelivery)
      .then(acquire(controlWire("e", { ...request, outer: Set(10), to: Set() })))
      .then(decode).expect(decoder.result == Decoded(controlHeader))
      .then(finishDelivery)
      .then(acquire(controlWire("f", { ...request, outer: Set(10, 16, 24, 34, 40) })))
      .then(decode).expect(decoder.result == Decoded(controlHeader))
      .then(finishDelivery)
      .then(acquire(controlWire("i", { ...request, outer: Set(10, 16) })))
      .then(decode).expect(decoder.result == Decoded(controlHeader))

  run redundantControlFieldWidthsTest = {
    val tag = protobufWord(wordRange + 10)
    val wire = controlWire("e", { ...request, outer: Set(tag) })
    tag == lengthDelimited(1) and validPayload(controlHeader, wire) and
      protobufWord(wordRange + 1) == 1 and readableDelimitedLength(wordRange + 1, 1) and
      not(readableDelimitedLength(wordRange + 1, 0)) and not(readableDelimitedLength(wordRange / 2, wordRange)) and
      not(validPayload(controlHeader, controlWire("e", { ...request, outer: Set(protobufWord(wordRange)) })))
  }

  run rejectMalformedSectionsTest =
    init.then(acquire(invalidRequest)).then(decode).expect(decoder.result == Rejected)
      .then(acquire(controlWire("?", request))).then(decode).expect(decoder.result == Rejected)
      .then(acquire({ ...metadataWire, available: 34 })).then(decode).expect(decoder.result == Rejected)

  run rejectNegativeLiteralLengthTest =
    init.then(acquire(maxLiteralWire)).then(decode)
      .expect(decoder.result == Decoded(readFixed(maxLiteralWire.fixed)))
      .then(finishDelivery).then(acquire(longLiteralWire)).then(decode)
      .expect(decoder.result == Rejected and not(decoder.ownsBuffer))

  run closeInFlightTest =
    init.then(acquire(exampleWire)).then(closeDecoder)
      .expect(decoder.phase == Stopped and stoppedBufferReleased and decoder.result == Unread)
      .then(reopen).then(acquire(metadataWire)).then(decode)
      .then(closeDecoder).expect(stoppedBufferReleased and not(decoder.inCallback))

  run bugDecodeShortHeaderTest =
    init.then(acquire(shortWire)).then(decodeWith(false, false, true)).expect(not(fixedHeaderAdmitted))

  run bugTruncateOriginUidTest =
    init.then(acquire(exampleWire)).then(decodeWith(true, true, false)).expect(not(fixedHeaderPreserved))

  run bugDecodeWrongWireTypeTest =
    init.then(acquire(invalidRequest)).then(decodeWith(true, false, true)).expect(not(payloadAdmitted))

  run bugAcceptNegativeLiteralLengthTest =
    init.then(acquire(longLiteralWire)).then(decodeIgnoringLiterals).expect(not(payloadAdmitted))

  run bugKeepDecodeBufferTest =
    init.then(acquire(exampleWire)).then(closeWith(false)).expect(not(stoppedBufferReleased))

  run bugReplaceInputDuringCallbackTest =
    init.then(acquire(exampleWire)).then(decode).then(callbackInputWith(false, metadataWire))
      .expect(not(callbackIsExclusive))
}
