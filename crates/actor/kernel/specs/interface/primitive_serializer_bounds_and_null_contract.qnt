// SPDX-License-Identifier: Apache-2.0
// spec-kind: interface
// Pure stateless decision rules for built-in serializer length boundaries
// (ArrayUnderflow vs BufferUnderflow), Boolean flag bytes, and null-message
// handling across Long, Int, Boolean, String, ByteString, and ByteArray.
module primitive_serializer_bounds_and_null {
  type FixedSerializer = LongSer | IntSer | BoolSer
  type BuiltinSerializer =
    | LongNull
    | IntNull
    | BoolNull
    | StringNull
    | ByteStringNull
    | ByteArrayNull
  type Carrier = ArrayCarrier | BufferCarrier
  type CheckKind = IdleCheck | FixedDecode | NullEncode
  type Outcome =
    | Ok
    | OkZero
    | OkEmpty
    | ArrayUnderflow
    | BufferUnderflow
    | IllegalArgument
    | NullPointer

  type CheckRecord = {
    kind: CheckKind,
    fixedSer: FixedSerializer,
    nullSer: BuiltinSerializer,
    carrier: Carrier,
    len: int,
    firstByte: int,
    outcome: Outcome,
  }

  var lastCheck: CheckRecord

  pure def requiredWidth(ser: FixedSerializer): int =
    match ser {
      | LongSer => 8
      | IntSer => 4
      | BoolSer => 1
    }

  pure def decodeFixed(ser: FixedSerializer, carrier: Carrier, len: int, firstByte: int): Outcome =
    if (len < requiredWidth(ser))
      match carrier {
        | ArrayCarrier => ArrayUnderflow
        | BufferCarrier => BufferUnderflow
      }
    else if (ser == BoolSer)
      if (firstByte == 0 or firstByte == 1) Ok else IllegalArgument
    else
      Ok

  pure def encodeNull(ser: BuiltinSerializer, _carrier: Carrier): Outcome =
    match ser {
      | LongNull => OkZero
      | IntNull => OkZero
      | ByteArrayNull => OkEmpty
      | StringNull => NullPointer
      | ByteStringNull => NullPointer
      | BoolNull => IllegalArgument
    }

  action init = lastCheck' = {
    kind: IdleCheck,
    fixedSer: BoolSer,
    nullSer: BoolNull,
    carrier: ArrayCarrier,
    len: 0,
    firstByte: 0,
    outcome: Ok,
  }

  action checkFixedDecode(ser: FixedSerializer, carrier: Carrier, len: int, firstByte: int): bool =
    lastCheck' = {
      kind: FixedDecode,
      fixedSer: ser,
      nullSer: BoolNull,
      carrier: carrier,
      len: len,
      firstByte: firstByte,
      outcome: decodeFixed(ser, carrier, len, firstByte),
    }

  action checkNullEncode(ser: BuiltinSerializer, carrier: Carrier): bool =
    lastCheck' = {
      kind: NullEncode,
      fixedSer: BoolSer,
      nullSer: ser,
      carrier: carrier,
      len: 0,
      firstByte: 0,
      outcome: encodeNull(ser, carrier),
    }

  action idle = lastCheck' = lastCheck

  action step = any {
    {
      nondet ser = Set(LongSer, IntSer, BoolSer).oneOf()
      nondet carrier = Set(ArrayCarrier, BufferCarrier).oneOf()
      nondet len = Set(0, 1, 3, 4, 7, 8, 9).oneOf()
      nondet firstByte = Set(0, 1, 2, 128, 255).oneOf()
      checkFixedDecode(ser, carrier, len, firstByte)
    },
    {
      nondet ser = Set(LongNull, IntNull, BoolNull, StringNull, ByteStringNull, ByteArrayNull).oneOf()
      nondet carrier = Set(ArrayCarrier, BufferCarrier).oneOf()
      checkNullEncode(ser, carrier)
    },
    idle,
  }

  val arrayUnderflowDistinctFromBuffer =
    (lastCheck.kind == FixedDecode and lastCheck.len < requiredWidth(lastCheck.fixedSer)) implies (
      (lastCheck.carrier == ArrayCarrier implies lastCheck.outcome == ArrayUnderflow) and
      (lastCheck.carrier == BufferCarrier implies lastCheck.outcome == BufferUnderflow)
    )

  val booleanOnlyZeroOrOne =
    (lastCheck.kind == FixedDecode and lastCheck.fixedSer == BoolSer and lastCheck.len >= 1) implies (
      ((lastCheck.firstByte == 0 or lastCheck.firstByte == 1) implies lastCheck.outcome == Ok) and
      ((lastCheck.firstByte != 0 and lastCheck.firstByte != 1) implies lastCheck.outcome == IllegalArgument)
    )

  val nullHandlingMatchesContract =
    (lastCheck.kind == NullEncode) implies (
      ((lastCheck.nullSer == LongNull or lastCheck.nullSer == IntNull) implies lastCheck.outcome == OkZero) and
      (lastCheck.nullSer == ByteArrayNull implies lastCheck.outcome == OkEmpty) and
      ((lastCheck.nullSer == StringNull or lastCheck.nullSer == ByteStringNull) implies lastCheck.outcome == NullPointer) and
      (lastCheck.nullSer == BoolNull implies lastCheck.outcome == IllegalArgument)
    )

  val invariant = all {
    arrayUnderflowDistinctFromBuffer,
    booleanOnlyZeroOrOne,
    nullHandlingMatchesContract,
  }

  action mutantShortArrayAsBufferUnderflow =
    lastCheck' = {
      kind: FixedDecode,
      fixedSer: LongSer,
      nullSer: BoolNull,
      carrier: ArrayCarrier,
      len: 7,
      firstByte: 0,
      outcome: BufferUnderflow,
    }

  action mutantLenientBooleanFlag =
    lastCheck' = {
      kind: FixedDecode,
      fixedSer: BoolSer,
      nullSer: BoolNull,
      carrier: ArrayCarrier,
      len: 1,
      firstByte: 3,
      outcome: Ok,
    }

  action mutantNullStringAsEmpty =
    lastCheck' = {
      kind: NullEncode,
      fixedSer: BoolSer,
      nullSer: StringNull,
      carrier: ArrayCarrier,
      len: 0,
      firstByte: 0,
      outcome: OkEmpty,
    }

  run shortArrayReturnsArrayUnderflowTest =
    init
      .then(checkFixedDecode(LongSer, ArrayCarrier, 7, 0))
      .expect(lastCheck.outcome == ArrayUnderflow and invariant)
      .then(checkFixedDecode(IntSer, ArrayCarrier, 3, 0))
      .expect(lastCheck.outcome == ArrayUnderflow and invariant)
      .then(checkFixedDecode(BoolSer, ArrayCarrier, 0, 0))
      .expect(lastCheck.outcome == ArrayUnderflow and invariant)
      .then(checkFixedDecode(LongSer, BufferCarrier, 7, 0))
      .expect(lastCheck.outcome == BufferUnderflow and invariant)
      .then(checkFixedDecode(LongSer, ArrayCarrier, 8, 0))
      .expect(lastCheck.outcome == Ok and invariant)
      .then(checkFixedDecode(IntSer, ArrayCarrier, 5, 0))
      .expect(lastCheck.outcome == Ok and invariant)

  run booleanFlagByteBoundaryTest =
    init
      .then(checkFixedDecode(BoolSer, ArrayCarrier, 1, 0))
      .expect(lastCheck.outcome == Ok and invariant)
      .then(checkFixedDecode(BoolSer, ArrayCarrier, 1, 1))
      .expect(lastCheck.outcome == Ok and invariant)
      .then(checkFixedDecode(BoolSer, ArrayCarrier, 1, 2))
      .expect(lastCheck.outcome == IllegalArgument and invariant)
      .then(checkFixedDecode(BoolSer, BufferCarrier, 1, 128))
      .expect(lastCheck.outcome == IllegalArgument and invariant)
      .then(checkFixedDecode(BoolSer, BufferCarrier, 1, 255))
      .expect(lastCheck.outcome == IllegalArgument and invariant)

  run nullEncodingBySerializerTest =
    init
      .then(checkNullEncode(LongNull, ArrayCarrier))
      .expect(lastCheck.outcome == OkZero and invariant)
      .then(checkNullEncode(IntNull, BufferCarrier))
      .expect(lastCheck.outcome == OkZero and invariant)
      .then(checkNullEncode(ByteArrayNull, BufferCarrier))
      .expect(lastCheck.outcome == OkEmpty and invariant)
      .then(checkNullEncode(StringNull, ArrayCarrier))
      .expect(lastCheck.outcome == NullPointer and invariant)
      .then(checkNullEncode(ByteStringNull, BufferCarrier))
      .expect(lastCheck.outcome == NullPointer and invariant)
      .then(checkNullEncode(BoolNull, ArrayCarrier))
      .expect(lastCheck.outcome == IllegalArgument and invariant)

  run mutantShortArrayAsBufferUnderflowTest =
    init
      .then(mutantShortArrayAsBufferUnderflow)
      .expect(not(arrayUnderflowDistinctFromBuffer) and not(invariant))

  run mutantLenientBooleanFlagTest =
    init
      .then(mutantLenientBooleanFlag)
      .expect(not(booleanOnlyZeroOrOne) and not(invariant))

  run mutantNullStringAsEmptyTest =
    init
      .then(mutantNullStringAsEmpty)
      .expect(not(nullHandlingMatchesContract) and not(invariant))
}
