// SPDX-License-Identifier: Apache-2.0
// spec-kind: interface
// spec-version: 0.2.0
//
// How `Decompression.gunzip` reads a gzipped payload chunk by chunk, and when it stops.
//
// - A read gives at most 4096 bytes, so a payload never expands to more than that beyond the maximum.
// - Exactly the maximum is accepted. One byte more fails, and nothing more is read.
// - A negative maximum applies no limit, which is the default.
// - A payload is given out only whole and with the checksum and the length that its trailer states.
// - The bytes of a member are counted before its trailer is read, so the limit is told before damage there.
// - Members that follow continue the payload. Anything else that follows is ignored.
//
// What the stream itself does is that of `java.util.zip.GZIPInputStream`, which Pekko reads from. It was
// observed by running the pekko-actor 2.0.0 of Maven Central on Java 21, 25 and 26. A member that follows
// and is cut in its data is left out, because these versions disagree on it.
//
// Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f
// impl: actor/src/main/scala/org/apache/pekko/serialization/Decompression.scala:33-80, actor/src/main/resources/reference.conf:900-911
// spec: actor-tests/src/test/scala/org/apache/pekko/serialization/DecompressionSpec.scala:41-102
// Differences: none.
module decompression_contract {
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/serialization/Decompression.scala:35
  pure val BUFFER_SIZE = 4096

  // fraktor-added: the settings that a walk may start with.
  pure val SETTINGS: Set[Setting] = Set(
    Unset, Bytes(-1), Bytes(0), Bytes(1), Bytes(4095), Bytes(4096), Bytes(4097), Bytes(10000), Bytes(10001),
  )

  // fraktor-added: the sizes of a first member. The last one is that of a bomb.
  pure val SIZES: Set[int] = Set(0, 1, 4096, 4097, 10000, 100000)

  // fraktor-added: how many bytes the stream may have ready for a read.
  pure val CHUNKS: Set[int] = Set(1, 4095, 4096)

  // fraktor-added: the damage of a first member.
  pure val DAMAGES: Set[Damage] = Set(
    Intact, WrongMagic, WrongMethod, CutHeader, CutData, WrongChecksum, WrongLength, CutTrailer,
  )

  // fraktor-added: what may follow the first member.
  pure val RESTS: Set[Rest] = Set(
    Nothing,
    Garbage,
    Another({ size: 0, damage: Intact }),
    Another({ size: 1, damage: Intact }),
    Another({ size: 4096, damage: Intact }),
    Another({ size: 1, damage: WrongMagic }),
    Another({ size: 1, damage: WrongMethod }),
    Another({ size: 1, damage: CutHeader }),
    Another({ size: 1, damage: WrongChecksum }),
    Another({ size: 1, damage: WrongLength }),
  )

  // `Unset` is the `unlimited` of the reference configuration.
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/resources/reference.conf:911
  type Setting = Unset | Bytes(int)

  // fraktor-added: what is wrong with a gzip member (RFC 1952), if anything.
  type Damage = Intact | WrongMagic | WrongMethod | CutHeader | CutData | WrongChecksum | WrongLength | CutTrailer

  // fraktor-added: `size` is the number of bytes that the member expands to.
  type Member = { size: int, damage: Damage }

  // fraktor-added: what follows the first member.
  type Rest = Nothing | Garbage | Another(Member)

  // fraktor-added: where the stream is.
  type Position = AtStart | InFirst | InRest

  // fraktor-added: why a stream cannot be read.
  type Cause = NotGzip | UnsupportedMethod | CorruptTrailer | EndOfStream

  // `Whole` is the payload, `TooLarge` the `NotSerializableException`, and `Broken` any other exception.
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/serialization/Decompression.scala:60-79
  type Outcome = Reading | Whole | TooLarge | Broken(Cause)

  // `total` counts the bytes that the reads gave. `max` and `total` are the variables of `gunzip`, and
  // `left` is what the current member still has.
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/serialization/Decompression.scala:60-69
  type State = {
    max: int,
    first: Member,
    rest: Rest,
    position: Position,
    left: int,
    total: int,
    outcome: Outcome,
  }

  // fraktor-added: the one state variable.
  var state: State

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/serialization/Decompression.scala:42-53
  pure def maximum(setting: Setting): int = match setting {
    | Unset => -1
    | Bytes(n) => n
  }

  // fraktor-added: a call of `gunzip` before its first read.
  pure def called(max: int, first: Member, rest: Rest): State =
    { max: max, first: first, rest: rest, position: AtStart, left: 0, total: 0, outcome: Reading }

  // Exactly the maximum is not above it.
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/serialization/Decompression.scala:69
  pure def exceeds(max: int, total: int): bool = max >= 0 and total > max

  // fraktor-added: what the header of a first member comes to, which is `Reading` when data follow.
  pure def headerOutcome(damage: Damage): Outcome = match damage {
    | WrongMagic => Broken(NotGzip)
    | WrongMethod => Broken(UnsupportedMethod)
    | CutHeader => Broken(EndOfStream)
    | _ => Reading
  }

  // fraktor-added: what the end of the data comes to, which is `Reading` when the trailer is right.
  pure def trailerOutcome(damage: Damage): Outcome = match damage {
    | WrongChecksum => Broken(CorruptTrailer)
    | WrongLength => Broken(CorruptTrailer)
    | CutData => Broken(EndOfStream)
    | CutTrailer => Broken(EndOfStream)
    | _ => Reading
  }

  // fraktor-added: the stream reads the first header.
  pure def enteredFirst(s: State): State =
    if (s.position != AtStart) s
    else { ...s, position: InFirst, left: s.first.size, outcome: headerOutcome(s.first.damage) }

  // fraktor-added: the stream looks behind a first member. Only the header tells whether a member follows.
  pure def enteredRest(s: State): State = match s.rest {
    | Another(member) =>
      if (headerOutcome(member.damage) == Reading) { ...s, position: InRest, left: member.size }
      else { ...s, outcome: Whole }
    | _ => { ...s, outcome: Whole }
  }

  // fraktor-added: the stream reads the trailer of a first member that has no data left.
  pure def leftFirst(s: State): State =
    if (s.outcome != Reading or s.position != InFirst or s.left > 0) s
    else {
      val outcome = trailerOutcome(s.first.damage)
      if (outcome != Reading) { ...s, outcome: outcome } else enteredRest(s)
    }

  // fraktor-added: the stream reads the trailer of a member that followed and has no data left.
  pure def leftRest(s: State): State =
    if (s.outcome != Reading or s.position != InRest or s.left > 0) s
    else {
      val outcome = match s.rest {
        | Another(member) => trailerOutcome(member.damage)
        | _ => Reading
      }
      { ...s, outcome: if (outcome != Reading) outcome else Whole }
    }

  // fraktor-added: the stream moves on to the next bytes of the payload, or to its end.
  pure def advanced(s: State): State = leftRest(leftFirst(enteredFirst(s)))

  // The body of the loop for a chunk of `n` bytes.
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/serialization/Decompression.scala:67-76
  pure def counted(s: State, n: int): State =
    if (exceeds(s.max, s.total + n)) { ...s, total: s.total + n, left: s.left - n, outcome: TooLarge }
    else { ...s, total: s.total + n, left: s.left - n }

  // fraktor-added: the smaller of two numbers.
  pure def smaller(a: int, b: int): int = if (a < b) a else b

  // One `in.read(buffer)`, for which the stream has at most `chunk` bytes ready, and what `gunzip` makes of it.
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/serialization/Decompression.scala:66-77
  pure def afterRead(s: State, chunk: int): State = {
    val after = advanced(s)
    if (after.outcome != Reading) after else counted(after, smaller(chunk, after.left))
  }

  // fraktor-added: the size of what follows the first member and belongs to the payload.
  pure def followingSize(rest: Rest): int = match rest {
    | Another(member) => if (headerOutcome(member.damage) == Reading) member.size else 0
    | _ => 0
  }

  // fraktor-added: whether a member with a wrong trailer follows.
  pure def followedByDamage(rest: Rest): bool = match rest {
    | Another(member) => trailerOutcome(member.damage) != Reading
    | _ => false
  }

  // fraktor-added: the same call with an intact first member, for the negative controls.
  pure def undamaged(s: State): State = { ...s, first: { ...s.first, damage: Intact } }

  // fraktor-added: a call with the given arguments.
  action calling(max: int, first: Member, rest: Rest): bool = state' = called(max, first, rest)

  // fraktor-added: a call with any of the given arguments.
  action started(settings: Set[Setting], sizes: Set[int], damages: Set[Damage], rests: Set[Rest]): bool = {
    nondet setting = settings.oneOf()
    nondet expanded = sizes.oneOf()
    nondet damage = damages.oneOf()
    nondet rest = rests.oneOf()
    calling(maximum(setting), { size: expanded, damage: damage }, rest)
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/serialization/Decompression.scala:60
  action init: bool = started(SETTINGS, SIZES, DAMAGES, RESTS)

  // fraktor-added: the walks of a replay that are about the limit.
  action initIntact: bool = started(SETTINGS, SIZES, Set(Intact), Set(Nothing))

  // fraktor-added: the walks of a replay that soon come to damage.
  action initDamaged: bool =
    started(Set(Unset), Set(0, 1), Set(WrongMagic, WrongChecksum, WrongLength), Set(Nothing))

  // fraktor-added: the walks of a replay that soon come behind the first member.
  action initFollowed: bool = started(Set(Unset), Set(0, 1), Set(Intact), RESTS.exclude(Set(Nothing)))

  // fraktor-added: the walks of a replay that soon come to garbage.
  action initGarbage: bool = started(Set(Unset), Set(0, 1), Set(Intact), Set(Garbage))

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/serialization/Decompression.scala:66-77
  action readUpTo(chunk: int): bool = all {
    state.outcome == Reading,
    state' = afterRead(state, chunk),
  }

  // fraktor-added: a read of any size.
  action read: bool = {
    nondet chunk = CHUNKS.oneOf()
    readUpTo(chunk)
  }

  // Nothing more is read once `gunzip` has returned.
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/serialization/Decompression.scala:69-79
  action settled: bool = all {
    state.outcome != Reading,
    state' = state,
  }

  // fraktor-added: next-state relation of the model.
  action step: bool = any { read, settled }

  // fraktor-added: negative control, a payload of exactly the maximum fails.
  action mutantExactLimitFails: bool = {
    val after = afterRead(state, BUFFER_SIZE)
    all {
      state.outcome == Reading,
      after.outcome == Reading,
      after.total == after.max,
      state' = { ...after, outcome: TooLarge },
    }
  }

  // fraktor-added: negative control, one byte above the maximum is accepted.
  action mutantOneMorePasses: bool = {
    val after = afterRead(state, BUFFER_SIZE)
    all {
      state.outcome == Reading,
      after.outcome == TooLarge,
      after.total == after.max + 1,
      state' = { ...after, outcome: Reading },
    }
  }

  // fraktor-added: negative control, the limit is looked at only when the stream has ended.
  action mutantReadsOn: bool = {
    val after = afterRead(state, BUFFER_SIZE)
    all {
      state.outcome == Reading,
      after.outcome == TooLarge,
      after.left > 0,
      state' = { ...after, outcome: Reading },
    }
  }

  // fraktor-added: negative control, one read takes the whole member.
  action mutantUnboundedRead: bool = {
    val after = advanced(state)
    all {
      state.outcome == Reading,
      after.outcome == Reading,
      after.left > BUFFER_SIZE,
      exceeds(after.max, after.total + BUFFER_SIZE),
      state' = counted(after, after.left),
    }
  }

  // fraktor-added: negative control, any two bytes begin a member.
  action mutantIgnoresMagic: bool = all {
    state.outcome == Reading,
    state.position == AtStart,
    state.first.damage == WrongMagic,
    state' = { ...afterRead(undamaged(state), BUFFER_SIZE), first: state.first },
  }

  // fraktor-added: negative control, a trailer with this damage is taken for a right one.
  action mutantTrailer(damage: Damage): bool = {
    val after = afterRead(state, BUFFER_SIZE)
    all {
      state.outcome == Reading,
      state.first.damage == damage,
      after.outcome == Broken(CorruptTrailer),
      state' = { ...afterRead(undamaged(state), BUFFER_SIZE), first: state.first },
    }
  }

  // fraktor-added: negative control, the checksum is not compared.
  action mutantIgnoresChecksum: bool = mutantTrailer(WrongChecksum)

  // fraktor-added: negative control, the length is not compared.
  action mutantIgnoresLength: bool = mutantTrailer(WrongLength)

  // fraktor-added: negative control, bytes that are no member are an error behind one.
  action mutantRejectsGarbage: bool = all {
    state.outcome == Reading,
    state.rest == Garbage,
    afterRead(state, BUFFER_SIZE).outcome == Whole,
    state' = { ...afterRead(state, BUFFER_SIZE), outcome: Broken(NotGzip) },
  }

  // fraktor-added: negative control, the payload ends with the first member.
  action mutantStopsAfterFirst: bool = {
    val after = afterRead(state, BUFFER_SIZE)
    all {
      state.outcome == Reading,
      state.position == InFirst,
      after.position == InRest,
      after.total > state.total,
      state' = { ...state, outcome: Whole },
    }
  }

  // fraktor-added: the walks that a negative control is in.
  action mutantStepExactLimitFails: bool = any { step, mutantExactLimitFails }

  // fraktor-added: the walks that a negative control is in.
  action mutantStepOneMorePasses: bool = any { step, mutantOneMorePasses }

  // fraktor-added: the walks that a negative control is in.
  action mutantStepReadsOn: bool = any { step, mutantReadsOn }

  // fraktor-added: the walks that a negative control is in.
  action mutantStepUnboundedRead: bool = any { step, mutantUnboundedRead }

  // fraktor-added: the walks that a negative control is in.
  action mutantStepIgnoresMagic: bool = any { step, mutantIgnoresMagic }

  // fraktor-added: the walks that a negative control is in.
  action mutantStepIgnoresChecksum: bool = any { step, mutantIgnoresChecksum }

  // fraktor-added: the walks that a negative control is in.
  action mutantStepIgnoresLength: bool = any { step, mutantIgnoresLength }

  // fraktor-added: the walks that a negative control is in.
  action mutantStepRejectsGarbage: bool = any { step, mutantRejectsGarbage }

  // fraktor-added: the walks that a negative control is in.
  action mutantStepStopsAfterFirst: bool = any { step, mutantStopsAfterFirst }

  // Whatever is still read or given out is within the maximum.
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor-tests/src/test/scala/org/apache/pekko/serialization/DecompressionSpec.scala:51-56
  val nothingAboveTheLimit: bool =
    (state.max >= 0 and (state.outcome == Reading or state.outcome == Whole)) implies state.total <= state.max

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor-tests/src/test/scala/org/apache/pekko/serialization/DecompressionSpec.scala:46-49
  val onlyMoreThanTheLimitFails: bool = state.outcome == TooLarge implies state.total > state.max

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor-tests/src/test/scala/org/apache/pekko/serialization/DecompressionSpec.scala:74-78
  val negativeIsUnlimited: bool = state.max < 0 implies state.outcome != TooLarge

  // A bomb is not decompressed to its end.
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor-tests/src/test/scala/org/apache/pekko/serialization/DecompressionSpec.scala:64-72
  val stopsJustPastTheLimit: bool = state.max >= 0 implies state.total <= state.max + BUFFER_SIZE

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor-tests/src/test/scala/org/apache/pekko/serialization/DecompressionSpec.scala:41-44
  val payloadIsWhole: bool =
    state.outcome == Whole implies state.total == state.first.size + followingSize(state.rest)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/serialization/Decompression.scala:61
  val damageIsNoPayload: bool =
    state.outcome == Whole implies (state.first.damage == Intact and not(followedByDamage(state.rest)))

  // What follows an intact member never keeps its payload from being read, unless it is a member itself.
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/serialization/Decompression.scala:61
  val garbageIsIgnored: bool =
    (state.first.damage == Intact and not(followedByDamage(state.rest))) implies
      state.outcome.in(Set(Reading, Whole, TooLarge))

  // fraktor-added: every rule of the contract.
  val invariant: bool = and {
    nothingAboveTheLimit,
    onlyMoreThanTheLimitFails,
    negativeIsUnlimited,
    stopsJustPastTheLimit,
    payloadIsWhole,
    damageIsNoPayload,
    garbageIsIgnored,
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor-tests/src/test/scala/org/apache/pekko/serialization/DecompressionSpec.scala:46-49
  run exactlyTheLimitTest = calling(4096, { size: 4096, damage: Intact }, Nothing)
    .then(readUpTo(BUFFER_SIZE))
    .then(readUpTo(BUFFER_SIZE))
    .expect(invariant and state.outcome == Whole and state.total == 4096)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor-tests/src/test/scala/org/apache/pekko/serialization/DecompressionSpec.scala:51-56
  run oneByteOverTheLimitTest = calling(4096, { size: 4097, damage: Intact }, Nothing)
    .then(readUpTo(BUFFER_SIZE))
    .then(readUpTo(BUFFER_SIZE))
    .expect(invariant and state.outcome == TooLarge and state.total == 4097)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor-tests/src/test/scala/org/apache/pekko/serialization/DecompressionSpec.scala:64-72
  run bombTest = calling(1, { size: 100000, damage: Intact }, Nothing)
    .then(readUpTo(BUFFER_SIZE))
    .expect(invariant and state.outcome == TooLarge and state.total == BUFFER_SIZE)
    .then(settled)
    .expect(state.total == BUFFER_SIZE)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor-tests/src/test/scala/org/apache/pekko/serialization/DecompressionSpec.scala:74-82
  run unlimitedByDefaultTest = calling(maximum(Unset), { size: 4097, damage: Intact }, Nothing)
    .then(readUpTo(BUFFER_SIZE))
    .then(readUpTo(BUFFER_SIZE))
    .then(readUpTo(BUFFER_SIZE))
    .expect(invariant and state.outcome == Whole and state.total == 4097)

  // fraktor-added: above the limit, the limit is told and not the wrong checksum.
  run limitBeforeTrailerTest = calling(4095, { size: 4096, damage: WrongChecksum }, Nothing)
    .then(readUpTo(BUFFER_SIZE))
    .expect(invariant and state.outcome == TooLarge)

  // fraktor-added: at the limit, the wrong checksum is told.
  run trailerAtTheLimitTest = calling(4096, { size: 4096, damage: WrongChecksum }, Nothing)
    .then(readUpTo(BUFFER_SIZE))
    .then(readUpTo(BUFFER_SIZE))
    .expect(invariant and state.outcome == Broken(CorruptTrailer))

  // fraktor-added: two members, with their bytes counted together.
  run membersAreOnePayloadTest = calling(4096, { size: 1, damage: Intact }, Another({ size: 4096, damage: Intact }))
    .then(readUpTo(BUFFER_SIZE))
    .then(readUpTo(BUFFER_SIZE))
    .expect(invariant and state.outcome == TooLarge and state.total == 4097)

  // fraktor-added: garbage behind a member is no error.
  run garbageTest = calling(-1, { size: 1, damage: Intact }, Garbage)
    .then(readUpTo(BUFFER_SIZE))
    .then(readUpTo(BUFFER_SIZE))
    .expect(invariant and state.outcome == Whole)

  // fraktor-added: the negative control breaks the contract.
  run mutantOneMorePassesTest = calling(4096, { size: 4097, damage: Intact }, Nothing)
    .then(readUpTo(BUFFER_SIZE))
    .then(mutantOneMorePasses)
    .expect(not(nothingAboveTheLimit))

  // fraktor-added: the negative control breaks the contract.
  run mutantExactLimitFailsTest = calling(4096, { size: 4096, damage: Intact }, Nothing)
    .then(mutantExactLimitFails)
    .expect(not(onlyMoreThanTheLimitFails))

  // fraktor-added: the negative control breaks the contract.
  run mutantReadsOnTest = calling(1, { size: 10000, damage: Intact }, Nothing)
    .then(mutantReadsOn)
    .expect(not(nothingAboveTheLimit))

  // fraktor-added: the negative control breaks the contract.
  run mutantUnboundedReadTest = calling(1, { size: 100000, damage: Intact }, Nothing)
    .then(mutantUnboundedRead)
    .expect(not(stopsJustPastTheLimit))

  // fraktor-added: the negative control breaks the contract.
  run mutantIgnoresMagicTest = calling(-1, { size: 0, damage: WrongMagic }, Nothing)
    .then(mutantIgnoresMagic)
    .expect(not(damageIsNoPayload))

  // fraktor-added: the negative control breaks the contract.
  run mutantIgnoresChecksumTest = calling(-1, { size: 1, damage: WrongChecksum }, Nothing)
    .then(readUpTo(BUFFER_SIZE))
    .then(mutantIgnoresChecksum)
    .expect(not(damageIsNoPayload))

  // fraktor-added: the negative control breaks the contract.
  run mutantIgnoresLengthTest = calling(-1, { size: 1, damage: WrongLength }, Nothing)
    .then(readUpTo(BUFFER_SIZE))
    .then(mutantIgnoresLength)
    .expect(not(damageIsNoPayload))

  // fraktor-added: the negative control breaks the contract.
  run mutantRejectsGarbageTest = calling(-1, { size: 1, damage: Intact }, Garbage)
    .then(readUpTo(BUFFER_SIZE))
    .then(mutantRejectsGarbage)
    .expect(not(garbageIsIgnored))

  // fraktor-added: the negative control breaks the contract.
  run mutantStopsAfterFirstTest = calling(-1, { size: 1, damage: Intact }, Another({ size: 1, damage: Intact }))
    .then(readUpTo(BUFFER_SIZE))
    .then(mutantStopsAfterFirst)
    .expect(not(payloadIsWhole))
}
