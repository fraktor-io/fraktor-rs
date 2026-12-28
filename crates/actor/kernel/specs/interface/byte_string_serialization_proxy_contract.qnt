// SPDX-License-Identifier: Apache-2.0
// spec-kind: interface
// spec-version: 0.2.0
//
// The serialized form of a byte string: what is written, what is read back, and which input is refused.
//
// Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f
// impl: actor/src/main/scala/org/apache/pekko/util/ByteString.scala:2150-2178, actor/src/main/scala/org/apache/pekko/util/ByteString.scala:1051-1066
// spec: actor-tests/src/test/scala/org/apache/pekko/util/ByteStringSpec.scala:2461-2526
// Differences: none.
module byte_string_serialization_proxy_contract {
  // fraktor-added: `Int.MaxValue`, a length that no input of the model holds.
  pure val LARGEST_LENGTH = 2147483647

  // fraktor-added: three fragments of two bytes with their lengths, their number and the identity take 23 bytes. Two more are left over.
  pure val LARGEST_INPUT = 25

  // fraktor-added: every identity of Pekko, its two neighbours, and the two ends of a `Byte`.
  pure val IDENTITIES: Set[int] = Set(-128, -1, 0, 1, 2, 3, 4, 127)

  // fraktor-added: a negative number of fragments, and each one up to three.
  pure val COUNTS: Set[int] = Set(-1, 0, 1, 2, 3)

  // fraktor-added: lengths that an input can name.
  pure val LENGTHS: Set[int] = Set(-1, 0, 1, 2, LARGEST_LENGTH)

  // fraktor-added: lengths of the fragments that a byte string is built from.
  pure val BUILT_LENGTHS: Set[int] = Set(0, 1, 2)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/util/ByteString.scala:2165-2172
  type Answer = NotRead | Reading | InvalidIdentity | EndOfStream | NegativeLength | EmptyFirstFragment | Restored

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/util/ByteString.scala:172-177
  type Reader = { position: int, fragments: int, bytes: int, answer: Answer }

  // fraktor-added: the input, or the bytes that were written, and what reading them gives. `fragments` counts the fragments that hold bytes.
  type State = {
    identity: int, count: int, first: int, second: int, third: int, inputSize: int,
    fragments: int, bytes: int, answer: Answer,
  }

  // fraktor-added: the one state variable.
  var state: State

  // fraktor-added: nothing is written or read yet.
  pure val initial: State = {
    identity: 0, count: 0, first: 0, second: 0, third: 0, inputSize: 0, fragments: 0, bytes: 0, answer: NotRead,
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/util/ByteString.scala:2165-2172
  pure def isKnown(identity: int): bool =
    or { identity == 0, identity == 1, identity == 2, identity == 3 }

  // The number that `ByteStrings` reads, two for `ByteString2`, and one for the two others.
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/util/ByteString.scala:1049-1110
  pure def fragmentsNamed(identity: int, count: int): int =
    if (identity == 2) count else if (identity == 3) 2 else 1

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/util/ByteString.scala:2157-2160
  pure def afterIdentity(identity: int, inputSize: int): Reader = {
    val answer =
      if (inputSize < 1) EndOfStream
      else if (not(isKnown(identity))) InvalidIdentity
      else if (identity == 2 and inputSize < 5) EndOfStream
      else Reading
    { position: if (identity == 2) 5 else 1, fragments: 0, bytes: 0, answer: answer }
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/util/ByteString.scala:172-177
  pure def lengthAnswer(len: int, remaining: int): Answer =
    if (len < 0) NegativeLength else if (len > remaining) EndOfStream else Reading

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/util/ByteString.scala:172-177
  pure def afterFragment(r: Reader, isNamed: bool, len: int, inputSize: int): Reader =
    if (r.answer != Reading or not(isNamed)) r
    else if (inputSize < r.position + 4) { ...r, answer: EndOfStream }
    else if (lengthAnswer(len, inputSize - r.position - 4) != Reading)
      { ...r, answer: lengthAnswer(len, inputSize - r.position - 4) }
    else {
      position: r.position + 4 + len,
      fragments: if (len > 0) r.fragments + 1 else r.fragments,
      bytes: r.bytes + len,
      answer: Reading,
    }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/util/ByteString.scala:1545-1546
  pure def isRefused(number: int, first: int): bool = number > 2 and first == 0

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/util/ByteString.scala:1051-1066
  pure def readBack(identity: int, count: int, first: int, second: int, third: int, inputSize: int): State = {
    val number = fragmentsNamed(identity, count)
    val one = afterFragment(afterIdentity(identity, inputSize), number > 0, first, inputSize)
    val two = afterFragment(one, number > 1, second, inputSize)
    val end = afterFragment(two, number > 2, third, inputSize)
    val isWhole = end.answer == Reading and not(isRefused(number, first))
    {
      identity: identity, count: count, first: first, second: second, third: third, inputSize: inputSize,
      fragments: if (isWhole) end.fragments else 0,
      bytes: if (isWhole) end.bytes else 0,
      answer: if (end.answer != Reading) end.answer else if (isWhole) Restored else EmptyFirstFragment,
    }
  }

  // An empty byte string is a `ByteString1C`.
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/util/ByteString.scala:948-962
  pure def identityOf(fragments: int, isWholeArray: bool): int =
    if (fragments > 2) 2 else if (fragments == 2) 3 else if (fragments == 1 and not(isWholeArray)) 0 else 1

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/util/ByteString.scala:2150-2155
  pure def written(fragments: int, isWholeArray: bool, first: int, second: int, third: int): State = {
    val identity = identityOf(fragments, isWholeArray)
    val lengths = if (fragments == 0) 4 else 4 * fragments
    val inputSize = (if (identity == 2) 5 else 1) + lengths + first + second + third
    readBack(identity, fragments, first, second, third, inputSize)
  }

  // Empty fragments are gone before anything is written.
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/util/ByteString.scala:1085-1101
  pure def roundTripOf(isWholeArray: bool, a: int, b: int, c: int): State =
    if (a > 0 and b > 0 and c > 0) written(3, isWholeArray, a, b, c)
    else if (a > 0 and b > 0) written(2, isWholeArray, a, b, 0)
    else if (a > 0 and c > 0) written(2, isWholeArray, a, c, 0)
    else if (b > 0 and c > 0) written(2, isWholeArray, b, c, 0)
    else if (a + b + c > 0) written(1, isWholeArray, a + b + c, 0, 0)
    else written(0, isWholeArray, 0, 0, 0)

  // fraktor-added: nothing is written or read yet.
  action init: bool = state' = initial

  // The input is cut, or followed by bytes that belong to nothing, at `inputSize`.
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/util/ByteString.scala:2157-2160
  action read(identity: int, count: int, first: int, second: int, third: int, inputSize: int): bool =
    state' = readBack(identity, count, first, second, third, inputSize)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor-tests/src/test/scala/org/apache/pekko/util/ByteStringSpec.scala:2461-2526
  action roundTrip(isWholeArray: bool, first: int, second: int, third: int): bool =
    state' = roundTripOf(isWholeArray, first, second, third)

  // fraktor-added: an input that is read.
  action readAny: bool = {
    nondet identity = IDENTITIES.oneOf()
    nondet count = COUNTS.oneOf()
    nondet first = LENGTHS.oneOf()
    nondet second = LENGTHS.oneOf()
    nondet third = LENGTHS.oneOf()
    nondet inputSize = 0.to(LARGEST_INPUT).oneOf()
    read(identity, count, first, second, third, inputSize)
  }

  // fraktor-added: three fragments that may be empty, in an input that holds at least their lengths.
  action readThreeFragments: bool = {
    nondet identity = Set(2).oneOf()
    nondet count = Set(3).oneOf()
    nondet first = BUILT_LENGTHS.oneOf()
    nondet second = BUILT_LENGTHS.oneOf()
    nondet third = BUILT_LENGTHS.oneOf()
    nondet inputSize = 17.to(LARGEST_INPUT).oneOf()
    read(identity, count, first, second, third, inputSize)
  }

  // fraktor-added: a byte string that is written and read back.
  action roundTripAny: bool = {
    nondet isWholeArray = Set(true, false).oneOf()
    nondet first = BUILT_LENGTHS.oneOf()
    nondet second = BUILT_LENGTHS.oneOf()
    nondet third = BUILT_LENGTHS.oneOf()
    roundTrip(isWholeArray, first, second, third)
  }

  // fraktor-added: next-state relation of the model.
  action step: bool = any { readAny, readThreeFragments, roundTripAny }

  // fraktor-added: negative control, an identity that names no representation is read as one fragment.
  action mutantUnknownIdentity: bool = {
    nondet identity = Set(-128, -1, 4, 127).oneOf()
    state' = { ...readBack(1, 0, 2, 0, 0, 7), identity: identity }
  }

  // fraktor-added: negative control, a negative length is read as an empty fragment.
  action mutantNegativeLength: bool = {
    nondet identity = Set(0, 1).oneOf()
    state' = { ...readBack(identity, 0, 0, 0, 0, 7), first: -1 }
  }

  // fraktor-added: negative control, a length past the end takes the bytes that are there.
  action mutantLengthPastTheEnd: bool = {
    nondet first = Set(2, LARGEST_LENGTH).oneOf()
    state' = { ...readBack(1, 0, 1, 0, 0, 6), first: first }
  }

  // fraktor-added: negative control, an empty first fragment of three is left out.
  action mutantEmptyFirstFragment: bool = {
    nondet second = Set(1, 2).oneOf()
    state' = { ...readBack(2, 3, 0, second, 1, 25), answer: Restored, fragments: 2, bytes: second + 1 }
  }

  // fraktor-added: negative control, an empty fragment behind the first is refused as well.
  action mutantEmptyLaterFragment: bool = {
    nondet third = Set(0, 1).oneOf()
    state' = { ...readBack(2, 3, 1, 0, third, 25), answer: EmptyFirstFragment, fragments: 0, bytes: 0 }
  }

  // fraktor-added: negative control, a byte that is left over reaches the value.
  action mutantLeftOverByteRead: bool = {
    nondet identity = Set(0, 1).oneOf()
    state' = { ...readBack(identity, 0, 2, 0, 0, 8), bytes: 3 }
  }

  // fraktor-added: negative control, a byte that is left over makes the input invalid.
  action mutantLeftOverByteRefused: bool = {
    nondet identity = Set(0, 1).oneOf()
    state' = { ...readBack(identity, 0, 2, 0, 0, 8), answer: EndOfStream, fragments: 0, bytes: 0 }
  }

  // fraktor-added: negative control, a round trip loses the last byte.
  action mutantLostByte: bool = {
    nondet isWholeArray = Set(true).oneOf()
    nondet first = Set(1).oneOf()
    nondet second = Set(2).oneOf()
    nondet third = Set(2).oneOf()
    state' = { ...roundTripOf(isWholeArray, first, second, third), bytes: first + second + third - 1 }
  }

  // fraktor-added: negative control, a round trip joins the fragments.
  action mutantJoinedFragments: bool = {
    nondet isWholeArray = Set(true).oneOf()
    nondet first = Set(1).oneOf()
    nondet second = Set(2).oneOf()
    nondet third = Set(2).oneOf()
    state' = { ...roundTripOf(isWholeArray, first, second, third), fragments: 1 }
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/util/ByteString.scala:2165-2172
  val onlyKnownIdentities: bool = and {
    state.answer == InvalidIdentity implies not(isKnown(state.identity)),
    state.answer == Restored implies isKnown(state.identity),
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/util/ByteString.scala:172-177
  val negativeLengthRefused: bool = and {
    state.answer == NegativeLength implies or { state.first < 0, state.second < 0, state.third < 0 },
    state.answer == Restored implies or { state.first >= 0, fragmentsNamed(state.identity, state.count) < 1 },
    state.answer == Restored implies or { state.second >= 0, fragmentsNamed(state.identity, state.count) < 2 },
    state.answer == Restored implies or { state.third >= 0, fragmentsNamed(state.identity, state.count) < 3 },
  }

  // The bytes of the value are those of its fragments, however many are left over.
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/util/ByteString.scala:1057-1065
  val everyByteRestored: bool = {
    val number = fragmentsNamed(state.identity, state.count)
    val total =
      (if (number > 0) state.first else 0) + (if (number > 1) state.second else 0) + (if (number > 2) state.third else 0)
    state.answer == Restored implies and {
      state.bytes == total,
      state.fragments <= state.bytes,
      1 + total <= state.inputSize,
    }
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor-tests/src/test/scala/org/apache/pekko/util/ByteStringSpec.scala:2506-2526
  val fragmentsKept: bool = {
    val number = fragmentsNamed(state.identity, state.count)
    state.answer == Restored implies state.fragments ==
      (if (number > 0 and state.first > 0) 1 else 0) +
      (if (number > 1 and state.second > 0) 1 else 0) +
      (if (number > 2 and state.third > 0) 1 else 0)
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/util/ByteString.scala:1545-1546
  val onlyEmptyFirstRefused: bool = {
    val number = fragmentsNamed(state.identity, state.count)
    and {
      state.answer == EmptyFirstFragment implies number > 2 and state.first == 0,
      state.answer == Restored implies number <= 2 or state.first > 0,
    }
  }

  // Bytes behind the last fragment never make an input end too early.
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/util/ByteString.scala:172-177
  val endOnlyWhenBytesMiss: bool = {
    val number = fragmentsNamed(state.identity, state.count)
    val needed = (if (state.identity == 2) 5 else 1)
      + (if (number > 0) 4 + state.first else 0)
      + (if (number > 1) 4 + state.second else 0)
      + (if (number > 2) 4 + state.third else 0)
    state.answer == EndOfStream implies or {
      state.inputSize < needed, state.first < 0, state.second < 0, state.third < 0,
    }
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/util/ByteString.scala:2150-2178
  val invariant: bool = and {
    onlyKnownIdentities, negativeLengthRefused, everyByteRestored,
    fragmentsKept, onlyEmptyFirstRefused, endOnlyWhenBytesMiss,
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor-tests/src/test/scala/org/apache/pekko/util/ByteStringSpec.scala:2461-2526
  run roundTripTest = init
    .then(roundTrip(true, 0, 0, 0)).expect(state.identity == 1 and state.inputSize == 5 and state.answer == Restored and invariant)
    .then(roundTrip(false, 2, 0, 0)).expect(state.identity == 0 and state.inputSize == 7 and state.bytes == 2 and invariant)
    .then(roundTrip(true, 0, 2, 0)).expect(state.identity == 1 and state.fragments == 1 and state.bytes == 2 and invariant)
    .then(roundTrip(true, 2, 0, 1)).expect(state.identity == 3 and state.fragments == 2 and state.bytes == 3 and invariant)
    .then(roundTrip(true, 2, 2, 2)).expect(state.identity == 2 and state.inputSize == 23 and state.fragments == 3 and invariant)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/util/ByteString.scala:2165-2172
  run unknownIdentityTest = init
    .then(read(4, 0, 0, 0, 0, 5)).expect(state.answer == InvalidIdentity and invariant)
    .then(read(-1, 0, 0, 0, 0, 1)).expect(state.answer == InvalidIdentity and invariant)
    .then(read(4, 0, 0, 0, 0, 0)).expect(state.answer == EndOfStream and invariant)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/util/ByteString.scala:172-177
  run brokenLengthTest = init
    .then(read(1, 0, -1, 0, 0, 5)).expect(state.answer == NegativeLength and invariant)
    .then(read(1, 0, -1, 0, 0, 4)).expect(state.answer == EndOfStream and invariant)
    .then(read(0, 0, 2, 0, 0, 6)).expect(state.answer == EndOfStream and invariant)
    .then(read(3, 0, 1, LARGEST_LENGTH, 0, 25)).expect(state.answer == EndOfStream and invariant)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/util/ByteString.scala:1051-1066
  run fragmentCountTest = init
    .then(read(2, -1, 0, 0, 0, 5)).expect(state.answer == Restored and state.bytes == 0 and invariant)
    .then(read(2, 0, 0, 0, 0, 4)).expect(state.answer == EndOfStream and invariant)
    .then(read(2, 2, 0, 1, 0, 14)).expect(state.answer == Restored and state.fragments == 1 and invariant)
    .then(read(2, 3, 0, 1, 1, 19)).expect(state.answer == EmptyFirstFragment and invariant)
    .then(read(2, 3, 0, 1, 1, 18)).expect(state.answer == EndOfStream and invariant)
    .then(read(2, 3, 1, 0, 1, 19)).expect(state.answer == Restored and state.fragments == 2 and invariant)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/util/ByteString.scala:2157-2160
  run leftOverBytesTest = init
    .then(read(1, 0, 2, 0, 0, 7)).expect(state.answer == Restored and state.bytes == 2 and invariant)
    .then(read(1, 0, 2, 0, 0, 25)).expect(state.answer == Restored and state.bytes == 2 and invariant)

  // fraktor-added: the negative control breaks the invariant.
  run mutantUnknownIdentityTest = init.then(mutantUnknownIdentity).expect(not(invariant))

  // fraktor-added: the negative control breaks the invariant.
  run mutantNegativeLengthTest = init.then(mutantNegativeLength).expect(not(invariant))

  // fraktor-added: the negative control breaks the invariant.
  run mutantLengthPastTheEndTest = init.then(mutantLengthPastTheEnd).expect(not(invariant))

  // fraktor-added: the negative control breaks the invariant.
  run mutantEmptyFirstFragmentTest = init.then(mutantEmptyFirstFragment).expect(not(invariant))

  // fraktor-added: the negative control breaks the invariant.
  run mutantEmptyLaterFragmentTest = init.then(mutantEmptyLaterFragment).expect(not(invariant))

  // fraktor-added: the negative control breaks the invariant.
  run mutantLeftOverByteReadTest = init.then(mutantLeftOverByteRead).expect(not(invariant))

  // fraktor-added: the negative control breaks the invariant.
  run mutantLeftOverByteRefusedTest = init.then(mutantLeftOverByteRefused).expect(not(invariant))

  // fraktor-added: the negative control breaks the invariant.
  run mutantLostByteTest = init.then(mutantLostByte).expect(not(invariant))

  // fraktor-added: the negative control breaks the invariant.
  run mutantJoinedFragmentsTest = init.then(mutantJoinedFragments).expect(not(invariant))
}
