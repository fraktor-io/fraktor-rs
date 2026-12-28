// SPDX-License-Identifier: Apache-2.0
// spec-kind: interface
// spec-version: 0.2.0
//
// Reads of a number from a byte string: the bytes at the offset, or an error when too few start there.
//
// Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f
// impl: actor/src/main/scala/org/apache/pekko/util/ByteString.scala:2938-3019
// spec: actor-tests/src/test/scala/org/apache/pekko/util/ByteStringSpec.scala:2543-2682
// Differences: none.
module byte_string_reads_contract {
  // fraktor-added: bound of the lengths, two more than a long has.
  pure val MAX_LENGTH = 10

  // fraktor-added: the length that the broken models read from.
  pure val MUTANT_LENGTH = 8

  // fraktor-added: `Int.MaxValue`. The sum of `checkReadBounds` wraps around there, and the array access behind it throws the same exception.
  pure val LARGEST_OFFSET = 2147483647

  // fraktor-added: every offset up to one past the longest byte string, and the two largest. A negative one is no `usize`.
  pure val OFFSETS: Set[int] = 0.to(MAX_LENGTH + 1).union(Set(LARGEST_OFFSET - 1, LARGEST_OFFSET))

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/util/ByteString.scala:2951-3019
  pure val WIDTHS: Set[Width] = Set(ShortRead, IntRead, LongRead)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor-tests/src/test/scala/org/apache/pekko/util/ByteStringSpec.scala:2543-2609
  pure val LAYOUTS: Set[Layout] = Set(Whole, Slice, Fragments)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/util/ByteString.scala:2951-3019
  type Width = ShortRead | IntRead | LongRead

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor-tests/src/test/scala/org/apache/pekko/util/ByteStringSpec.scala:2543-2609
  type Layout = Whole | Slice | Fragments

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/util/ByteString.scala:2938-2954
  type Answer = NotRead | ValueAt(int) | OutOfBounds

  // fraktor-added: one record for the last read and its answer.
  type State = { layout: Layout, len: int, width: Width, offset: int, answer: Answer }

  // fraktor-added: the one state variable.
  var state: State

  // fraktor-added: no read yet.
  pure val initial: State = { layout: Whole, len: 0, width: ShortRead, offset: 0, answer: NotRead }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/util/ByteString.scala:2951-3019
  pure def sizeOf(width: Width): int =
    match width {
      | ShortRead => 2
      | IntRead => 4
      | LongRead => 8
    }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/util/ByteString.scala:2938-2942
  pure def answerOf(len: int, width: Width, offset: int): Answer =
    if (offset < 0 or offset + sizeOf(width) > len) OutOfBounds else ValueAt(offset)

  // fraktor-added: no read yet.
  action init: bool = state' = initial

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/util/ByteString.scala:2951-3019
  action read(layout: Layout, len: int, width: Width, offset: int): bool = state' = {
    layout: layout,
    len: len,
    width: width,
    offset: offset,
    answer: answerOf(len, width, offset),
  }

  // fraktor-added: next-state relation of the model.
  action step: bool = {
    nondet layout = LAYOUTS.oneOf()
    nondet len = 0.to(MAX_LENGTH).oneOf()
    nondet width = WIDTHS.oneOf()
    nondet offset = OFFSETS.oneOf()
    read(layout, len, width, offset)
  }

  // fraktor-added: negative control, a bound that is one byte too loose.
  action mutantLooseBound: bool = {
    nondet layout = Set(Whole).oneOf()
    nondet len = Set(MUTANT_LENGTH).oneOf()
    nondet width = WIDTHS.oneOf()
    nondet offset = Set(MUTANT_LENGTH + 1 - sizeOf(width)).oneOf()
    state' = { layout: layout, len: len, width: width, offset: offset, answer: ValueAt(offset) }
  }

  // fraktor-added: negative control, a bound that is one byte too tight.
  action mutantTightBound: bool = {
    nondet layout = Set(Whole).oneOf()
    nondet len = Set(MUTANT_LENGTH).oneOf()
    nondet width = WIDTHS.oneOf()
    nondet offset = Set(MUTANT_LENGTH - sizeOf(width)).oneOf()
    state' = { layout: layout, len: len, width: width, offset: offset, answer: OutOfBounds }
  }

  // fraktor-added: negative control, an end that wraps around and looks like one inside.
  action mutantWrappedEnd: bool = {
    nondet layout = Set(Whole).oneOf()
    nondet len = Set(MUTANT_LENGTH).oneOf()
    nondet width = WIDTHS.oneOf()
    nondet offset = Set(LARGEST_OFFSET).oneOf()
    state' = { layout: layout, len: len, width: width, offset: offset, answer: ValueAt(offset) }
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/util/ByteString.scala:2938-2954
  val valueOnlyInside: bool =
    match state.answer {
      | ValueAt(first) => and {
          first == state.offset,
          0 <= first,
          first + sizeOf(state.width) <= state.len,
        }
      | _ => true
    }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor-tests/src/test/scala/org/apache/pekko/util/ByteStringSpec.scala:2623-2682
  val errorOnlyPastTheEnd: bool =
    state.answer == OutOfBounds implies
      or { state.offset < 0, state.offset + sizeOf(state.width) > state.len }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/util/ByteString.scala:2938-2942
  val invariant: bool = and { valueOnlyInside, errorOnlyPastTheEnd }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor-tests/src/test/scala/org/apache/pekko/util/ByteStringSpec.scala:2543-2621
  run enoughBytesTest = init
    .then(read(Whole, 8, ShortRead, 2)).expect(state.answer == ValueAt(2) and invariant)
    .then(read(Slice, 8, IntRead, 4)).expect(state.answer == ValueAt(4) and invariant)
    .then(read(Fragments, 8, LongRead, 0)).expect(state.answer == ValueAt(0) and invariant)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor-tests/src/test/scala/org/apache/pekko/util/ByteStringSpec.scala:2623-2682
  run insufficientBytesTest = init
    .then(read(Whole, 1, ShortRead, 0)).expect(state.answer == OutOfBounds and invariant)
    .then(read(Slice, 3, IntRead, 0)).expect(state.answer == OutOfBounds and invariant)
    .then(read(Fragments, 8, LongRead, 1)).expect(state.answer == OutOfBounds and invariant)
    .then(read(Whole, 8, ShortRead, -1)).expect(state.answer == OutOfBounds and invariant)

  // fraktor-added: the largest offset, where the end does not fit in an `Int`.
  run extremeOffsetTest = init
    .then(read(Whole, 8, ShortRead, LARGEST_OFFSET)).expect(state.answer == OutOfBounds and invariant)

  // fraktor-added: the negative control breaks the invariant.
  run mutantLooseBoundTest = init.then(mutantLooseBound).expect(not(invariant))

  // fraktor-added: the negative control breaks the invariant.
  run mutantTightBoundTest = init.then(mutantTightBound).expect(not(invariant))

  // fraktor-added: the negative control breaks the invariant.
  run mutantWrappedEndTest = init.then(mutantWrappedEnd).expect(not(invariant))
}
