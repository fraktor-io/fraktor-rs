// SPDX-License-Identifier: Apache-2.0
// spec-kind: interface
// spec-version: 0.2.0
//
// The buffers below the fan-out publisher: which buffer `Buffer(size, max)` makes, a buffer whose size is no power
// of two when its indices pass `Int.MaxValue`, and a ring buffer with several readers that grows, moves their
// cursors, and takes nothing once it is full.
//
// Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f
// impl: stream/src/main/scala/org/apache/pekko/stream/impl/Buffers.scala:41-143, stream/src/main/scala/org/apache/pekko/stream/impl/ResizableMultiReaderRingBuffer.scala:30-165
// spec: stream-tests/src/test/scala/org/apache/pekko/stream/impl/FixedBufferSpec.scala:110-168, stream-tests/src/test/scala/org/apache/pekko/stream/impl/ResizableMultiReaderRingBufferSpec.scala:58-208
// Differences: none.
//
// Element `n` is the n-th one that a buffer takes. The publisher on top of the ring buffer is in
// `fanout_publisher_sink_contract.qnt` and `fanout_rejection_contract.qnt`, and how the ring buffer finds its oldest
// reader in `ring_buffer_readers_impl.qnt`.
//
// `step` asserts `sizesFit` and `countsFit` for the state that it starts from, so the solver need not
// derive them from the history. That hides nothing, because `invariant` is checked at init and after every step.
module fanout_ring_buffer_contract {
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/impl/Buffers.scala:42
  pure val FIXED_QUEUE_SIZE = 128

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/impl/Buffers.scala:131
  pure val INT_MAX = 2147483647

  // fraktor-added: the size of the fixed buffer, which is no power of two and no divisor of `INT_MAX`.
  pure val MODULO_SIZE = 3

  // The most multiples of the size that fit into `INT_MAX`.
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/impl/Buffers.scala:137
  pure val SHIFT = INT_MAX - INT_MAX % MODULO_SIZE

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream-tests/src/test/scala/org/apache/pekko/stream/impl/ResizableMultiReaderRingBufferSpec.scala:158
  pure val INITIAL_CAPACITY = 2

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream-tests/src/test/scala/org/apache/pekko/stream/impl/ResizableMultiReaderRingBufferSpec.scala:158
  pure val MAX_CAPACITY = 4

  // fraktor-added: bound of the elements in each buffer in one run of the model.
  pure val MAX_TAKEN = 6

  // Each size is the smallest or the largest one of its case, or lies just beyond it.
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream-tests/src/test/scala/org/apache/pekko/stream/impl/FixedBufferSpec.scala:147-165
  pure val SIZES = Set(1, 5, 16, 127, 128, 200, 256)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream-tests/src/test/scala/org/apache/pekko/stream/impl/FixedBufferSpec.scala:160-161
  pure val MAX_FIXED_SIZES = Set(9, 128, 201)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/impl/Buffers.scala:47-70
  type Choice = NotAsked | Rejected | PowerOfTwoFixed | ModuloFixed | Bounded

  // fraktor-added: the two readers of the model.
  type Who = First | Second

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/impl/ResizableMultiReaderRingBuffer.scala:181-184
  type Cursor = { present: bool, at: int }

  // What the last step has answered: nothing, whether the ring buffer took the element, or the element that it gave.
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/impl/ResizableMultiReaderRingBuffer.scala:98-138
  type Answer = Nothing | Took | Refused | Gave(int)

  // The `MODULO_SIZE` slots. A map would cost the solver a relation for every state of the history.
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/impl/Buffers.scala:75
  type Slots = { zero: int, one: int, two: int }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/impl/Buffers.scala:72-93
  type Fixed = { readIdx: int, writeIdx: int, slots: Slots }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/impl/ResizableMultiReaderRingBuffer.scala:41-49
  type State = {
    // fraktor-added: what the last choice and the last step have answered.
    chosen: Choice, answer: Answer,
    capacity: int, writeIx: int, readIx: int, first: Cursor, second: Cursor,
    fixed: Fixed,
    // fraktor-added: how many elements the ring buffer has taken and freed, how many each present reader has behind it,
    // and how many the fixed buffer has taken and given.
    taken: int, freed: int, firstPassed: int, secondPassed: int, fixedTaken: int, fixedGiven: int,
  }

  // fraktor-added: the step that a replay plays.
  type Action =
    | Init
    | SelectBufferKind({ size: int, maxFixed: int })
    | SelectZeroSizeBuffer
    | BufWrite
    | BufWriteRejectedFull
    | BufAddCursor({ who: Who })
    | BufRead({ who: Who })
    | BufRemoveCursor({ who: Who })
    | BufEnqueue
    | BufDequeue
    | BufModuloRebase
    | Idle

  // fraktor-added: the one state variable.
  var state: State

  // fraktor-added: names the step for the replay.
  var lastAction: Action

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream-tests/src/test/scala/org/apache/pekko/stream/impl/FixedBufferSpec.scala:110-117
  pure val initial: State = {
    chosen: NotAsked,
    answer: Nothing,
    capacity: INITIAL_CAPACITY,
    writeIx: 0,
    readIx: 0,
    first: { present: true, at: 0 },
    second: { present: false, at: 0 },
    fixed: { readIdx: INT_MAX, writeIdx: INT_MAX, slots: { zero: 0, one: 0, two: 0 } },
    taken: 0,
    freed: 0,
    firstPassed: 0,
    secondPassed: 0,
    fixedTaken: 0,
    fixedGiven: 0,
  }

  // fraktor-added: the sizes of the model that are a power of two.
  pure def isPowerOfTwo(wanted: int): bool = wanted.in(Set(1, 2, 4, 8, 16, 32, 64, 128, 256))

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/impl/Buffers.scala:48-70
  pure def choice(wanted: int, maxFixed: int): Choice =
    if (wanted >= FIXED_QUEUE_SIZE and wanted >= maxFixed) Bounded
    else if (wanted < 1) Rejected
    else if (isPowerOfTwo(wanted)) PowerOfTwoFixed
    else ModuloFixed

  // fraktor-added: the smaller of two numbers.
  pure def least(a: int, b: int): int = if (a < b) a else b

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/impl/ResizableMultiReaderRingBuffer.scala:150-164
  pure def oldest(first: Cursor, second: Cursor, writeIx: int): int =
    least(if (first.present) first.at else writeIx, if (second.present) second.at else writeIx)

  // Frees what every reader has behind it.
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/impl/ResizableMultiReaderRingBuffer.scala:145-165
  pure def released(s: State): State = {
    val readIx = oldest(s.first, s.second, s.writeIx)
    { ...s, readIx: readIx, freed: s.freed + readIx - s.readIx }
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/impl/ResizableMultiReaderRingBuffer.scala:107-113
  pure def rebased(cursor: Cursor, shift: int): Cursor =
    if (cursor.present) { present: true, at: cursor.at - shift } else cursor

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/impl/ResizableMultiReaderRingBuffer.scala:98-123
  pure def written(s: State): State = {
    val grows = s.writeIx - s.readIx >= s.capacity
    val shift = if (grows) s.readIx else 0
    {
      ...s,
      capacity: if (grows) 2 * s.capacity else s.capacity,
      writeIx: s.writeIx - shift + 1,
      readIx: s.readIx - shift,
      first: rebased(s.first, shift),
      second: rebased(s.second, shift),
      taken: s.taken + 1,
      answer: Took,
    }
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/impl/ResizableMultiReaderRingBuffer.scala:130-138
  pure def read(s: State, who: Who): State = {
    val moved = match who {
      | First => {
          ...s, first: { ...s.first, at: s.first.at + 1 }, firstPassed: s.firstPassed + 1,
          answer: Gave(s.firstPassed + 1),
        }
      | Second => {
          ...s, second: { ...s.second, at: s.second.at + 1 }, secondPassed: s.secondPassed + 1,
          answer: Gave(s.secondPassed + 1),
        }
    }
    released(moved)
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/impl/ResizableMultiReaderRingBuffer.scala:89-92
  pure def added(s: State, who: Who): State = match who {
    | First => { ...s, first: { present: true, at: s.readIx }, firstPassed: s.freed, answer: Nothing }
    | Second => { ...s, second: { present: true, at: s.readIx }, secondPassed: s.freed, answer: Nothing }
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/impl/ResizableMultiReaderRingBuffer.scala:140-143
  pure def removed(s: State, who: Who): State = {
    val left = match who {
      | First => { ...s, first: { present: false, at: 0 }, firstPassed: 0, answer: Nothing }
      | Second => { ...s, second: { present: false, at: 0 }, secondPassed: 0, answer: Nothing }
    }
    released(left)
  }

  // fraktor-added: the cursor of a reader.
  pure def cursorOf(s: State, who: Who): Cursor = match who { | First => s.first | Second => s.second }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/impl/Buffers.scala:79
  pure def fixedUsed(s: State): int = s.fixed.writeIdx - s.fixed.readIdx

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/impl/Buffers.scala:98
  pure def slotAt(slots: Slots, index: int): int = {
    val offset = index % MODULO_SIZE
    if (offset == 0) slots.zero else if (offset == 1) slots.one else slots.two
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/impl/Buffers.scala:96-97
  pure def withSlotAt(slots: Slots, index: int, element: int): Slots = {
    val offset = index % MODULO_SIZE
    {
      zero: if (offset == 0) element else slots.zero,
      one: if (offset == 1) element else slots.one,
      two: if (offset == 2) element else slots.two,
    }
  }

  // Takes the head out of the fixed buffer, whose indices have gone back by `by` before.
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/impl/Buffers.scala:95-120
  pure def dequeued(s: State, by: int): State = {
    val readIdx = s.fixed.readIdx - by
    {
      ...s,
      answer: Gave(slotAt(s.fixed.slots, readIdx)),
      fixed: { ...s.fixed, readIdx: readIdx + 1, writeIdx: s.fixed.writeIdx - by },
      fixedGiven: s.fixedGiven + 1,
    }
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/impl/Buffers.scala:72-93
  action init: bool = all { state' = initial, lastAction' = Init }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/impl/Buffers.scala:48-50
  action selectBufferKind(wanted: int, maxFixed: int): bool = all {
    state' = { ...state, chosen: choice(wanted, maxFixed), answer: Nothing },
    lastAction' = SelectBufferKind({ size: wanted, maxFixed: maxFixed }),
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/impl/Buffers.scala:67-68
  action selectZeroSizeBuffer: bool = all {
    state' = { ...state, chosen: choice(0, FIXED_QUEUE_SIZE), answer: Nothing },
    lastAction' = SelectZeroSizeBuffer,
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/impl/ResizableMultiReaderRingBuffer.scala:98-123
  action bufWrite: bool = all {
    state.writeIx - state.readIx < MAX_CAPACITY,
    state.taken < MAX_TAKEN,
    state' = written(state),
    lastAction' = BufWrite,
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/impl/ResizableMultiReaderRingBuffer.scala:124
  action bufWriteRejectedFull: bool = all {
    state.writeIx - state.readIx == MAX_CAPACITY,
    state' = { ...state, answer: Refused },
    lastAction' = BufWriteRejectedFull,
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/impl/ResizableMultiReaderRingBuffer.scala:89-92
  action bufAddCursor(who: Who): bool = all {
    not(cursorOf(state, who).present),
    state' = added(state, who),
    lastAction' = BufAddCursor({ who: who }),
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/impl/ResizableMultiReaderRingBuffer.scala:130-138
  action bufRead(who: Who): bool = all {
    cursorOf(state, who).present,
    cursorOf(state, who).at < state.writeIx,
    state' = read(state, who),
    lastAction' = BufRead({ who: who }),
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/impl/ResizableMultiReaderRingBuffer.scala:140-143
  action bufRemoveCursor(who: Who): bool = all {
    cursorOf(state, who).present,
    state' = removed(state, who),
    lastAction' = BufRemoveCursor({ who: who }),
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/impl/Buffers.scala:86-89
  action bufEnqueue: bool = all {
    fixedUsed(state) < MODULO_SIZE,
    state.fixedTaken < MAX_TAKEN,
    state' = {
      ...state,
      answer: Nothing,
      fixed: {
        ...state.fixed,
        writeIdx: state.fixed.writeIdx + 1,
        slots: withSlotAt(state.fixed.slots, state.fixed.writeIdx, state.fixedTaken + 1),
      },
      fixedTaken: state.fixedTaken + 1,
    },
    lastAction' = BufEnqueue,
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/impl/Buffers.scala:101-120
  action bufDequeue: bool = all {
    fixedUsed(state) > 0,
    state.fixed.readIdx <= INT_MAX,
    state' = dequeued(state, 0),
    lastAction' = BufDequeue,
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/impl/Buffers.scala:129-143
  action bufModuloRebase: bool = all {
    fixedUsed(state) > 0,
    state.fixed.readIdx > INT_MAX,
    state' = dequeued(state, SHIFT),
    lastAction' = BufModuloRebase,
  }

  // fraktor-added: nobody calls a buffer, so the model never runs out of steps.
  action idle: bool = all { state' = { ...state, answer: Nothing }, lastAction' = Idle }

  // The assertion repeats what the check of the state before has established.
  // fraktor-added: next-state relation of the model.
  action step: bool = all {
    assert(sizesFit and countsFit),
    any {
      {
        nondet wanted = oneOf(SIZES)
        nondet maxFixed = oneOf(MAX_FIXED_SIZES)
        selectBufferKind(wanted, maxFixed)
      },
      selectZeroSizeBuffer,
      bufWrite,
      bufWriteRejectedFull,
      { nondet who = oneOf(Set(First, Second)) bufAddCursor(who) },
      { nondet who = oneOf(Set(First, Second)) bufRead(who) },
      { nondet who = oneOf(Set(First, Second)) bufRemoveCursor(who) },
      bufEnqueue,
      bufDequeue,
      bufModuloRebase,
      idle,
    },
  }

  // fraktor-added: negative control, the largest fixed size counts although the buffer is small.
  action mutantSmallSizesObeyTheLimit(wanted: int, maxFixed: int): bool = all {
    state' = { ...state, chosen: if (wanted >= maxFixed) Bounded else choice(wanted, maxFixed), answer: Nothing },
    lastAction' = SelectBufferKind({ size: wanted, maxFixed: maxFixed }),
  }

  // fraktor-added: negative control, a buffer without room for anything.
  action mutantZeroSizeIsAccepted: bool = all {
    state' = { ...state, chosen: PowerOfTwoFixed, answer: Nothing },
    lastAction' = SelectZeroSizeBuffer,
  }

  // fraktor-added: negative control, the full ring buffer says that it has taken the element.
  action mutantAFullBufferTakesMore: bool = all {
    state.writeIx - state.readIx == MAX_CAPACITY,
    state' = { ...state, answer: Took },
    lastAction' = BufWriteRejectedFull,
  }

  // fraktor-added: negative control, the ring buffer grows and leaves the cursors where they were.
  action mutantGrowthForgetsTheCursors: bool = all {
    state.writeIx - state.readIx == state.capacity,
    state' = { ...written(state), first: state.first, second: state.second },
    lastAction' = BufWrite,
  }

  // fraktor-added: negative control, the indices go back by a number that is no multiple of the size.
  action mutantTheShiftIgnoresTheSize: bool = all {
    fixedUsed(state) > 0,
    state.fixed.readIdx > INT_MAX,
    state' = dequeued(state, INT_MAX),
    lastAction' = BufModuloRebase,
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream-tests/src/test/scala/org/apache/pekko/stream/impl/FixedBufferSpec.scala:147-165
  val bufferSelectionMatchesPekko: bool = match lastAction {
    | SelectBufferKind(asked) =>
      if (asked.size >= 128 and asked.size >= asked.maxFixed) state.chosen == Bounded
      else state.chosen.in(Set(PowerOfTwoFixed, ModuloFixed))
    | SelectZeroSizeBuffer => state.chosen == Rejected
    | _ => true
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/impl/ResizableMultiReaderRingBuffer.scala:34-65
  val sizesFit: bool = and {
    state.capacity.in(Set(2, 4)),
    state.readIx <= state.writeIx and state.writeIx - state.readIx <= state.capacity,
    state.first.present implies (state.readIx <= state.first.at and state.first.at <= state.writeIx),
    state.second.present implies (state.readIx <= state.second.at and state.second.at <= state.writeIx),
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/impl/ResizableMultiReaderRingBuffer.scala:34-65
  val ringSizeWithinMaxAndCursorOrder: bool = and {
    sizesFit,
    lastAction == BufWriteRejectedFull implies state.answer == Refused,
  }

  // fraktor-added: what each buffer and each reader has left is what has come and has not gone.
  val countsFit: bool = and {
    state.writeIx - state.readIx == state.taken - state.freed,
    state.first.present implies state.writeIx - state.first.at == state.taken - state.firstPassed,
    state.second.present implies state.writeIx - state.second.at == state.taken - state.secondPassed,
    fixedUsed(state) == state.fixedTaken - state.fixedGiven,
  }

  // Growth of the ring buffer and the way back of the indices change neither what is left nor its order.
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream-tests/src/test/scala/org/apache/pekko/stream/impl/ResizableMultiReaderRingBufferSpec.scala:98-131
  val ringGrowthPreservesCount: bool = and {
    countsFit,
    lastAction.in(Set(BufDequeue, BufModuloRebase)) implies state.answer == Gave(state.fixedGiven),
  }

  // fraktor-added: everything that the model promises.
  val invariant: bool = and { bufferSelectionMatchesPekko, ringSizeWithinMaxAndCursorOrder, ringGrowthPreservesCount }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream-tests/src/test/scala/org/apache/pekko/stream/impl/FixedBufferSpec.scala:147-165
  run theSizeSelectsTheBufferTest = init
    .then(selectBufferKind(200, 201)).expect(state.chosen == ModuloFixed and invariant)
    .then(selectBufferKind(128, 201)).expect(state.chosen == PowerOfTwoFixed and invariant)
    .then(selectBufferKind(127, 9)).expect(state.chosen == ModuloFixed and invariant)
    .then(selectBufferKind(16, 9)).expect(state.chosen == PowerOfTwoFixed and invariant)
    .then(selectBufferKind(128, 128)).expect(state.chosen == Bounded and invariant)
    .then(selectBufferKind(256, 128)).expect(state.chosen == Bounded and invariant)
    .then(selectZeroSizeBuffer).expect(state.chosen == Rejected and invariant)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream-tests/src/test/scala/org/apache/pekko/stream/impl/FixedBufferSpec.scala:110-131
  run theFixedBufferPassesTheLargestIndexTest = init
    .then(bufEnqueue).then(bufEnqueue).then(bufEnqueue).expect(fixedUsed(state) == MODULO_SIZE and invariant)
    .then(bufDequeue).expect(state.fixed.readIdx == INT_MAX + 1 and invariant)
    .then(bufEnqueue)
    .then(bufModuloRebase).expect(state.fixed.readIdx == 3 and state.answer == Gave(2) and invariant)
    .then(bufDequeue).then(bufDequeue).expect(fixedUsed(state) == 0 and state.answer == Gave(4) and invariant)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream-tests/src/test/scala/org/apache/pekko/stream/impl/ResizableMultiReaderRingBufferSpec.scala:155-208
  run ringBufferGrowCursorAndRebaseTest = init
    .then(bufWrite).then(bufRead(First)).then(bufWrite)
    .then(bufAddCursor(Second)).expect(state.second.at == 1 and state.readIx == 1 and invariant)
    .then(bufRead(First)).then(bufWrite)
    .then(bufWrite).expect(state.capacity == 4 and state.readIx == 0 and state.first.at == 1 and invariant)
    .then(bufRemoveCursor(First)).expect(state.readIx == 0 and invariant)
    .then(bufRead(Second)).expect(state.answer == Gave(2) and state.readIx == 1 and invariant)
    .then(bufRead(Second)).then(bufRead(Second)).expect(state.readIx == state.writeIx and invariant)
    .then(bufAddCursor(First)).then(bufWrite).then(bufRemoveCursor(Second)).expect(state.readIx == 3 and invariant)
    .then(bufRead(First)).expect(state.answer == Gave(5) and invariant)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream-tests/src/test/scala/org/apache/pekko/stream/impl/ResizableMultiReaderRingBufferSpec.scala:58-71
  run ringBufferRejectsWriteWhenFullTest = init
    .then(bufWrite).then(bufWrite).then(bufWrite).then(bufWrite)
    .then(bufWriteRejectedFull).expect(state.answer == Refused and state.writeIx == 4 and invariant)
    .then(bufRead(First)).expect(state.answer == Gave(1) and invariant)
    .then(bufWrite).expect(state.answer == Took and state.capacity == 4 and state.writeIx == 5 and invariant)

  // fraktor-added: the buffer for 16 elements is a bounded one.
  run mutantSmallSizesObeyTheLimitTest = init
    .then(mutantSmallSizesObeyTheLimit(16, 9)).expect(not(bufferSelectionMatchesPekko))

  // fraktor-added: nobody hears that a buffer needs room.
  run mutantZeroSizeIsAcceptedTest = init
    .then(mutantZeroSizeIsAccepted).expect(not(bufferSelectionMatchesPekko))

  // fraktor-added: the fifth element is gone, and the writer does not know.
  run mutantAFullBufferTakesMoreTest = init
    .then(bufWrite).then(bufWrite).then(bufWrite).then(bufWrite)
    .then(mutantAFullBufferTakesMore).expect(not(ringSizeWithinMaxAndCursorOrder))

  // fraktor-added: the reader skips the elements that it has not read.
  run mutantGrowthForgetsTheCursorsTest = init
    .then(bufWrite).then(bufRead(First)).then(bufWrite).then(bufWrite)
    .then(mutantGrowthForgetsTheCursors).expect(not(ringGrowthPreservesCount))

  // fraktor-added: the buffer gives the first element a second time.
  run mutantTheShiftIgnoresTheSizeTest = init
    .then(bufEnqueue).then(bufEnqueue).then(bufEnqueue).then(bufDequeue)
    .then(mutantTheShiftIgnoresTheSize).expect(not(ringGrowthPreservesCount))
}
