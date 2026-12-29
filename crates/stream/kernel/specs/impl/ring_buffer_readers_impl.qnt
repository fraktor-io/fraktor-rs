// SPDX-License-Identifier: Apache-2.0
// spec-kind: impl
// spec-version: 0.2.0
//
// How `ResizableMultiReaderRingBuffer` finds its oldest reader. It counts the readers at `readIx`, and only the last
// one that leaves this place makes it look at every cursor. So an element costs each of N readers a few looks at a
// cursor, and not N.
//
// | spec | Rust |
// |---|---|
// | `capacity`, `writeIx`, `readIx`, `atReadIx` | the fields of `ResizableMultiReaderRingBuffer` |
// | `Count`, `counted`, `isLast`, `oneLess` | `ReadersAtReadIx`, its `join` and `leave` in `fraktor-stream-domain` |
// | `Oldest`, `visited` | `OldestReaders` in `fraktor-stream-domain`, `visit` |
// | `cursors` | the `RingCursor` that each reader owns |
// | `join`, `write`, `read`, `leave` | `init_cursor`, `write`, `read`, `on_cursor_removed` |
// | `looks` | the calls of `RingCursor::cursor` in the last step |
//
// A write to a full buffer is left to `crates/stream/kernel/specs/interface/fanout_ring_buffer_contract.qnt`.
//
// Rust-specific transitions (docs/guides/testing-and-verification.md 4.1): the buffer runs no callback. The elements
// that it frees go to the caller, so no `Drop` of a user runs inside a step.
//
// Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f
// impl: stream/src/main/scala/org/apache/pekko/stream/impl/ResizableMultiReaderRingBuffer.scala:30-171
// spec: stream-tests/src/test/scala/org/apache/pekko/stream/impl/ResizableMultiReaderRingBufferSpec.scala:132-208
// Differences: a read looks at the cursor of its reader once, where Pekko's `cursor.cursor += 1` looks a second time.
module ring_buffer_readers_impl {
  import ring_buffer_readers_rules as contract from "../boundary/ring_buffer_readers_boundary"

  // fraktor-added: with three readers the count goes down in two steps before the scan.
  pure val READERS = Set(0, 1, 2)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream-tests/src/test/scala/org/apache/pekko/stream/impl/ResizableMultiReaderRingBufferSpec.scala:158
  pure val MAX_CAPACITY = 4

  // fraktor-added: bound of the elements in one run of the model.
  pure val MAX_WRITTEN = 6

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/impl/ResizableMultiReaderRingBuffer.scala:51-53
  type Count = Unknown | Known(int)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/impl/ResizableMultiReaderRingBuffer.scala:150-160
  type Oldest = { position: int, readers: int }

  // fraktor-added: the buffer, the cursors, the looks at a cursor in the last step, and the contract state.
  type State = {
    capacity: int,
    writeIx: int,
    readIx: int,
    atReadIx: Count,
    cursors: int -> int,
    looks: int,
    seen: contract::Contract,
  }

  // fraktor-added: the step that a replay plays.
  type Action = Init | Join({ reader: int }) | Write | Read({ reader: int }) | Leave({ reader: int }) | Idle

  // fraktor-added: the one state variable.
  var state: State

  // fraktor-added: names the step for the replay.
  var lastAction: Action

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream-tests/src/test/scala/org/apache/pekko/stream/impl/ResizableMultiReaderRingBufferSpec.scala:160
  pure val initial: State = {
    capacity: 2,
    writeIx: 0,
    readIx: 0,
    atReadIx: Unknown,
    cursors: READERS.mapBy(_ => 0),
    looks: 0,
    seen: contract::initial(READERS),
  }

  // fraktor-added: the present readers whose cursor is `index`.
  pure def readersAt(s: State, index: int): int =
    READERS.fold(0, (n, r) => if (r.in(s.seen.present) and s.cursors.get(r) == index) n + 1 else n)

  // fraktor-added: how many cursors a scan looks at.
  pure def presentReaders(s: State): int = READERS.fold(0, (n, r) => if (r.in(s.seen.present)) n + 1 else n)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/impl/ResizableMultiReaderRingBuffer.scala:89-92
  pure def counted(count: Count): Count = match count { | Known(n) => Known(n + 1) | Unknown => Unknown }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/impl/ResizableMultiReaderRingBuffer.scala:145-146
  pure def isLast(count: Count): bool = match count { | Known(n) => n <= 1 | Unknown => true }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/impl/ResizableMultiReaderRingBuffer.scala:146
  pure def oneLess(count: Count): Count = match count { | Known(n) => Known(n - 1) | Unknown => Unknown }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/impl/ResizableMultiReaderRingBuffer.scala:150-160
  pure def visited(oldest: Oldest, cursor: int): Oldest =
    if (cursor < oldest.position) { position: cursor, readers: 1 }
    else if (cursor == oldest.position) { position: cursor, readers: oldest.readers + 1 }
    else oldest

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/impl/ResizableMultiReaderRingBuffer.scala:147-164
  pure def scanned(s: State): State = {
    val start: Oldest = { position: s.writeIx, readers: 0 }
    val oldest = READERS.fold(start, (found, r) => if (r.in(s.seen.present)) visited(found, s.cursors.get(r)) else found)
    {
      ...s,
      readIx: oldest.position,
      atReadIx: Known(oldest.readers),
      looks: s.looks + presentReaders(s),
      seen: contract::frees(s.seen, oldest.position - s.readIx),
    }
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/impl/ResizableMultiReaderRingBuffer.scala:145-165
  pure def leftReadIx(s: State): State =
    if (isLast(s.atReadIx)) scanned(s) else { ...s, atReadIx: oneLess(s.atReadIx) }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/impl/ResizableMultiReaderRingBuffer.scala:89-92
  pure def joined(s: State, reader: int): State = {
    ...s,
    atReadIx: counted(s.atReadIx),
    cursors: s.cursors.set(reader, s.readIx),
    looks: 0,
    seen: contract::joins(s.seen, reader),
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/impl/ResizableMultiReaderRingBuffer.scala:98-123
  pure def written(s: State): State =
    if (s.writeIx - s.readIx < s.capacity)
      { ...s, writeIx: s.writeIx + 1, looks: 0, seen: contract::writes(s.seen) }
    else {
      capacity: 2 * s.capacity,
      writeIx: s.writeIx - s.readIx + 1,
      readIx: 0,
      atReadIx: s.atReadIx,
      cursors: READERS.mapBy(r => if (r.in(s.seen.present)) s.cursors.get(r) - s.readIx else 0),
      looks: presentReaders(s),
      seen: contract::writes(s.seen),
    }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/impl/ResizableMultiReaderRingBuffer.scala:131-134
  pure def advanced(s: State, reader: int): State = {
    ...s,
    cursors: s.cursors.set(reader, s.cursors.get(reader) + 1),
    looks: 1,
    seen: contract::reads(s.seen, reader),
  }

  // fraktor-added: the owner takes the reader out before it tells the buffer.
  pure def without(s: State, reader: int): State =
    { ...s, cursors: s.cursors.set(reader, 0), looks: 1, seen: contract::leaves(s.seen, reader) }

  // fraktor-added: the reader is there and has something to read.
  pure def canRead(s: State, reader: int): bool = reader.in(s.seen.present) and s.cursors.get(reader) < s.writeIx

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/impl/ResizableMultiReaderRingBuffer.scala:48-53
  action init: bool = all { state' = initial, lastAction' = Init }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/impl/ResizableMultiReaderRingBuffer.scala:89-92
  action join(reader: int): bool = all {
    not(reader.in(state.seen.present)),
    state' = joined(state, reader),
    lastAction' = Join({ reader: reader }),
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/impl/ResizableMultiReaderRingBuffer.scala:98-123
  action write: bool = all {
    state.writeIx - state.readIx < MAX_CAPACITY,
    state.seen.written < MAX_WRITTEN,
    state' = written(state),
    lastAction' = Write,
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/impl/ResizableMultiReaderRingBuffer.scala:130-138
  action read(reader: int): bool = {
    val moved = advanced(state, reader)
    all {
      canRead(state, reader),
      state' = if (state.cursors.get(reader) == state.readIx) leftReadIx(moved) else moved,
      lastAction' = Read({ reader: reader }),
    }
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/impl/ResizableMultiReaderRingBuffer.scala:140-143
  action leave(reader: int): bool = {
    val others = without(state, reader)
    all {
      reader.in(state.seen.present),
      state' = if (state.cursors.get(reader) == state.readIx) leftReadIx(others) else others,
      lastAction' = Leave({ reader: reader }),
    }
  }

  // fraktor-added: nobody calls the buffer, so the model never runs out of steps.
  action idle: bool = all { state' = { ...state, looks: 0 }, lastAction' = Idle }

  // fraktor-added: next-state relation of the model.
  action step: bool = {
    nondet reader = oneOf(READERS)
    any { join(reader), write, read(reader), leave(reader), idle }
  }

  // fraktor-added: negative control, a scan at each step of each reader.
  action mutantReadAlwaysScans(reader: int): bool = all {
    canRead(state, reader),
    state' = scanned(advanced(state, reader)),
    lastAction' = Read({ reader: reader }),
  }

  // fraktor-added: negative control, the count still has the reader that left.
  action mutantLeaveIsNotCounted(reader: int): bool = all {
    reader.in(state.seen.present),
    state' = without(state, reader),
    lastAction' = Leave({ reader: reader }),
  }

  // fraktor-added: negative control, a scan that forgets the other readers.
  action mutantReadFreesForAll(reader: int): bool = all {
    canRead(state, reader),
    state' = {
      ...advanced(state, reader),
      readIx: state.readIx + 1,
      looks: 1 + presentReaders(state),
      seen: contract::frees(contract::reads(state.seen, reader), 1),
    },
    lastAction' = Read({ reader: reader }),
  }

  // fraktor-added: the indices of the buffer say what the contract says.
  val indicesFollowTheContract: bool = and {
    state.writeIx - state.readIx == state.seen.written - state.seen.freed,
    state.writeIx - state.readIx <= state.capacity,
    state.seen.present.forall(r => state.cursors.get(r) - state.readIx == state.seen.passed.get(r) - state.seen.freed),
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/impl/ResizableMultiReaderRingBuffer.scala:51-53
  val countIsExact: bool = match state.atReadIx {
    | Known(n) => n == readersAt(state, state.readIx)
    | Unknown => true
  }

  // fraktor-added: the promise, and what it rests on.
  val invariant: bool = and { contract::contractHolds(state.seen), indicesFollowTheContract, countIsExact }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream-tests/src/test/scala/org/apache/pekko/stream/impl/ResizableMultiReaderRingBufferSpec.scala:132-153
  run onlyTheLastReaderScansTest = init
    .then(join(0)).then(join(1)).then(join(2))
    .then(write).then(read(0)).then(read(1)).then(read(2)).expect(state.readIx == 1 and invariant)
    .then(write).then(read(2)).expect(state.looks == 1 and invariant)
    .then(read(1)).expect(state.looks == 1 and state.readIx == 1 and invariant)
    .then(read(0)).expect(state.looks == 4 and state.readIx == 2 and invariant)
    .then(idle).expect(state.looks == 0 and state.readIx == 2 and invariant)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream-tests/src/test/scala/org/apache/pekko/stream/impl/ResizableMultiReaderRingBufferSpec.scala:155-208
  run joiningLeavingAndGrowthKeepTheCountTest = init
    .then(join(0)).then(join(1)).then(write).then(write).then(read(0)).then(read(0))
    .then(join(2)).then(leave(1)).expect(state.readIx == 0 and state.atReadIx == Known(1) and invariant)
    .then(write).expect(state.capacity == 4 and state.looks == 2 and invariant)
    .then(read(0)).then(read(2)).expect(state.readIx == 1 and invariant)
    .then(join(1)).expect(state.atReadIx == Known(2) and invariant)
    .then(read(2)).then(leave(2)).expect(state.readIx == 1 and invariant)
    .then(read(1)).then(read(1)).expect(state.readIx == 3 and invariant)
    .then(write).then(leave(1)).then(leave(0))
    .expect(state.readIx == state.writeIx and state.atReadIx == Known(0) and invariant)
    .then(join(2)).then(write).then(read(2)).expect(state.readIx == state.writeIx and invariant)

  // fraktor-added: the contract holds, but the second reader looks at all cursors.
  run mutantReadAlwaysScansTest = init
    .then(join(0)).then(join(1)).then(join(2)).then(write).then(read(0))
    .then(mutantReadAlwaysScans(1)).expect(state.looks == 4 and contract::contractHolds(state.seen))

  // fraktor-added: the last reader finds the count too high, and its element stays.
  run mutantLeaveIsNotCountedTest = init
    .then(join(0)).then(join(1)).then(write).then(write).then(read(0)).then(join(2))
    .then(mutantLeaveIsNotCounted(1)).expect(not(countIsExact))
    .then(read(2)).expect(not(contract::contractHolds(state.seen)))

  // fraktor-added: the other reader never gets the element.
  run mutantReadFreesForAllTest = init
    .then(join(0)).then(join(1)).then(write)
    .then(mutantReadFreesForAll(0)).expect(not(contract::contractHolds(state.seen)))
}
