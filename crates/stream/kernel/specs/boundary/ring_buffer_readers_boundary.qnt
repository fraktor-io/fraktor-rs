// SPDX-License-Identifier: Apache-2.0
// spec-kind: boundary
// spec-version: 0.2.0
//
// What a publisher relies on when several readers share one buffer: no element goes away while a reader still needs
// it, and none stays once every reader has it. Elements are counted from the first one, so growth does not show.
//
// Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f
// impl: stream/src/main/scala/org/apache/pekko/stream/impl/ResizableMultiReaderRingBuffer.scala:30-171
// spec: stream-tests/src/test/scala/org/apache/pekko/stream/impl/ResizableMultiReaderRingBufferSpec.scala:132-208
// Differences: none.
module ring_buffer_readers_rules {
  // fraktor-added: the elements written and freed so far, and how many elements each present reader has behind it.
  type Contract = { written: int, freed: int, present: Set[int], passed: int -> int }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/impl/ResizableMultiReaderRingBuffer.scala:48-49
  pure def initial(readers: Set[int]): Contract =
    { written: 0, freed: 0, present: Set(), passed: readers.mapBy(_ => 0) }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/impl/ResizableMultiReaderRingBuffer.scala:98-123
  pure def writes(c: Contract): Contract = { ...c, written: c.written + 1 }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/impl/ResizableMultiReaderRingBuffer.scala:89-92
  pure def joins(c: Contract, reader: int): Contract =
    { ...c, present: c.passed.keys().filter(r => r == reader or r.in(c.present)), passed: c.passed.set(reader, c.freed) }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/impl/ResizableMultiReaderRingBuffer.scala:130-138
  pure def reads(c: Contract, reader: int): Contract = { ...c, passed: c.passed.set(reader, c.passed.get(reader) + 1) }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/impl/ResizableMultiReaderRingBuffer.scala:140-143
  pure def leaves(c: Contract, reader: int): Contract =
    { ...c, present: c.present.filter(r => r != reader), passed: c.passed.set(reader, 0) }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/impl/ResizableMultiReaderRingBuffer.scala:161-164
  pure def frees(c: Contract, count: int): Contract = { ...c, freed: c.freed + count }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/impl/ResizableMultiReaderRingBuffer.scala:49
  pure def contractHolds(c: Contract): bool = and {
    c.freed <= c.written,
    c.present.forall(r => c.freed <= c.passed.get(r) and c.passed.get(r) <= c.written),
    c.present == Set() or c.present.exists(r => c.passed.get(r) == c.freed),
  }
}
