// SPDX-License-Identifier: Apache-2.0
// spec-kind: boundary
// spec-version: 0.2.0
//
// What an island boundary promises about the elements that cross it and the memory that holds them (#101,
// `crates/stream/kernel/specs/impl/element_batch_ownership_impl.qnt`).
//
// - An element that the upstream pushed has one owner until the downstream grabs it or a side of the boundary ends.
//   So it is received at most once, and it is dropped at once when nobody can receive it any more.
// - The elements arrive in the order of their pushes.
// - The boundary keeps at most `RESERVE` blocks of memory beside one for each element, and none after its graph
//   is gone.
//
// Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f
// impl: stream/src/main/scala/org/apache/pekko/stream/impl/fusing/ActorGraphInterpreter.scala:209-273, stream/src/main/scala/org/apache/pekko/stream/impl/fusing/ActorGraphInterpreter.scala:463-515, stream/src/main/scala/org/apache/pekko/stream/impl/fusing/ActorGraphInterpreter.scala:887-920
// spec: stream-tests/src/test/scala/org/apache/pekko/stream/impl/fusing/ActorGraphInterpreterSpec.scala:46-51, stream-tests/src/test/scala/org/apache/pekko/stream/impl/fusing/ActorGraphInterpreterSpec.scala:249-320, stream-tests/src/test/scala/org/apache/pekko/stream/impl/fusing/ActorGraphInterpreterSpec.scala:381-414
// Differences: Pekko passes references and leaves their memory to the garbage collector. fraktor moves the elements, so
// the promise about memory has no counterpart.
module element_batch_ownership_rules {
  // fraktor-added: one block for each of the two connections, the two batches of a boundary and the batch on its way.
  pure val RESERVE = 5

  // `owed` elements were pushed and can still be received.
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/impl/fusing/ActorGraphInterpreter.scala:454-455
  type Contract = { sent: int, received: int, owed: int, isInOrder: bool, isReleased: bool }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/impl/fusing/ActorGraphInterpreter.scala:451-453
  pure val initial: Contract = { sent: 0, received: 0, owed: 0, isInOrder: true, isReleased: false }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/impl/fusing/ActorGraphInterpreter.scala:457-461
  pure def pushes(c: Contract): Contract = { ...c, sent: c.sent + 1, owed: c.owed + 1 }

  // The downstream gets the element that was pushed as number `element`.
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/impl/fusing/ActorGraphInterpreter.scala:209-223
  pure def receives(c: Contract, element: int): Contract = {
    ...c, received: c.received + 1, owed: c.owed - 1, isInOrder: c.isInOrder and element == c.received + 1,
  }

  // A failure drops what the downstream has not been offered yet.
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/impl/fusing/ActorGraphInterpreter.scala:263-268
  pure def fails(c: Contract, isOffered: bool): Contract = { ...c, owed: if (isOffered) 1 else 0 }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/impl/fusing/ActorGraphInterpreter.scala:231-239
  pure def cancels(c: Contract): Contract = { ...c, owed: 0 }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/impl/fusing/ActorGraphInterpreter.scala:887-920
  pure def aborts(c: Contract): Contract = { ...c, owed: 0 }

  // fraktor-added: the graph is dropped, and its memory with it. Pekko leaves that to the garbage collector.
  pure def releases(c: Contract): Contract = { ...c, isReleased: true }

  // `held` elements live, in `kept` blocks of memory.
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/impl/fusing/ActorGraphInterpreter.scala:225-229
  pure def contractHolds(c: Contract, held: int, kept: int): bool = and {
    c.isInOrder,
    held == c.owed,
    kept <= held + (if (c.isReleased) 0 else RESERVE),
  }
}
