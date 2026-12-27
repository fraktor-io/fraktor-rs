// SPDX-License-Identifier: Apache-2.0
// spec-kind: boundary
// spec-version: 0.2.0
//
// What a connection promises about the elements it holds and the memory it keeps for them (#101,
// `crates/stream/kernel/specs/impl/connection_cell_impl.qnt`).
//
// - An element lives exactly as long as the connection can still offer it to the downstream. A completion and a
//   failure keep it, and a pull, a grab and the cancellation of an open upstream end it.
// - A connection that a stage owns keeps at most one block of memory beside those of its elements. One that no stage
//   owns keeps none.
//
// Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f
// impl: stream/src/main/scala/org/apache/pekko/stream/impl/fusing/GraphInterpreter.scala:117-127, stream/src/main/scala/org/apache/pekko/stream/impl/fusing/GraphInterpreter.scala:884-935, stream/src/main/scala/org/apache/pekko/stream/stage/GraphStage.scala:735-829
// spec: stream-tests/src/test/scala/org/apache/pekko/stream/impl/fusing/GraphInterpreterPortsSpec.scala:98-110, stream-tests/src/test/scala/org/apache/pekko/stream/impl/fusing/GraphInterpreterPortsSpec.scala:351-417, stream-tests/src/test/scala/org/apache/pekko/stream/impl/fusing/GraphInterpreterPortsSpec.scala:685-715, stream-tests/src/test/scala/org/apache/pekko/stream/impl/fusing/GraphInterpreterPortsSpec.scala:1069-1107
// Differences: Pekko has no destructors and leaves an element that was not grabbed in the slot when the downstream
// pulls. It can no longer be grabbed there. fraktor drops it at the pull.
module connection_cell_rules {
  // What a stage can see of the connection. `isEnded` says that the upstream has completed or failed, and `isOwned`
  // that one of the two stages has not stopped.
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/impl/fusing/GraphInterpreter.scala:117-127
  type Contract = { hasPending: bool, hasAvailable: bool, isEnded: bool, isOwned: bool }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/impl/fusing/GraphInterpreter.scala:127
  pure val initial: Contract = { hasPending: false, hasAvailable: false, isEnded: false, isOwned: true }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/stage/GraphStage.scala:872-881
  pure def pushes(c: Contract): Contract = { ...c, hasPending: true }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/impl/fusing/GraphInterpreter.scala:709-718
  pure def delivers(c: Contract): Contract = { ...c, hasPending: false, hasAvailable: c.hasPending }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream-tests/src/test/scala/org/apache/pekko/stream/impl/fusing/GraphInterpreterPortsSpec.scala:98-110
  pure def pulls(c: Contract): Contract = { ...c, hasAvailable: false }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/stage/GraphStage.scala:799-829
  pure def grabs(c: Contract): Contract = { ...c, hasAvailable: false }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/impl/fusing/GraphInterpreter.scala:920-935
  pure def cancels(c: Contract): Contract = { ...c, hasPending: false, hasAvailable: c.hasAvailable and c.isEnded }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/impl/fusing/GraphInterpreter.scala:884-917
  pure def ends(c: Contract): Contract = { ...c, isEnded: true }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/impl/fusing/GraphInterpreter.scala:801-822
  pure def releases(c: Contract): Contract = { ...c, isOwned: false }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/impl/fusing/GraphInterpreter.scala:398-409
  pure def clears(c: Contract): Contract = { ...c, hasPending: false, hasAvailable: false, isOwned: false }

  // fraktor-added: the elements that the connection can still offer.
  pure def offered(c: Contract): int = (if (c.hasPending) 1 else 0) + (if (c.hasAvailable) 1 else 0)

  // `held` elements live in the connection, and it keeps `kept` blocks of memory.
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/impl/fusing/GraphInterpreter.scala:117-127
  pure def contractHolds(c: Contract, held: int, kept: int): bool = and {
    held == offered(c),
    kept <= held + (if (c.isOwned) 1 else 0),
  }
}
