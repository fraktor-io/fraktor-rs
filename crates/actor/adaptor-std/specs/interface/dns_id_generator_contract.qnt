// SPDX-License-Identifier: Apache-2.0
// spec-kind: interface
// spec-version: 0.2.0
//
// The ids that `EnhancedDoubleHashGenerator` draws from its two seeds.
//
// The model counts modulo 16. Sums that wrap around have the same low bits in every width, so these are
// the low four bits of each id.
//
// Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f
// impl: actor/src/main/scala/org/apache/pekko/io/dns/IdGenerator.scala:69-94
// spec: no counterpart.
// Differences: none.
module dns_id_generator_contract {
  // fraktor-added: the numbers of the reduced width.
  pure val MODULUS = 16

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/io/dns/IdGenerator.scala:78-80
  type State = { index: int, increment: int, count: int, drawn: Draw }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/io/dns/IdGenerator.scala:83
  type Draw = NothingDrawn | Drawn(int)

  // fraktor-added: the one state variable.
  var state: State

  // fraktor-added: the difference with the wrap-around of the reduced width.
  pure def wrappingSub(left: int, right: int): int = (left - right + MODULUS) % MODULUS

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/io/dns/IdGenerator.scala:78-80
  pure def seeded(index: int, increment: int): State = {
    index: index,
    increment: increment,
    count: 1,
    drawn: NothingDrawn,
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/io/dns/IdGenerator.scala:82-93
  pure def withDraw(s: State): State = {
    index: wrappingSub(s.index, s.increment),
    increment: wrappingSub(s.increment, s.count),
    count: (s.count + 1) % MODULUS,
    drawn: Drawn(s.index),
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/io/dns/IdGenerator.scala:78-80
  action init: bool = {
    nondet index = 0.to(MODULUS - 1).oneOf()
    nondet increment = 0.to(MODULUS - 1).oneOf()
    state' = seeded(index, increment)
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/io/dns/IdGenerator.scala:82-93
  action draw: bool = state' = withDraw(state)

  // fraktor-added: next-state relation of the model.
  action step: bool = draw

  // fraktor-added: negative control, the increment changes before the index moves by it.
  action mutantIncrementChangesFirst: bool = {
    pure val first = withDraw(seeded(1, 2))
    state' = withDraw({ ...first, index: wrappingSub(1, first.increment) })
  }

  // fraktor-added: negative control, the counter is not part of the increment.
  action mutantCounterIsLeftOut: bool = {
    pure val first = withDraw(seeded(1, 2))
    state' = withDraw(withDraw({ ...first, increment: 2 }))
  }

  // fraktor-added: negative control, a draw gives the index after the move.
  action mutantDrawsAfterMove: bool = {
    pure val first = withDraw(seeded(1, 2))
    state' = { ...first, drawn: Drawn(first.index) }
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/io/dns/IdGenerator.scala:82-93
  val invariant: bool = and {
    0 <= state.index and state.index < MODULUS,
    0 <= state.increment and state.increment < MODULUS,
    0 <= state.count and state.count < MODULUS,
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/io/dns/IdGenerator.scala:82-93
  run idsOfFixedSeedsTest = init
    .then(state' = seeded(1, 2))
    .then(draw).expect(state.drawn == Drawn(1) and invariant)
    .then(draw).expect(state.drawn == Drawn(15) and invariant)
    .then(draw).expect(state.drawn == Drawn(14) and invariant)
    .then(draw).expect(state.drawn == Drawn(15) and invariant)
    .then(draw).expect(state.drawn == Drawn(3) and invariant)
    .then(draw).expect(state.drawn == Drawn(11) and invariant)

  // fraktor-added: the negative control draws another second id.
  run mutantIncrementChangesFirstTest = init.then(mutantIncrementChangesFirst).expect(state.drawn != Drawn(15))

  // fraktor-added: the negative control draws another third id.
  run mutantCounterIsLeftOutTest = init.then(mutantCounterIsLeftOut).expect(state.drawn != Drawn(14))

  // fraktor-added: the negative control draws another first id.
  run mutantDrawsAfterMoveTest = init.then(mutantDrawsAfterMove).expect(state.drawn != Drawn(1))
}
