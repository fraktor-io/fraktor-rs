// SPDX-License-Identifier: Apache-2.0
// spec-kind: impl
// spec-version: 0.2.0
//
// The numbers that stand for the subscription timers of `groupBy` (`TimerNumbers`, #3163).
//
// A key without a timer takes the number that was given back last, or else the next new one. A key with a timer keeps
// its number. A cancelled timer and one that fires give their number back.
//
// | spec | Rust |
// |---|---|
// | `issued`, `buffer`, `freeLen` | the fields of `TimerNumbers` |
// | `book`, `replace` | `TimerNumbers::book`, called by `Core::book_timeout` |
// | `cancel`, `timeOut` | `TimerNumbers::release`, called by `Core::unbook` |
// | `seen.active` | the active timers of the stage in its `StageTimerRegistry` |
//
// With three keys, seven steps reach every state and take each action once from it. A booking that is refused because
// all numbers below `u32::MAX` are booked is left to `timer_numbers_refused_iff_all_booked` in
// `tools/lean/product/StreamDomain/TimerNumbers.lean`.
//
// Rust-specific transitions (docs/guides/testing-and-verification.md 4.1): `book` and `release` run no code of a user
// and hold nothing that a `Drop` would give back.
//
// Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f
// impl: stream/src/main/scala/org/apache/pekko/stream/impl/fusing/StreamOfStreams.scala:447-449, stream/src/main/scala/org/apache/pekko/stream/impl/fusing/StreamOfStreams.scala:500-502, stream/src/main/scala/org/apache/pekko/stream/impl/fusing/StreamOfStreams.scala:511-520, stream/src/main/scala/org/apache/pekko/stream/impl/fusing/StreamOfStreams.scala:544-545, stream/src/main/scala/org/apache/pekko/stream/stage/GraphStage.scala:1966-1971, stream/src/main/scala/org/apache/pekko/stream/stage/GraphStage.scala:1999-2005, stream/src/main/scala/org/apache/pekko/stream/stage/GraphStage.scala:2091-2095
// spec: no counterpart.
// Differences: Pekko names a timer by its key and has no numbers.
module timer_numbers_impl {
  import timer_numbers_rules as contract from "../boundary/timer_numbers_boundary"

  // fraktor-added: the substream keys. Two booked keys and a free number, or the other way round, need three.
  pure val KEYS = Set(0, 1, 2)

  // fraktor-added: stands for a key without a timer.
  pure val NO_NUMBER = -1

  // fraktor-added: the fields of `TimerNumbers`, the number of each key, and the contract state.
  type State = { issued: int, buffer: int -> int, freeLen: int, booked: int -> int, seen: contract::Contract }

  // fraktor-added: the step that a replay plays.
  type Action = Init | Book({ key: int }) | Replace({ key: int }) | Cancel({ key: int }) | TimeOut({ key: int })

  // fraktor-added: the one state variable.
  var state: State

  // fraktor-added: names the step for the replay.
  var lastAction: Action

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/stage/GraphStage.scala:1955
  pure val initial: State = {
    issued: 0,
    buffer: KEYS.mapBy(_ => 0),
    freeLen: 0,
    booked: KEYS.mapBy(_ => NO_NUMBER),
    seen: contract::initial,
  }

  // fraktor-added: the numbers that were given back.
  pure def freeNumbers(s: State): Set[int] = KEYS.filter(at => at < s.freeLen).map(at => s.buffer.get(at))

  // fraktor-added: the keys that have a timer.
  pure def bookedKeys(s: State): Set[int] = KEYS.filter(key => s.booked.get(key) != NO_NUMBER)

  // fraktor-added: the numbers that stand for a timer.
  pure def bookedNumbers(s: State): Set[int] = bookedKeys(s).map(key => s.booked.get(key))

  // fraktor-added: the number of the next first booking.
  pure def nextNumber(s: State): int = if (s.freeLen > 0) s.buffer.get(s.freeLen - 1) else s.issued

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/impl/fusing/StreamOfStreams.scala:447-449
  pure def bookedFirst(s: State, key: int): State = {
    issued: if (s.freeLen > 0) s.issued else s.issued + 1,
    buffer: s.buffer,
    freeLen: if (s.freeLen > 0) s.freeLen - 1 else 0,
    booked: s.booked.set(key, nextNumber(s)),
    seen: contract::schedules(s.seen, nextNumber(s), false),
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/impl/fusing/StreamOfStreams.scala:544-545
  pure def released(s: State, key: int): State = {
    issued: s.issued,
    buffer: s.buffer.set(s.freeLen, s.booked.get(key)),
    freeLen: s.freeLen + 1,
    booked: s.booked.set(key, NO_NUMBER),
    seen: contract::ends(s.seen, s.booked.get(key)),
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/stage/GraphStage.scala:1955
  action init: bool = all { state' = initial, lastAction' = Init }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/impl/fusing/StreamOfStreams.scala:447-449
  action book(key: int): bool = all {
    state.booked.get(key) == NO_NUMBER,
    state' = bookedFirst(state, key),
    lastAction' = Book({ key: key }),
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/stage/GraphStage.scala:1999-2005
  action replace(key: int): bool = all {
    state.booked.get(key) != NO_NUMBER,
    state' = { ...state, seen: contract::schedules(state.seen, state.booked.get(key), true) },
    lastAction' = Replace({ key: key }),
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/impl/fusing/StreamOfStreams.scala:544-545
  action cancel(key: int): bool = all {
    state.booked.get(key) != NO_NUMBER,
    state' = released(state, key),
    lastAction' = Cancel({ key: key }),
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/impl/fusing/StreamOfStreams.scala:511-520
  action timeOut(key: int): bool = all {
    state.booked.get(key) != NO_NUMBER,
    state' = released(state, key),
    lastAction' = TimeOut({ key: key }),
  }

  // fraktor-added: next-state relation of the model.
  action step: bool = {
    nondet key = oneOf(KEYS)
    any { book(key), replace(key), cancel(key), timeOut(key) }
  }

  // fraktor-added: negative control, `TimerNumbers::release` does nothing.
  action mutantReleaseDoesNothing(key: int): bool = all {
    state.booked.get(key) != NO_NUMBER,
    state' = { ...released(state, key), buffer: state.buffer, freeLen: state.freeLen },
    lastAction' = Cancel({ key: key }),
  }

  // fraktor-added: negative control, `TimerNumbers::book` leaves the number that it gives out among the free ones.
  action mutantBookKeepsTheFreeNumber(key: int): bool = all {
    state.booked.get(key) == NO_NUMBER,
    state' = { ...bookedFirst(state, key), freeLen: state.freeLen },
    lastAction' = Book({ key: key }),
  }

  // fraktor-added: negative control, a replacement takes a new number.
  action mutantReplaceTakesANewNumber(key: int): bool = all {
    state.booked.get(key) != NO_NUMBER,
    state' = bookedFirst(state, key),
    lastAction' = Replace({ key: key }),
  }

  // fraktor-added: the walks of `mutantReleaseDoesNothing`.
  action mutantStepReleaseDoesNothing: bool = {
    nondet key = oneOf(KEYS)
    any { step, mutantReleaseDoesNothing(key) }
  }

  // fraktor-added: the walks of `mutantBookKeepsTheFreeNumber`.
  action mutantStepBookKeepsTheFreeNumber: bool = {
    nondet key = oneOf(KEYS)
    any { step, mutantBookKeepsTheFreeNumber(key) }
  }

  // fraktor-added: the walks of `mutantReplaceTakesANewNumber`.
  action mutantStepReplaceTakesANewNumber: bool = {
    nondet key = oneOf(KEYS)
    any { step, mutantReplaceTakesANewNumber(key) }
  }

  // fraktor-added: a number is either free or booked.
  val freeAndBookedAreDisjoint: bool = freeNumbers(state).intersect(bookedNumbers(state)) == Set()

  // fraktor-added: every number that was ever issued is free or booked, so no number is lost.
  val numbersAreGapFree: bool = freeNumbers(state).union(bookedNumbers(state)) == KEYS.filter(n => n < state.issued)

  // fraktor-added: no number is free twice, and no two keys share one.
  val eachNumberIsThereOnce: bool = and {
    freeNumbers(state).size() == state.freeLen,
    bookedNumbers(state).size() == bookedKeys(state).size(),
  }

  // fraktor-added: the promise, and what it rests on.
  val invariant: bool = and {
    contract::contractHolds(state.seen),
    state.seen.active == bookedNumbers(state),
    state.issued <= KEYS.size(),
    freeAndBookedAreDisjoint,
    numbersAreGapFree,
    eachNumberIsThereOnce,
  }

  // fraktor-added: numbers that were given back come before new ones, the last one first.
  run theLastFreeNumberComesFirstTest = init
    .then(book(0)).then(book(1)).then(book(2)).expect(bookedNumbers(state) == KEYS and invariant)
    .then(cancel(0)).then(timeOut(2)).expect(state.freeLen == 2 and invariant)
    .then(book(0)).expect(state.booked.get(0) == 2 and invariant)
    .then(book(2)).expect(state.booked.get(2) == 0 and state.issued == 3 and invariant)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/stage/GraphStage.scala:1999-2005
  run aKeyReplacesItsOwnTimerTest = init
    .then(book(0)).then(book(1)).then(replace(0)).expect(state.booked.get(0) == 0 and invariant)
    .then(book(2)).expect(state.booked.get(2) == 2 and invariant)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/impl/fusing/StreamOfStreams.scala:511-520
  run aTimeoutGivesTheNumberBackTest = init
    .then(book(0)).then(book(1)).then(timeOut(1)).expect(state.seen.active == Set(0) and invariant)
    .then(book(2)).expect(state.booked.get(2) == 1 and state.issued == 2 and invariant)
    .then(timeOut(0)).then(timeOut(2)).expect(state.seen.active == Set() and invariant)
    .then(book(1)).expect(state.booked.get(1) == 1 and invariant)

  // fraktor-added: a full round brings the same numbers back, so `issued` does not grow with the substreams.
  run roundsDoNotGrowTheNumbersTest = init
    .then(book(0)).then(cancel(0)).then(book(1)).then(timeOut(1)).then(book(2)).then(cancel(2)).then(book(0))
    .expect(state.booked.get(0) == 0 and state.issued == 1 and invariant)

  // fraktor-added: the number that nobody gave back is neither free nor booked, and the next booking takes a new one.
  run mutantReleaseDoesNothingTest = init
    .then(book(0)).then(mutantReleaseDoesNothing(0))
    .expect(contract::contractHolds(state.seen) and not(numbersAreGapFree) and not(invariant))
    .then(book(1)).expect(state.booked.get(1) == 1)

  // fraktor-added: the second key takes the timer of the first one.
  run mutantBookKeepsTheFreeNumberTest = init
    .then(book(0)).then(cancel(0)).then(mutantBookKeepsTheFreeNumber(0))
    .expect(not(freeAndBookedAreDisjoint) and not(invariant))
    .then(book(1)).expect(state.booked.get(1) == 0 and not(contract::contractHolds(state.seen)))

  // fraktor-added: the old timer of the key stays booked, and no key has its number.
  run mutantReplaceTakesANewNumberTest = init
    .then(book(0)).then(mutantReplaceTakesANewNumber(0))
    .expect(state.booked.get(0) == 1 and not(numbersAreGapFree) and not(invariant))
}
