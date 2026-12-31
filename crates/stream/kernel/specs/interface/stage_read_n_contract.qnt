// SPDX-License-Identifier: Apache-2.0
// spec-kind: interface
// spec-version: 0.2.0
//
// What a stage with one inlet sees of `readN(in, n)(andThen, onClose)`, and what the handler of the inlet sees.
//
// Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f
// impl: stream/src/main/scala/org/apache/pekko/stream/stage/GraphStage.scala:1021-1045, stream/src/main/scala/org/apache/pekko/stream/stage/GraphStage.scala:1103-1138
// spec: stream-tests/src/test/scala/org/apache/pekko/stream/impl/GraphStageLogicSpec.scala:137-161, stream-tests/src/test/scala/org/apache/pekko/stream/impl/GraphStageLogicSpec.scala:166-191
// Differences: none.
//
// Every step runs until the graph rests. The stage keeps going after its inlet has closed. Its own handler
// leaves an element where it is, so the next read finds it. Element `n` is the n-th one that the sender gives.
module stage_read_n_contract {
  // fraktor-added: bound of the elements in one run of the model.
  pure val MAX_GIVEN = 4

  // fraktor-added: bound of the reads in one run of the model.
  pure val MAX_READS = 4

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/stage/GraphStage.scala:1038-1042
  pure val NO_READING: Reading = { left: 0, held: 0, again: false }

  // How the inlet ended.
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/stage/GraphStage.scala:1126-1137
  type End = Open | Completed | Failed

  // What the last call of `readN` was told: `requireNotReading` or `pull` may throw.
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/stage/GraphStage.scala:1036-1037
  type Answer = Accepted | AlreadyReading | InletClosed

  // The elements that a suspended read still wants and those that it has. If `again`, its `andThen` reads one more.
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/stage/GraphStage.scala:1112-1124
  type Reading = { left: int, held: int, again: bool }

  // What a replay compares. `handled` and `heard` belong to the handler of the inlet, and `closedBefore` is how
  // many `onClose` had run when it heard of the end. `passed` and `newest` are how many elements the last
  // `andThen` or `onClose` got, and the last of them.
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/stage/GraphStage.scala:1112-1137
  type Seen = {
    handled: int, heard: End, closedBefore: int,
    finished: int, closed: int, passed: int, newest: int, answer: Answer,
  }

  // fraktor-added: one record. `reads` counts the calls, and `gone` those that end without a function.
  type State = {
    seen: Seen, reading: Reading, end: End,
    demand: bool, waiting: bool, given: int, reads: int, gone: int,
  }

  // fraktor-added: the step that a replay plays.
  type Action =
    | Begin
    | Read({ count: int, again: bool })
    | Ask
    | Give
    | Finish
    | Fail
    | Idle

  // fraktor-added: the one state variable.
  var state: State

  // fraktor-added: names the step for the replay.
  var lastAction: Action

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/stage/GraphStage.scala:1021-1025
  pure val initial: State = {
    seen: {
      handled: 0, heard: Open, closedBefore: 0,
      finished: 0, closed: 0, passed: 0, newest: 0, answer: Accepted,
    },
    reading: NO_READING, end: Open,
    demand: false, waiting: false, given: 0, reads: 0, gone: 0,
  }

  // `andThen` gets `count` elements. The handler of the inlet is back by then, so `andThen` may read again.
  // Without an element to read nothing else changes.
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/stage/GraphStage.scala:1024-1045
  pure def finishedRead(s: State, given: int, count: int, again: bool, calls: int): State = {
    val continues = again and s.end == Open
    {
      seen: {
        handled: s.seen.handled, heard: s.seen.heard, closedBefore: s.seen.closedBefore,
        finished: s.seen.finished + 1, closed: s.seen.closed,
        passed: count, newest: if (count == 0) 0 else given,
        answer: if (again and not(continues)) InletClosed else Accepted,
      },
      reading: if (count == 0) s.reading else if (continues) { left: 1, held: 0, again: false } else NO_READING,
      end: s.end, demand: if (count == 0) s.demand else continues, waiting: s.waiting and count == 0,
      given: given, reads: s.reads + calls + (if (again) 1 else 0),
      gone: s.gone + (if (again and not(continues)) 1 else 0),
    }
  }

  // The first elements are missing, so the handler of the inlet makes way.
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/stage/GraphStage.scala:1035-1043
  pure def startedRead(s: State, count: int, again: bool): State = {
    val held = if (s.waiting) 1 else 0
    {
      seen: {
        handled: s.seen.handled, heard: s.seen.heard, closedBefore: s.seen.closedBefore,
        finished: s.seen.finished, closed: s.seen.closed,
        passed: s.seen.passed, newest: s.seen.newest, answer: Accepted,
      },
      reading: { left: count - held, held: held, again: again },
      end: s.end, demand: true, waiting: false, given: s.given, reads: s.reads + 1, gone: s.gone,
    }
  }

  // An element that was there is lost with the call.
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/stage/GraphStage.scala:1030-1037
  pure def refusedRead(s: State, answer: Answer): State = {
    seen: {
      handled: s.seen.handled, heard: s.seen.heard, closedBefore: s.seen.closedBefore,
      finished: s.seen.finished, closed: s.seen.closed,
      passed: s.seen.passed, newest: s.seen.newest, answer: answer,
    },
    reading: s.reading, end: s.end, demand: s.demand, waiting: false,
    given: s.given, reads: s.reads + 1, gone: s.gone + 1,
  }

  // The handler of the inlet has the element, or the read keeps it and pulls again.
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/stage/GraphStage.scala:1116-1124
  pure def keptElement(s: State): State = {
    val read = s.reading.left > 0
    {
      seen: {
        handled: s.seen.handled + (if (read) 0 else 1), heard: s.seen.heard, closedBefore: s.seen.closedBefore,
        finished: s.seen.finished, closed: s.seen.closed,
        passed: s.seen.passed, newest: s.seen.newest, answer: Accepted,
      },
      reading:
        if (read) { left: s.reading.left - 1, held: s.reading.held + 1, again: s.reading.again } else NO_READING,
      end: s.end, demand: read, waiting: not(read), given: s.given + 1, reads: s.reads, gone: s.gone,
    }
  }

  // A read that is under way ends. On a completion `onClose` gets its elements before the handler of the inlet
  // hears of it, and on a failure they are lost.
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/stage/GraphStage.scala:1126-1137
  pure def ended(s: State, end: End): State = {
    val read = s.reading.left > 0
    val closes = read and end == Completed
    val closed = s.seen.closed + (if (closes) 1 else 0)
    {
      seen: {
        handled: s.seen.handled, heard: end, closedBefore: closed,
        finished: s.seen.finished, closed: closed,
        passed: if (closes) s.reading.held else s.seen.passed,
        newest: if (not(closes)) s.seen.newest else if (s.reading.held == 0) 0 else s.given,
        answer: Accepted,
      },
      reading: NO_READING, end: end, demand: false, waiting: s.waiting,
      given: s.given, reads: s.reads, gone: s.gone + (if (read and not(closes)) 1 else 0),
    }
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream-tests/src/test/scala/org/apache/pekko/stream/impl/GraphStageLogicSpec.scala:166-168
  action init: bool = all { state' = initial, lastAction' = Begin }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/stage/GraphStage.scala:1021-1045
  action read(count: int, again: bool): bool = all {
    state.reads < MAX_READS, again implies count > 0,
    state' =
      if (count <= (if (state.waiting) 1 else 0)) finishedRead(state, state.given, count, again, 1)
      else if (state.reading.left > 0) refusedRead(state, AlreadyReading)
      else if (state.end != Open) refusedRead(state, InletClosed)
      else startedRead(state, count, again),
    lastAction' = Read({ count: count, again: again }),
  }

  // The stage pulls by itself, and a read that comes then does not pull again.
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/stage/GraphStage.scala:1037
  action ask: bool = all {
    state.end == Open, not(state.demand), not(state.waiting),
    state' = {
      seen: state.seen, reading: state.reading, end: state.end, demand: true, waiting: false,
      given: state.given, reads: state.reads, gone: state.gone,
    },
    lastAction' = Ask,
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/stage/GraphStage.scala:1116-1124
  action give: bool = all {
    state.end == Open, state.demand, state.given < MAX_GIVEN,
    state' =
      if (state.reading.left == 1)
        finishedRead(state, state.given + 1, state.reading.held + 1, state.reading.again, 0)
      else keptElement(state),
    lastAction' = Give,
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/stage/GraphStage.scala:1126-1130
  action finish: bool = all { state.end == Open, state' = ended(state, Completed), lastAction' = Finish }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/stage/GraphStage.scala:1132-1135
  action failInlet: bool = all { state.end == Open, state' = ended(state, Failed), lastAction' = Fail }

  // fraktor-added: terminal stutter once the reads have run out, so that Apalache reports no deadlock there.
  action idle: bool = all { state.reads >= MAX_READS, state' = state, lastAction' = Idle }

  // fraktor-added: a call of the stage, or a step of the sender.
  action step: bool = {
    nondet count = 0.to(3).oneOf()
    nondet again = Set(false, true).oneOf()
    any { read(count, again), ask, give, finish, failInlet, idle }
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/stage/GraphStage.scala:1037-1038
  val aReadingHasPulled: bool = state.reading.left > 0 implies (state.demand and state.end == Open)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/stage/GraphStage.scala:1116-1121
  val aReadingLeavesNoElement: bool = state.reading.left > 0 implies not(state.waiting)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/stage/GraphStage.scala:1126-1137
  val theHandlerHearsTheEnd: bool = state.seen.heard == state.end

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/stage/GraphStage.scala:1126-1130
  val onCloseRunsBeforeTheHandler: bool = state.end != Open implies state.seen.closedBefore == state.seen.closed

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/stage/GraphStage.scala:1132-1135
  val aFailureClosesNoRead: bool = state.end == Failed implies state.seen.closed == 0

  // Only a read that is under way stands in the way of another one.
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/stage/GraphStage.scala:1103-1105
  val onlyAReadingRefusesARead: bool = state.seen.answer == AlreadyReading implies state.reading.left > 0

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/stage/GraphStage.scala:1021-1045
  val everyReadIsAccountedFor: bool =
    state.reads == state.seen.finished + state.seen.closed + state.gone + (if (state.reading.left > 0) 1 else 0)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/stage/GraphStage.scala:1021-1138
  val invariant: bool = and {
    aReadingHasPulled,
    aReadingLeavesNoElement,
    theHandlerHearsTheEnd,
    onCloseRunsBeforeTheHandler,
    aFailureClosesNoRead,
    onlyAReadingRefusesARead,
    everyReadIsAccountedFor,
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream-tests/src/test/scala/org/apache/pekko/stream/impl/GraphStageLogicSpec.scala:166-168
  run aReadGetsItsElementsTest = init
    .then(read(2, false)).then(give).expect(state.seen.finished == 0 and state.demand and invariant)
    .then(give).expect(state.seen.finished == 1 and state.seen.passed == 2 and state.seen.newest == 2 and invariant)
    .then(ask).then(give).expect(state.seen.handled == 1 and state.seen.finished == 1 and invariant)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream-tests/src/test/scala/org/apache/pekko/stream/impl/GraphStageLogicSpec.scala:170-172
  run aCompletionPassesWhatWasReadTest = init
    .then(read(3, false)).then(give).then(give)
    .then(finish).expect(state.seen.closed == 1 and state.seen.passed == 2 and state.seen.newest == 2 and invariant)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream-tests/src/test/scala/org/apache/pekko/stream/impl/GraphStageLogicSpec.scala:184-191
  run aCompletionWithoutAnElementPassesNothingTest = init
    .then(read(1, false)).then(finish).expect(state.seen.closed == 1 and state.seen.passed == 0 and invariant)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream-tests/src/test/scala/org/apache/pekko/stream/impl/GraphStageLogicSpec.scala:174-182
  run aFailureOnlyReachesTheHandlerTest = init
    .then(read(3, false)).then(give).then(failInlet)
    .expect(state.seen.heard == Failed and state.seen.closed == 0 and state.seen.finished == 0 and invariant)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/stage/GraphStage.scala:1030-1045
  run aWaitingElementIsTheFirstTest = init
    .then(ask).then(give).then(read(1, false)).expect(state.seen.newest == 1 and not(state.demand) and invariant)
    .then(ask).then(give).then(read(2, false)).expect(state.reading.held == 1 and invariant)
    .then(give).expect(state.seen.passed == 2 and state.seen.newest == 3 and state.seen.handled == 2 and invariant)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/stage/GraphStage.scala:1036-1037
  run aSecondReadIsRefusedTest = init
    .then(ask).then(read(2, false)).then(read(1, false)).expect(state.seen.answer == AlreadyReading and invariant)
    .then(read(0, false)).expect(state.seen.finished == 1 and state.reading.left == 2 and invariant)
    .then(give).then(give).expect(state.seen.passed == 2 and state.seen.newest == 2 and invariant)

  // The handler of the inlet is back before `andThen` runs.
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/stage/GraphStage.scala:1120-1123
  run andThenMayReadAgainTest = init
    .then(read(1, true)).then(give).expect(state.seen.passed == 1 and state.reading.left == 1 and invariant)
    .then(give).expect(state.seen.finished == 2 and state.seen.newest == 2 and invariant)
    .then(ask).then(give).expect(state.seen.handled == 1 and invariant)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/stage/GraphStage.scala:1030-1037
  run aClosedInletHasOnlyItsLastElementTest = init
    .then(ask).then(give).then(finish).expect(state.waiting and invariant)
    .then(read(1, true)).expect(state.seen.passed == 1 and state.seen.answer == InletClosed and invariant)
    .then(read(2, false)).expect(state.seen.answer == InletClosed and state.seen.finished == 1 and invariant)
}
