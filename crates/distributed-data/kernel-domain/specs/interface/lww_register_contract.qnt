// SPDX-License-Identifier: Apache-2.0
// spec-kind: interface
// spec-version: 0.2.0
//
// A register that holds the last value written: a clock gives every write a timestamp, a merge keeps the write
// with the higher timestamp, and the lower node decides between two writes with the same one.
//
// A timestamp is a signed 64-bit number that wraps, as a JVM `Long` does. Only one write of a node may have a
// timestamp. If two have it, each side of a merge keeps its own value.
//
// Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f
// impl: distributed-data/src/main/scala/org/apache/pekko/cluster/ddata/LWWRegister.scala:23-53, distributed-data/src/main/scala/org/apache/pekko/cluster/ddata/LWWRegister.scala:58-59, distributed-data/src/main/scala/org/apache/pekko/cluster/ddata/LWWRegister.scala:166-178
// spec: distributed-data/src/test/scala/org/apache/pekko/cluster/ddata/LWWRegisterSpec.scala:31-109
// Differences: none.
module lww_register_contract {
  // fraktor-added: the highest signed 64-bit number.
  pure val HIGHEST = 9223372036854775807

  // fraktor-added: the lowest signed 64-bit number.
  pure val LOWEST = -9223372036854775808

  // fraktor-added: how many signed 64-bit numbers there are.
  pure val RANGE = 18446744073709551616

  // fraktor-added: two nodes, by their place in the order of `UniqueAddress`.
  pure val NODES = Set(1, 2)

  // fraktor-added: two values.
  pure val VALUES = Set(1, 2)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f distributed-data/src/test/scala/org/apache/pekko/cluster/ddata/LWWRegisterSpec.scala:41-59
  pure val TIMESTAMPS = Set(100, 101, 9223372036854775807, -9223372036854775808)

  // fraktor-added: what the wall clock shows, before and after the timestamps above.
  pure val WALL_CLOCKS = Set(0, 100, 200)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f distributed-data/src/main/scala/org/apache/pekko/cluster/ddata/LWWRegister.scala:23-53
  type Clock = FixedClock(int) | DefaultClock(int) | ReverseClock(int)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f distributed-data/src/main/scala/org/apache/pekko/cluster/ddata/LWWRegister.scala:123
  type Register = { node: int, value: int, timestamp: int }

  // fraktor-added: names one of the two registers of the model.
  type Side = Left | Right

  // fraktor-added: what the last call answered. `was` is the timestamp that the clock was given.
  type Answer =
    | Created
    | Written({ was: int })
    | Merged({ mine: Register, theirs: Register, changed: bool })

  // fraktor-added: two registers and the last answer.
  type State = { left: Register, right: Register, answer: Answer }

  // fraktor-added: the call that a replay makes. A mutant makes the same call and expects another answer.
  type Action =
    | Init
    | Create({ side: Side, node: int, value: int, clock: Clock })
    | Write({ side: Side, node: int, value: int, clock: Clock })
    | Merge({ side: Side })
    | MutantHigherNodeWins({ side: Side })
    | MutantEarlierWriteWins({ side: Side })
    | MutantTieTakesTheirs({ side: Side })
    | MutantClockIgnoresRegister({ side: Side, node: int, value: int, clock: Clock })

  // fraktor-added: the one state variable.
  var state: State

  // fraktor-added: names the call for the replay.
  var lastAction: Action

  // fraktor-added: one write on each of the two nodes.
  pure val initial: State = {
    left: { node: 1, value: 1, timestamp: 100 },
    right: { node: 2, value: 2, timestamp: 100 },
    answer: Created,
  }

  // fraktor-added: the other register of the model.
  pure def opposite(side: Side): Side = if (side == Left) Right else Left

  // fraktor-added: the register that a side names.
  pure def registerAt(s: State, side: Side): Register = if (side == Left) s.left else s.right

  // fraktor-added: the state with one register replaced.
  pure def withRegister(s: State, side: Side, r: Register, answer: Answer): State =
    if (side == Left) { left: r, right: s.right, answer: answer } else { left: s.left, right: r, answer: answer }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f distributed-data/src/main/scala/org/apache/pekko/cluster/ddata/LWWRegister.scala:35
  pure def wrapped(n: int): int = if (n > HIGHEST) n - RANGE else if (n < LOWEST) n + RANGE else n

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f distributed-data/src/main/scala/org/apache/pekko/cluster/ddata/LWWRegister.scala:33-47
  pure def nextTimestamp(clock: Clock, current: int): int = match clock {
    | FixedClock(timestamp) => timestamp
    | DefaultClock(now) => if (now >= wrapped(current + 1)) now else wrapped(current + 1)
    | ReverseClock(now) => if (wrapped(-now) <= wrapped(current - 1)) wrapped(-now) else wrapped(current - 1)
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f distributed-data/src/main/scala/org/apache/pekko/cluster/ddata/LWWRegister.scala:174-178
  pure def kept(mine: Register, theirs: Register): Register =
    if (theirs.timestamp > mine.timestamp) theirs
    else if (theirs.timestamp < mine.timestamp) mine
    else if (theirs.node < mine.node) theirs
    else mine

  // fraktor-added: the state after a merge that kept a register.
  pure def mergedTo(s: State, side: Side, r: Register): State = {
    val mine = registerAt(s, side)
    withRegister(s, side, r, Merged({ mine: mine, theirs: registerAt(s, opposite(side)), changed: r != mine }))
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f distributed-data/src/main/scala/org/apache/pekko/cluster/ddata/LWWRegister.scala:91-95
  pure def mergeHolds(s: State, side: Side): bool = match s.answer {
    | Merged(merge) => {
        val now = registerAt(s, side)
        and {
          now == merge.mine or now == merge.theirs,
          now.timestamp >= merge.mine.timestamp and now.timestamp >= merge.theirs.timestamp,
          merge.mine.timestamp == merge.theirs.timestamp implies
            (now.node <= merge.mine.node and now.node <= merge.theirs.node),
          (merge.mine.timestamp == merge.theirs.timestamp and merge.mine.node == merge.theirs.node) implies
            now == merge.mine,
          merge.changed iff now != merge.mine,
        }
      }
    | _ => false
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f distributed-data/src/main/scala/org/apache/pekko/cluster/ddata/LWWRegister.scala:38-51
  pure def writeHolds(s: State, side: Side, node: int, value: int, clock: Clock): bool = {
    val now = registerAt(s, side)
    match s.answer {
      | Written(write) => and {
          now.node == node and now.value == value,
          match clock {
            | FixedClock(timestamp) => now.timestamp == timestamp
            | DefaultClock(wall) => now.timestamp >= wall and (now.timestamp > write.was or write.was == HIGHEST)
            | ReverseClock(wall) => now.timestamp <= -wall and (now.timestamp < write.was or write.was == LOWEST)
          },
        }
      | _ => false
    }
  }

  // fraktor-added: starts with one write on each side.
  action init: bool = all { state' = initial, lastAction' = Init }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f distributed-data/src/main/scala/org/apache/pekko/cluster/ddata/LWWRegister.scala:58-59
  action create(side: Side, node: int, value: int, clock: Clock): bool = all {
    state' = withRegister(state, side,
      { node: node, value: value, timestamp: nextTimestamp(clock, 0) }, Written({ was: 0 })),
    lastAction' = Create({ side: side, node: node, value: value, clock: clock }),
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f distributed-data/src/main/scala/org/apache/pekko/cluster/ddata/LWWRegister.scala:171-172
  action write(side: Side, node: int, value: int, clock: Clock): bool = {
    val was = registerAt(state, side).timestamp
    all {
      state' = withRegister(state, side,
        { node: node, value: value, timestamp: nextTimestamp(clock, was) }, Written({ was: was })),
      lastAction' = Write({ side: side, node: node, value: value, clock: clock }),
    }
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f distributed-data/src/main/scala/org/apache/pekko/cluster/ddata/LWWRegister.scala:174-178
  action merge(side: Side): bool = all {
    state' = mergedTo(state, side, kept(registerAt(state, side), registerAt(state, opposite(side)))),
    lastAction' = Merge({ side: side }),
  }

  // fraktor-added: next-state relation of the model.
  action step: bool = {
    nondet side = Set(Left, Right).oneOf()
    nondet node = NODES.oneOf()
    nondet value = VALUES.oneOf()
    nondet timestamp = TIMESTAMPS.oneOf()
    nondet now = WALL_CLOCKS.oneOf()
    any {
      create(side, node, value, FixedClock(timestamp)),
      create(side, node, value, DefaultClock(now)),
      create(side, node, value, ReverseClock(now)),
      write(side, node, value, FixedClock(timestamp)),
      write(side, node, value, DefaultClock(now)),
      write(side, node, value, ReverseClock(now)),
      merge(side),
    }
  }

  // fraktor-added: negative control, a tie that the higher node wins.
  action mutantHigherNodeWins(side: Side): bool = {
    val mine = registerAt(state, side)
    val theirs = registerAt(state, opposite(side))
    all {
      mine.timestamp == theirs.timestamp and mine.node < theirs.node,
      state' = mergedTo(state, side, theirs),
      lastAction' = MutantHigherNodeWins({ side: side }),
    }
  }

  // fraktor-added: negative control, a merge that keeps the earlier write.
  action mutantEarlierWriteWins(side: Side): bool = {
    val mine = registerAt(state, side)
    val theirs = registerAt(state, opposite(side))
    all {
      mine.timestamp > theirs.timestamp,
      state' = mergedTo(state, side, theirs),
      lastAction' = MutantEarlierWriteWins({ side: side }),
    }
  }

  // fraktor-added: negative control, a merge that takes the other value of the same node and timestamp.
  action mutantTieTakesTheirs(side: Side): bool = {
    val mine = registerAt(state, side)
    val theirs = registerAt(state, opposite(side))
    all {
      mine.timestamp == theirs.timestamp and mine.node == theirs.node and mine.value != theirs.value,
      state' = mergedTo(state, side, theirs),
      lastAction' = MutantTieTakesTheirs({ side: side }),
    }
  }

  // fraktor-added: negative control, a default clock that goes back with the wall clock.
  action mutantClockIgnoresRegister(side: Side, node: int, value: int, now: int): bool = {
    val was = registerAt(state, side).timestamp
    all {
      now <= was,
      state' = withRegister(state, side, { node: node, value: value, timestamp: now }, Written({ was: was })),
      lastAction' = MutantClockIgnoresRegister({ side: side, node: node, value: value, clock: DefaultClock(now) }),
    }
  }

  // fraktor-added: every timestamp is a signed 64-bit number.
  val timestampsAreLongs: bool = and {
    LOWEST <= state.left.timestamp and state.left.timestamp <= HIGHEST,
    LOWEST <= state.right.timestamp and state.right.timestamp <= HIGHEST,
  }

  // fraktor-added: what the last call promises.
  val answerHolds: bool = match lastAction {
    | Init => state.answer == Created
    | Create(call) => writeHolds(state, call.side, call.node, call.value, call.clock)
    | Write(call) => writeHolds(state, call.side, call.node, call.value, call.clock)
    | Merge(call) => mergeHolds(state, call.side)
    | MutantHigherNodeWins(call) => mergeHolds(state, call.side)
    | MutantEarlierWriteWins(call) => mergeHolds(state, call.side)
    | MutantTieTakesTheirs(call) => mergeHolds(state, call.side)
    | MutantClockIgnoresRegister(call) => writeHolds(state, call.side, call.node, call.value, call.clock)
  }

  // fraktor-added: everything that a caller can rely on.
  val invariant: bool = timestampsAreLongs and answerHolds

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f distributed-data/src/test/scala/org/apache/pekko/cluster/ddata/LWWRegisterSpec.scala:40-55
  run laterWriteTest = init
    .then(create(Left, 1, 1, FixedClock(100))).then(create(Right, 2, 2, FixedClock(101)))
    .then(merge(Left)).expect(state.left == { node: 2, value: 2, timestamp: 101 } and invariant)
    .then(merge(Right)).expect(state.right == { node: 2, value: 2, timestamp: 101 } and invariant)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f distributed-data/src/test/scala/org/apache/pekko/cluster/ddata/LWWRegisterSpec.scala:57-67
  run leastNodeTest = init
    .then(merge(Left)).expect(state.left.value == 1 and invariant)
    .then(merge(Right)).expect(state.right.value == 1 and state.right.node == 1 and invariant)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f distributed-data/src/test/scala/org/apache/pekko/cluster/ddata/LWWRegisterSpec.scala:69-79
  run defaultClockTest = init
    .then(create(Left, 1, 1, DefaultClock(100))).expect(state.left.timestamp == 100 and invariant)
    .then(write(Left, 1, 2, DefaultClock(100))).expect(state.left.timestamp == 101 and invariant)
    .then(write(Left, 1, 1, DefaultClock(200))).expect(state.left.timestamp == 200 and invariant)
    .then(write(Left, 1, 2, DefaultClock(0))).expect(state.left.timestamp == 201 and invariant)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f distributed-data/src/test/scala/org/apache/pekko/cluster/ddata/LWWRegisterSpec.scala:98-109
  run firstWriteTest = init
    .then(create(Left, 1, 1, ReverseClock(100))).expect(state.left.timestamp == -100 and invariant)
    .then(create(Right, 1, 1, ReverseClock(100)))
    .then(write(Right, 1, 2, ReverseClock(100))).expect(state.right.timestamp == -101 and invariant)
    .then(merge(Left)).expect(state.left.value == 1 and invariant)
    .then(merge(Right)).expect(state.right.value == 1 and invariant)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f distributed-data/src/main/scala/org/apache/pekko/cluster/ddata/LWWRegister.scala:33-47
  run wrapTest = init
    .then(write(Left, 1, 1, FixedClock(HIGHEST)))
    .then(write(Left, 1, 2, DefaultClock(200))).expect(state.left.timestamp == 200 and invariant)
    .then(write(Left, 1, 1, FixedClock(LOWEST)))
    .then(write(Left, 1, 2, ReverseClock(200))).expect(state.left.timestamp == -200 and invariant)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f distributed-data/src/main/scala/org/apache/pekko/cluster/ddata/LWWRegister.scala:178
  run sameWriteTwiceTest = init
    .then(create(Right, 1, 2, FixedClock(100)))
    .then(merge(Left)).expect(state.left.value == 1 and invariant)
    .then(merge(Right)).expect(state.right.value == 2 and invariant)

  // fraktor-added: this negative control breaks the contract.
  run mutantHigherNodeWinsTest = init.then(mutantHigherNodeWins(Left)).expect(not(answerHolds))

  // fraktor-added: this negative control breaks the contract.
  run mutantEarlierWriteWinsTest = init.then(write(Left, 1, 1, FixedClock(101)))
    .then(mutantEarlierWriteWins(Left)).expect(not(answerHolds))

  // fraktor-added: this negative control breaks the contract.
  run mutantTieTakesTheirsTest = init.then(write(Right, 1, 2, FixedClock(100)))
    .then(mutantTieTakesTheirs(Left)).expect(not(answerHolds))

  // fraktor-added: this negative control breaks the contract.
  run mutantClockIgnoresRegisterTest = init.then(mutantClockIgnoresRegister(Left, 1, 2, 100))
    .expect(not(answerHolds))
}
