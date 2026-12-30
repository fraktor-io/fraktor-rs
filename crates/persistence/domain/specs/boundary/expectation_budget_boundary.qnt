// SPDX-License-Identifier: Apache-2.0
// spec-kind: boundary
// spec-version: 0.2.0
//
// The time that an expectation of a testkit has left, and what each turn costs of it (#3780).
//
// A turn goes from one look to the next. It runs the actors, and waits for as long as it is told, or
// until there is work for them. The interval of an expectation is never below one unit.
//
// | spec | Rust |
// |---|---|
// | `begin` | `ExpectationBudget::new` |
// | `turn` | `ExpectationBudget::after_turn` |
// | `wait`, `usedUp` | `ExpectationBudget::next_wait`, `ExpectationBudget::is_used_up` |
//
// A unit is one millisecond, `ExpectationBudget::LEAST_INTERVAL`. The replay is
// crates/persistence/adaptor-std/tests/quint_replays/expectation_budget_mbt_test.rs. The testkits
// that use the budget follow persisted_expectation_contract.
//
// Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f
// impl: testkit/src/main/scala/org/apache/pekko/testkit/TestKit.scala:329-358, testkit/src/main/scala/org/apache/pekko/testkit/TestKit.scala:371-396
// spec: no counterpart.
// Differences: none in the answers. The actors of Pekko run beside the assertion, and here a turn may
// run them itself. So a turn that takes longer than the interval costs one interval only.
module expectation_budget_rules {
  // `elapsed` is the time that all turns took, `allowed` one interval for each turn, and `waited` one
  // interval for each turn that took as long as it was told to wait.
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f testkit/src/main/scala/org/apache/pekko/testkit/TestKit.scala:329-358
  type Contract = { limit: int, elapsed: int, allowed: int, waited: int, usedUp: bool }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f testkit/src/main/scala/org/apache/pekko/testkit/TestKit.scala:330-331
  pure def begins(limit: int, usedUp: bool): Contract =
    { limit: limit, elapsed: 0, allowed: 0, waited: 0, usedUp: usedUp }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f testkit/src/main/scala/org/apache/pekko/testkit/TestKit.scala:350-353
  pure def turnEnds(c: Contract, interval: int, told: int, took: int, usedUp: bool): Contract = {
    ...c,
    elapsed: c.elapsed + took,
    allowed: c.allowed + interval,
    waited: c.waited + if (took >= told) interval else 0,
    usedUp: usedUp,
  }

  // The time is not up before the limit, nor before as many looks as in Pekko. It is up once the
  // turns that waited as told have had the intervals of the limit.
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f testkit/src/main/scala/org/apache/pekko/testkit/TestKit.scala:346-353
  pure def contractHolds(c: Contract): bool = and {
    c.usedUp implies c.elapsed >= c.limit,
    c.usedUp implies c.allowed >= c.limit,
    c.waited >= c.limit implies c.usedUp,
  }
}

module expectation_budget_boundary {
  import expectation_budget_rules as contract
  import expectation_budget_rules.contractHolds

  // fraktor-added: limits of a test, none and more than one interval among them.
  pure val LIMITS = 0.to(5)

  // fraktor-added: intervals of a test. An interval of 0 is raised to 1.
  pure val INTERVALS = 0.to(3)

  // fraktor-added: how long a turn takes: no time, as long as told, and longer than any interval.
  pure val TIMES = 0.to(4)

  // fraktor-added: the budget, what it tells the expectation, and what the expectation has seen.
  type State = { left: int, interval: int, wait: int, usedUp: bool, seen: contract::Contract }

  // fraktor-added: the state of the run.
  var state: State

  // fraktor-added: an expectation without time.
  pure val initial: State =
    { left: 0, interval: 1, wait: 0, usedUp: true, seen: contract::begins(0, true) }

  // fraktor-added: the lesser of two numbers.
  pure def lesser(a: int, b: int): int = if (a < b) a else b

  // fraktor-added: the greater of two numbers.
  pure def greater(a: int, b: int): int = if (a < b) b else a

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f testkit/src/main/scala/org/apache/pekko/testkit/TestKit.scala:353-357
  pure def waitOf(left: int, interval: int): int = lesser(left, interval)

  // fraktor-added: what is left after a turn that took `took`.
  pure def leftAfter(left: int, interval: int, took: int): int =
    greater(0, left - lesser(took, interval))

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f testkit/src/main/scala/org/apache/pekko/testkit/TestKit.scala:330-331
  pure def begun(s: State, limit: int, interval: int): State = {
    left: limit,
    interval: interval,
    wait: waitOf(limit, interval),
    usedUp: limit == 0,
    seen: contract::begins(limit, limit == 0),
  }

  // fraktor-added: the state with `left` after a turn that took `took`.
  pure def turned(s: State, took: int, left: int): State = {
    left: left,
    interval: s.interval,
    wait: waitOf(left, s.interval),
    usedUp: left == 0,
    seen: contract::turnEnds(s.seen, s.interval, s.wait, took, left == 0),
  }

  // fraktor-added: the first state.
  action init: bool = state' = initial

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f testkit/src/main/scala/org/apache/pekko/testkit/TestKit.scala:329-331
  action begin: bool = {
    nondet limit = LIMITS.oneOf()
    nondet interval = INTERVALS.oneOf()
    state' = begun(state, limit, greater(1, interval))
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f testkit/src/main/scala/org/apache/pekko/testkit/TestKit.scala:346-353
  action turn: bool = {
    nondet took = TIMES.oneOf()
    all {
      not(state.usedUp),
      state' = turned(state, took, leftAfter(state.left, state.interval, took)),
    }
  }

  // fraktor-added: next-state relation of the model.
  action step: bool = any { begin, turn }

  // fraktor-added: negative control, all the work of a turn counts.
  action mutantChargesAllTheWork: bool = all {
    state.left > state.interval,
    state' = turned(state, 4, greater(0, state.left - 4)),
  }

  // fraktor-added: negative control, a turn that ends early costs a whole interval.
  action mutantChargesAWholeInterval: bool = all {
    not(state.usedUp),
    state' = turned(state, 0, greater(0, state.left - state.interval)),
  }

  // fraktor-added: negative control, a turn that worked costs nothing.
  action mutantChargesNoWork: bool = all {
    not(state.usedUp),
    state' = turned(state, 4, state.left),
  }

  // fraktor-added: negative control, an interval of 0 stays 0.
  action mutantKeepsAnIntervalOfZero: bool = state' = begun(state, 2, 0)

  // fraktor-added: the walks of the first negative control.
  action mutantChargesAllTheWorkStep: bool = any { step, mutantChargesAllTheWork }

  // fraktor-added: the walks of the second negative control.
  action mutantChargesAWholeIntervalStep: bool = any { step, mutantChargesAWholeInterval }

  // fraktor-added: the walks of the third negative control.
  action mutantChargesNoWorkStep: bool = any { step, mutantChargesNoWork }

  // fraktor-added: the walks of the fourth negative control.
  action mutantKeepsAnIntervalOfZeroStep: bool = any { step, mutantKeepsAnIntervalOfZero }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f testkit/src/main/scala/org/apache/pekko/testkit/TestKit.scala:353-357
  val waitFits: bool = and {
    0 <= state.wait,
    state.wait <= state.left,
    state.wait <= state.interval,
    (state.wait == 0) == state.usedUp,
  }

  // fraktor-added: the promises to the expectation, and the wait that they rest on.
  val invariant: bool = and { contractHolds(state.seen), waitFits }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f testkit/src/main/scala/org/apache/pekko/testkit/TestKit.scala:329-358
  run quietTurnsUseTheLimitUpTest = init
    .then(state' = begun(state, 5, 2)).expect(state.wait == 2 and invariant)
    .then(state' = turned(state, 2, leftAfter(5, 2, 2))).expect(state.wait == 2 and invariant)
    .then(state' = turned(state, 2, leftAfter(3, 2, 2))).expect(state.wait == 1 and invariant)
    .then(state' = turned(state, 1, leftAfter(1, 2, 1))).expect(state.usedUp and invariant)

  // fraktor-added: long work costs one interval, and work that takes no time costs nothing.
  run aLongTurnCostsOneIntervalTest = init
    .then(state' = begun(state, 2, 1)).expect(invariant)
    .then(state' = turned(state, 4, leftAfter(2, 1, 4))).expect(state.wait == 1 and invariant)
    .then(state' = turned(state, 0, leftAfter(1, 1, 0))).expect(state.wait == 1 and invariant)
    .then(state' = turned(state, 4, leftAfter(1, 1, 4))).expect(state.usedUp and invariant)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f testkit/src/main/scala/org/apache/pekko/testkit/TestKit.scala:329-358
  run noTimeIsUsedUpTest = init.then(state' = begun(state, 0, 1)).expect(state.usedUp and invariant)

  // fraktor-added: the first negative control breaks the second promise.
  run mutantChargesAllTheWorkTest = init
    .then(state' = begun(state, 3, 1))
    .then(mutantChargesAllTheWork).expect(not(contractHolds(state.seen)))

  // fraktor-added: the second negative control breaks the first promise.
  run mutantChargesAWholeIntervalTest = init
    .then(state' = begun(state, 1, 1))
    .then(mutantChargesAWholeInterval).expect(not(contractHolds(state.seen)))

  // fraktor-added: the third negative control breaks the third promise.
  run mutantChargesNoWorkTest = init
    .then(state' = begun(state, 1, 1))
    .then(mutantChargesNoWork).expect(not(contractHolds(state.seen)))

  // fraktor-added: the fourth negative control waits for no time although some is left.
  run mutantKeepsAnIntervalOfZeroTest = init.then(mutantKeepsAnIntervalOfZero).expect(not(waitFits))
}
