// SPDX-License-Identifier: Apache-2.0
// spec-kind: boundary
// spec-version: 0.2.0
//
// How many seconds a part of a test matrix of `ci.yml` weighs.
//
// The job `matrix-plan` gives each part its weight before it plans the shards. The shard builds the
// tests of the part, and then a pool runs them side by side. The pool takes the time of all tests
// together, and it never ends before the longest of them. `matrix_plan_boundary.qnt` has the plan
// that follows from the weights.
//
// Pekko: no counterpart.
module part_weight_rules {
  // fraktor-added: what a part takes: the seconds of its builds and of its longest test, the
  // hundredths of a second that each test adds to the pool, and the number of its tests.
  type Part = { base: int, longest: int, test: int, tests: int }

  // fraktor-added: the part that got its weight last, with that weight in seconds.
  type Contract = { part: Part, seconds: int }

  // fraktor-added: a weight is the fewest whole seconds in which the part can end. After its builds
  // no pool ends before its longest test, nor before it has done the work of all its tests.
  pure def contractHolds(c: Contract): bool = {
    val pool = c.seconds - c.part.base
    val work = c.part.test * c.part.tests
    and {
      pool >= c.part.longest,
      100 * pool >= work,
      pool == c.part.longest or 100 * (pool - 1) < work,
    }
  }
}

module part_weight_boundary {
  import part_weight_rules.*

  // fraktor-added: a part that takes no time.
  pure val NO_WORK: Part = { base: 0, longest: 0, test: 0, tests: 0 }

  // fraktor-added: parts of each kind: without a test, the crate groups of `itf-mbt` whose pool and
  // whose longest test decide, one with few tests, sums that end on a whole second and just above,
  // and an estimate without a longest test.
  pure val MEASURED: Set[Part] = Set(
    NO_WORK, { base: 12, longest: 7, test: 50, tests: 0 },
    { base: 71, longest: 402, test: 146, tests: 300 },
    { base: 124, longest: 138, test: 32, tests: 324 },
    { base: 192, longest: 36, test: 247, tests: 13 }, { base: 5, longest: 2, test: 50, tests: 4 },
    { base: 5, longest: 2, test: 67, tests: 3 }, { base: 0, longest: 0, test: 181, tests: 1 }
  )

  // fraktor-added: one record, whose contract holds the part and its weight.
  type State = { weighed: Contract }

  // fraktor-added: the part that a replay weighs.
  type Action =
    | Init
    | WeighPart({ part: Part })
    | MutantLongestIgnored
    | MutantRoundedDown

  // fraktor-added: the one state variable.
  var state: State

  // fraktor-added: names the step for the replay.
  var lastAction: Action

  // fraktor-added: before a part is weighed.
  pure val initial: State = { weighed: { part: NO_WORK, seconds: 0 } }

  // fraktor-added: `weight`: the builds, and then the sum of the tests, rounded up, or the longest
  // test when that takes longer.
  pure def weightOf(part: Part): int = {
    val pool = (part.test * part.tests + 99) / 100
    part.base + (if (pool > part.longest) pool else part.longest)
  }

  // fraktor-added: starts at `initial`.
  action init: bool = all { state' = initial, lastAction' = Init }

  // fraktor-added: `matrix-plan` gives the next part its weight.
  action weighPart(part: Part): bool = all {
    state' = { weighed: { part: part, seconds: weightOf(part) } },
    lastAction' = WeighPart({ part: part }),
  }

  // fraktor-added: every kind of part.
  action step: bool = {
    nondet part = MEASURED.oneOf()
    weighPart(part)
  }

  // fraktor-added: negative control, a weight that forgets the longest test.
  action mutantLongestIgnored: bool = all {
    state' = {
      weighed: { part: { base: 124, longest: 138, test: 32, tests: 324 }, seconds: 228 },
    },
    lastAction' = MutantLongestIgnored,
  }

  // fraktor-added: negative control, a weight that drops the last part of a second.
  action mutantRoundedDown: bool = all {
    state' = { weighed: { part: { base: 5, longest: 2, test: 67, tests: 3 }, seconds: 7 } },
    lastAction' = MutantRoundedDown,
  }

  // fraktor-added: the contract at every step.
  val invariant: bool = contractHolds(state.weighed)

  // fraktor-added: the work of all tests decides, then the longest test of two parts, and then a sum
  // that ends on a whole second, two that end just above one, and no test at all.
  run everyKindOfPartTest = init
    .then(weighPart({ base: 71, longest: 402, test: 146, tests: 300 }))
    .expect(state.weighed.seconds == 509 and invariant)
    .then(weighPart({ base: 124, longest: 138, test: 32, tests: 324 }))
    .expect(state.weighed.seconds == 262 and invariant)
    .then(weighPart({ base: 192, longest: 36, test: 247, tests: 13 }))
    .expect(state.weighed.seconds == 228 and invariant)
    .then(weighPart({ base: 5, longest: 2, test: 50, tests: 4 }))
    .expect(state.weighed.seconds == 7 and invariant)
    .then(weighPart({ base: 5, longest: 2, test: 67, tests: 3 }))
    .expect(state.weighed.seconds == 8 and invariant)
    .then(weighPart({ base: 0, longest: 0, test: 181, tests: 1 }))
    .expect(state.weighed.seconds == 2 and invariant)
    .then(weighPart({ base: 12, longest: 7, test: 50, tests: 0 }))
    .expect(state.weighed.seconds == 19 and invariant)
    .then(weighPart(NO_WORK)).expect(state.weighed.seconds == 0 and invariant)

  // fraktor-added: the first negative control breaks the contract.
  run mutantLongestIgnoredTest = init.then(mutantLongestIgnored).expect(not(invariant))

  // fraktor-added: the second negative control breaks the contract.
  run mutantRoundedDownTest = init.then(mutantRoundedDown).expect(not(invariant))
}
