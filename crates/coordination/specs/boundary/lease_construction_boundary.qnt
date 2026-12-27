// SPDX-License-Identifier: Apache-2.0
// spec-kind: boundary
// spec-version: 0.2.0
//
// The making of one lease, between the callers that look it up and the implementation that makes it.
//
// Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f
// impl: coordination/src/main/scala/org/apache/pekko/coordination/lease/scaladsl/LeaseProvider.scala:47, coordination/src/main/scala/org/apache/pekko/coordination/lease/scaladsl/LeaseProvider.scala:63-97
// spec: coordination/src/test/scala/org/apache/pekko/coordination/lease/scaladsl/LeaseProviderSpec.scala:105-109
// Differences: none.
//
// Every lookup here has the same key. `computeIfAbsent` makes the lease of a key once, so a second caller waits.
// Who makes it next after a failure is not said, so the model counts the callers and does not name them.
module lease_construction_rules {
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f coordination/src/main/scala/org/apache/pekko/coordination/lease/scaladsl/LeaseProvider.scala:65-97
  type Contract = { asked: int, begun: int, made: int, found: int, failed: int, unwound: int }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f coordination/src/main/scala/org/apache/pekko/coordination/lease/scaladsl/LeaseProvider.scala:47
  pure val initial: Contract = { asked: 0, begun: 0, made: 0, found: 0, failed: 0, unwound: 0 }

  // fraktor-added: how many callers make the lease now.
  pure def making(c: Contract): int = c.begun - c.made - c.failed - c.unwound

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f coordination/src/main/scala/org/apache/pekko/coordination/lease/scaladsl/LeaseProvider.scala:65
  pure def ask(c: Contract): Contract = { ...c, asked: c.asked + 1 }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f coordination/src/main/scala/org/apache/pekko/coordination/lease/scaladsl/LeaseProvider.scala:65-66
  pure def begin(c: Contract): Contract = { ...c, begun: c.begun + 1 }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f coordination/src/main/scala/org/apache/pekko/coordination/lease/scaladsl/LeaseProvider.scala:65
  pure def find(c: Contract, callers: int): Contract = { ...c, found: c.found + callers }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f coordination/src/main/scala/org/apache/pekko/coordination/lease/scaladsl/LeaseProvider.scala:83-84
  pure def make(c: Contract): Contract = { ...c, made: c.made + 1, found: c.found + 1 }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f coordination/src/main/scala/org/apache/pekko/coordination/lease/scaladsl/LeaseProvider.scala:85-95
  pure def giveUp(c: Contract): Contract = { ...c, failed: c.failed + 1 }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f coordination/src/main/scala/org/apache/pekko/coordination/lease/scaladsl/LeaseProvider.scala:65-97
  pure def unwind(c: Contract): Contract = { ...c, unwound: c.unwound + 1 }

  // The lease is made once, by one caller at a time. Nobody waits when nobody makes it, and every lookup has one end.
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f coordination/src/main/scala/org/apache/pekko/coordination/lease/scaladsl/LeaseProvider.scala:65-97
  pure def contractHolds(c: Contract, waiting: int): bool = and {
    c.made <= 1,
    making(c) >= 0,
    making(c) + c.made <= 1,
    c.found > 0 implies c.made == 1,
    waiting > 0 implies making(c) == 1,
    c.asked == making(c) + waiting + c.found + c.failed + c.unwound,
  }
}

module lease_construction_boundary {
  import lease_construction_rules as contract
  import lease_construction_rules.contractHolds

  // fraktor-added: two callers wait at most, so that a walk shows whether all of them wake up.
  pure val MAX_WAITING = 2

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f coordination/src/main/scala/org/apache/pekko/coordination/lease/scaladsl/LeaseProvider.scala:65
  type Phase = Vacant | Making | Made

  // fraktor-added: one record. `waiting` counts the callers that sleep until the maker has ended, `refused` the lookups
  // of the maker for the lease that it makes, and `seen` is the state of the contract.
  type State = { phase: Phase, waiting: int, refused: int, seen: contract::Contract }

  // fraktor-added: the one state variable.
  var state: State

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f coordination/src/main/scala/org/apache/pekko/coordination/lease/scaladsl/LeaseProvider.scala:47
  pure val initial: State = { phase: Vacant, waiting: 0, refused: 0, seen: contract::initial }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f coordination/src/main/scala/org/apache/pekko/coordination/lease/scaladsl/LeaseProvider.scala:65
  pure def afterAsk(s: State): State = {
    val asked = contract::ask(s.seen)
    match s.phase {
      | Vacant => { ...s, phase: Making, seen: contract::begin(asked) }
      | Making => { ...s, waiting: s.waiting + 1, seen: asked }
      | Made => { ...s, seen: contract::find(asked, 1) }
    }
  }

  // The maker has ended without a lease. One of those who wait makes it now, and the others go on waiting.
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f coordination/src/main/scala/org/apache/pekko/coordination/lease/scaladsl/LeaseProvider.scala:65-97
  pure def withoutLease(s: State, ended: contract::Contract): State =
    if (s.waiting > 0) { ...s, waiting: s.waiting - 1, seen: contract::begin(ended) }
    else { ...s, phase: Vacant, seen: ended }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f coordination/src/main/scala/org/apache/pekko/coordination/lease/scaladsl/LeaseProvider.scala:47
  action init: bool = state' = initial

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f coordination/src/main/scala/org/apache/pekko/coordination/lease/scaladsl/LeaseProvider.scala:63-65
  action ask: bool = all {
    state.waiting < MAX_WAITING,
    state' = afterAsk(state),
  }

  // `computeIfAbsent` refuses a recursive update. The maker goes on, and the others still wait for it.
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f coordination/src/main/scala/org/apache/pekko/coordination/lease/scaladsl/LeaseProvider.scala:65
  action askAgainInside: bool = all {
    state.phase == Making,
    state' = { ...state, refused: state.refused + 1 },
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f coordination/src/main/scala/org/apache/pekko/coordination/lease/scaladsl/LeaseProvider.scala:83-84
  action makeLease: bool = all {
    state.phase == Making,
    state' = {
      ...state,
      phase: Made,
      waiting: 0,
      seen: contract::find(contract::make(state.seen), state.waiting),
    },
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f coordination/src/main/scala/org/apache/pekko/coordination/lease/scaladsl/LeaseProvider.scala:85-95
  action failToMake: bool = all {
    state.phase == Making,
    state' = withoutLease(state, contract::giveUp(state.seen)),
  }

  // A panic of the implementation leaves the lookup as an exception does that nobody catches.
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f coordination/src/main/scala/org/apache/pekko/coordination/lease/scaladsl/LeaseProvider.scala:65-97
  action unwindMaker: bool = all {
    state.phase == Making,
    state' = withoutLease(state, contract::unwind(state.seen)),
  }

  // fraktor-added: next-state relation of the model.
  action step: bool = any { ask, askAgainInside, makeLease, failToMake, unwindMaker }

  // fraktor-added: negative control, a refused lookup frees the key, so the next caller makes a second lease.
  action mutantRefusalFreesKey: bool = all {
    state.phase == Making,
    state.refused > 0,
    state' = { ...state, seen: contract::begin(contract::ask(state.seen)) },
  }

  // fraktor-added: negative control, those who wait sleep on after the lease is made.
  action mutantSleepsAfterLease: bool = all {
    state.phase == Making,
    state.waiting > 0,
    state' = { ...state, phase: Made, seen: contract::make(state.seen) },
  }

  // fraktor-added: negative control, those who wait sleep on after a failure.
  action mutantSleepsAfterFailure: bool = all {
    state.phase == Making,
    state.waiting > 0,
    state' = { ...state, phase: Vacant, seen: contract::giveUp(state.seen) },
  }

  // fraktor-added: negative control, those who wait sleep on after a panic.
  action mutantSleepsAfterPanic: bool = all {
    state.phase == Making,
    state.waiting > 0,
    state' = { ...state, phase: Vacant, seen: contract::unwind(state.seen) },
  }

  // fraktor-added: negative control, a panic keeps the key, so the next caller waits for nobody.
  action mutantPanicKeepsKey: bool = all {
    state.phase == Vacant,
    state.seen.unwound > 0,
    state.waiting < MAX_WAITING,
    state' = { ...state, waiting: state.waiting + 1, seen: contract::ask(state.seen) },
  }

  // fraktor-added: next-state relation with `mutantRefusalFreesKey`.
  action mutantStepRefusalFreesKey: bool = any { ask, askAgainInside, mutantRefusalFreesKey }

  // fraktor-added: next-state relation with `mutantSleepsAfterLease`.
  action mutantStepSleepsAfterLease: bool = any { ask, askAgainInside, mutantSleepsAfterLease }

  // fraktor-added: next-state relation with `mutantSleepsAfterFailure`.
  action mutantStepSleepsAfterFailure: bool = any { ask, askAgainInside, mutantSleepsAfterFailure }

  // fraktor-added: next-state relation with `mutantSleepsAfterPanic`.
  action mutantStepSleepsAfterPanic: bool = any { ask, askAgainInside, mutantSleepsAfterPanic }

  // fraktor-added: next-state relation with `mutantPanicKeepsKey`.
  action mutantStepPanicKeepsKey: bool = any { ask, askAgainInside, unwindMaker, mutantPanicKeepsKey }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f coordination/src/main/scala/org/apache/pekko/coordination/lease/scaladsl/LeaseProvider.scala:65-97
  val invariant: bool = and {
    contractHolds(state.seen, state.waiting),
    state.phase == Making iff contract::making(state.seen) == 1,
    state.phase == Made iff state.seen.made == 1,
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f coordination/src/main/scala/org/apache/pekko/coordination/lease/scaladsl/LeaseProvider.scala:65
  run everyoneGetsTheLeaseTest = init
    .then(ask).then(ask).then(ask).expect(state.waiting == 2 and state.seen.begun == 1 and invariant)
    .then(makeLease).expect(state.waiting == 0 and state.seen.found == 3 and invariant)
    .then(ask).expect(state.seen.found == 4 and state.seen.begun == 1 and invariant)

  // fraktor-added: a refused lookup leaves the maker and those who wait as they are.
  run refusalKeepsTheMakerTest = init
    .then(ask).then(askAgainInside).then(ask)
    .expect(state.refused == 1 and state.waiting == 1 and state.seen.begun == 1 and invariant)
    .then(makeLease).expect(state.seen.found == 2 and invariant)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f coordination/src/main/scala/org/apache/pekko/coordination/lease/scaladsl/LeaseProvider.scala:65-97
  run oneWaiterTriesAgainTest = init
    .then(ask).then(ask).then(ask)
    .then(failToMake).expect(state.seen.begun == 2 and state.waiting == 1 and state.seen.failed == 1 and invariant)
    .then(unwindMaker).expect(state.seen.begun == 3 and state.waiting == 0 and state.seen.unwound == 1 and invariant)
    .then(unwindMaker).expect(state.phase == Vacant and invariant)
    .then(ask).then(makeLease).expect(state.seen.found == 1 and invariant)

  // fraktor-added: the negative control breaks the contract.
  run mutantRefusalFreesKeyTest = init
    .then(ask).then(askAgainInside).then(mutantRefusalFreesKey).expect(not(invariant))

  // fraktor-added: the negative control breaks the contract.
  run mutantSleepsAfterLeaseTest = init.then(ask).then(ask).then(mutantSleepsAfterLease).expect(not(invariant))

  // fraktor-added: the negative control breaks the contract.
  run mutantSleepsAfterFailureTest = init.then(ask).then(ask).then(mutantSleepsAfterFailure).expect(not(invariant))

  // fraktor-added: the negative control breaks the contract.
  run mutantSleepsAfterPanicTest = init.then(ask).then(ask).then(mutantSleepsAfterPanic).expect(not(invariant))

  // fraktor-added: the negative control breaks the contract.
  run mutantPanicKeepsKeyTest = init.then(ask).then(unwindMaker).then(mutantPanicKeepsKey).expect(not(invariant))
}
