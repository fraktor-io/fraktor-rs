// SPDX-License-Identifier: Apache-2.0
// spec-kind: boundary
// spec-version: 0.2.0
//
// The making of one lease, between the callers that look it up and the implementation that makes it.
//
// Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f
// impl: coordination/src/main/scala/org/apache/pekko/coordination/lease/scaladsl/LeaseProvider.scala:47, coordination/src/main/scala/org/apache/pekko/coordination/lease/scaladsl/LeaseProvider.scala:63-97
// spec: coordination/src/test/scala/org/apache/pekko/coordination/lease/scaladsl/LeaseProviderSpec.scala:105-109
// Differences: when nothing names the callers, the maker that looks its own lease up waits for itself and is not refused
// (2027-01-01, #3938). Open until #2741 (docs/pekko-differences/3938-no-std-lease-reentry.yaml).
//
// Every lookup here has the same key. `computeIfAbsent` makes the lease of a key once, so a second caller waits.
// Who makes it next after a failure is not said, so the model counts the callers and does not name them.
//
// `computeIfAbsent` knows the thread that calls. Here the execution host names the caller, or else the boundary of the
// actor system does. The maker is refused its own lease whichever of the two names it. When neither does, its lookup
// looks the same as one of another caller, which has to wait.
//
// `log.error` runs inside the function that `computeIfAbsent` calls. So a failure takes two steps here. The maker still
// has the key while its error is logged, and nobody makes the lease before that has ended. A subscriber of the error may
// run on the thread that logs. It is then inside the creation as the implementation is: it is refused the lease, and its
// panic ends the lookup.
module lease_construction_rules {
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f coordination/src/main/scala/org/apache/pekko/coordination/lease/scaladsl/LeaseProvider.scala:65-97
  type Contract = { asked: int, begun: int, made: int, found: int, logged: int, failed: int, unwound: int }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f coordination/src/main/scala/org/apache/pekko/coordination/lease/scaladsl/LeaseProvider.scala:47
  pure val initial: Contract = { asked: 0, begun: 0, made: 0, found: 0, logged: 0, failed: 0, unwound: 0 }

  // fraktor-added: how many callers have the key now, to make the lease or to log why they could not.
  pure def making(c: Contract): int = c.begun - c.made - c.failed - c.unwound

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f coordination/src/main/scala/org/apache/pekko/coordination/lease/scaladsl/LeaseProvider.scala:65
  pure def ask(c: Contract): Contract = { ...c, asked: c.asked + 1 }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f coordination/src/main/scala/org/apache/pekko/coordination/lease/scaladsl/LeaseProvider.scala:65-66
  pure def begin(c: Contract): Contract = { ...c, begun: c.begun + 1 }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f coordination/src/main/scala/org/apache/pekko/coordination/lease/scaladsl/LeaseProvider.scala:65
  pure def find(c: Contract, callers: int): Contract = { ...c, found: c.found + callers }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f coordination/src/main/scala/org/apache/pekko/coordination/lease/scaladsl/LeaseProvider.scala:83-84
  pure def make(c: Contract): Contract = { ...c, made: c.made + 1, found: c.found + 1 }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f coordination/src/main/scala/org/apache/pekko/coordination/lease/scaladsl/LeaseProvider.scala:85-93
  pure def log(c: Contract): Contract = { ...c, logged: c.logged + 1 }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f coordination/src/main/scala/org/apache/pekko/coordination/lease/scaladsl/LeaseProvider.scala:94
  pure def giveUp(c: Contract): Contract = { ...c, failed: c.failed + 1 }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f coordination/src/main/scala/org/apache/pekko/coordination/lease/scaladsl/LeaseProvider.scala:65-97
  pure def unwind(c: Contract): Contract = { ...c, unwound: c.unwound + 1 }

  // The lease is made once, by one caller at a time. Nobody waits when nobody makes it, and every lookup has one end.
  // A lookup that has failed has logged its error.
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f coordination/src/main/scala/org/apache/pekko/coordination/lease/scaladsl/LeaseProvider.scala:65-97
  pure def contractHolds(c: Contract, waiting: int): bool = and {
    c.made <= 1,
    making(c) >= 0,
    making(c) + c.made <= 1,
    c.found > 0 implies c.made == 1,
    c.failed == c.logged,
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
  // In `Logging` the maker has failed and logs its error. `WaitsForItself` is the difference: the maker sleeps until it
  // has made the lease itself.
  type Phase = Vacant | Making | Logging | WaitsForItself | Made

  // fraktor-added: who names the callers. The host comes first, so with `ByBoundary` the host names nobody.
  type Naming = ByHost | ByBoundary | ByNobody

  // fraktor-added: one record. `waiting` counts the callers that sleep until the maker has ended, `refused` the lookups
  // of the maker for the lease that it makes, and `seen` is the state of the contract.
  type State = { naming: Naming, phase: Phase, waiting: int, refused: int, seen: contract::Contract }

  // fraktor-added: the one state variable.
  var state: State

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f coordination/src/main/scala/org/apache/pekko/coordination/lease/scaladsl/LeaseProvider.scala:47
  pure def initial(naming: Naming): State =
    { naming: naming, phase: Vacant, waiting: 0, refused: 0, seen: contract::initial }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f coordination/src/main/scala/org/apache/pekko/coordination/lease/scaladsl/LeaseProvider.scala:65
  pure def afterAsk(s: State): State = {
    val asked = contract::ask(s.seen)
    match s.phase {
      | Vacant => { ...s, phase: Making, seen: contract::begin(asked) }
      | Making => { ...s, waiting: s.waiting + 1, seen: asked }
      | Logging => { ...s, waiting: s.waiting + 1, seen: asked }
      | WaitsForItself => { ...s, waiting: s.waiting + 1, seen: asked }
      | Made => { ...s, seen: contract::find(asked, 1) }
    }
  }

  // The maker has ended without a lease. One of those who wait makes it now, and the others go on waiting.
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f coordination/src/main/scala/org/apache/pekko/coordination/lease/scaladsl/LeaseProvider.scala:65-97
  pure def withoutLease(s: State, ended: contract::Contract): State =
    if (s.waiting > 0) { ...s, phase: Making, waiting: s.waiting - 1, seen: contract::begin(ended) }
    else { ...s, phase: Vacant, seen: ended }

  // fraktor-added: the maker runs code that is not of the provider, which may look the lease up again: the implementation,
  // or a subscriber of the error.
  pure def isInside(phase: Phase): bool = phase.in(Set(Making, Logging))

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f coordination/src/main/scala/org/apache/pekko/coordination/lease/scaladsl/LeaseProvider.scala:47
  action init: bool = {
    nondet naming = Set(ByHost, ByBoundary, ByNobody).oneOf()
    state' = initial(naming)
  }

  // fraktor-added: as `init`, but only with callers that the boundary names.
  action initByBoundary: bool = state' = initial(ByBoundary)

  // fraktor-added: as `init`, but only with callers that nothing names.
  action initByNobody: bool = state' = initial(ByNobody)

  // fraktor-added: as `init`, but only with callers that the host names.
  action initByHost: bool = state' = initial(ByHost)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f coordination/src/main/scala/org/apache/pekko/coordination/lease/scaladsl/LeaseProvider.scala:63-65
  action ask: bool = all {
    state.waiting < MAX_WAITING,
    state' = afterAsk(state),
  }

  // `computeIfAbsent` refuses a recursive update. The maker goes on, and the others still wait for it.
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f coordination/src/main/scala/org/apache/pekko/coordination/lease/scaladsl/LeaseProvider.scala:65
  action askAgainInside: bool = all {
    isInside(state.phase),
    state.naming != ByNobody,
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

  // The maker keeps the key, because `log.error` still runs inside the function that `computeIfAbsent` calls.
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f coordination/src/main/scala/org/apache/pekko/coordination/lease/scaladsl/LeaseProvider.scala:85
  action failToMake: bool = all {
    state.phase == Making,
    state' = { ...state, phase: Logging },
  }

  // The error is logged. Only then does the lookup end, and somebody else may make the lease.
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f coordination/src/main/scala/org/apache/pekko/coordination/lease/scaladsl/LeaseProvider.scala:86-95
  action finishLogging: bool = all {
    state.phase == Logging,
    state' = withoutLease(state, contract::giveUp(contract::log(state.seen))),
  }

  // A panic of a subscriber leaves the lookup as an exception of `log.error` does, and the key is free.
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f coordination/src/main/scala/org/apache/pekko/coordination/lease/scaladsl/LeaseProvider.scala:65-97
  action unwindLogger: bool = all {
    state.phase == Logging,
    state' = withoutLease(state, contract::unwind(state.seen)),
  }

  // A panic of the implementation leaves the lookup as an exception does that nobody catches.
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f coordination/src/main/scala/org/apache/pekko/coordination/lease/scaladsl/LeaseProvider.scala:65-97
  action unwindMaker: bool = all {
    state.phase == Making,
    state' = withoutLease(state, contract::unwind(state.seen)),
  }

  // fraktor-added: the difference. Nothing tells the maker from another caller, so its lookup waits as theirs do.
  action askAgainUnnamed: bool = all {
    isInside(state.phase),
    state.naming == ByNobody,
    state' = { ...state, phase: WaitsForItself },
  }

  // fraktor-added: nothing happens any more once the maker waits for itself and every other caller waits, too.
  action rest: bool = all {
    state.phase == WaitsForItself,
    state.waiting == MAX_WAITING,
    state' = state,
  }

  // fraktor-added: next-state relation of the model.
  action step: bool = any {
    ask,
    askAgainInside,
    askAgainUnnamed,
    makeLease,
    failToMake,
    finishLogging,
    unwindLogger,
    unwindMaker,
    rest,
  }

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

  // fraktor-added: negative control, a failure frees the key before its error is logged, so the next caller makes the
  // lease meanwhile. This was the order until #3985.
  action mutantLogsAfterRelease: bool = all {
    state.phase == Making,
    state.waiting > 0,
    state' = { ...state, phase: Logging, waiting: state.waiting - 1, seen: contract::begin(state.seen) },
  }

  // fraktor-added: negative control, those who wait sleep on after a failure.
  action mutantSleepsAfterFailure: bool = all {
    state.phase == Logging,
    state.waiting > 0,
    state' = { ...state, phase: Vacant, seen: contract::giveUp(contract::log(state.seen)) },
  }

  // fraktor-added: negative control, those who wait sleep on after a panic of a subscriber of the error.
  action mutantSleepsAfterLogPanic: bool = all {
    state.phase == Logging,
    state.waiting > 0,
    state' = { ...state, phase: Vacant, seen: contract::unwind(state.seen) },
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

  // fraktor-added: negative control, the name that the boundary gives is not used, so the maker waits for itself.
  action mutantBoundaryNameIsIgnored: bool = all {
    state.naming == ByBoundary,
    state.phase == Making,
    state' = { ...state, waiting: state.waiting + 1 },
  }

  // fraktor-added: negative control, a caller without a name counts as the maker, so another caller is refused and does
  // not wait.
  action mutantUnnamedCallerIsRefused: bool = all {
    state.phase == Making,
    state.naming == ByNobody,
    state' = { ...state, refused: state.refused + 1, seen: contract::ask(state.seen) },
  }

  // fraktor-added: next-state relation with `mutantRefusalFreesKey`.
  action mutantStepRefusalFreesKey: bool = any { step, mutantRefusalFreesKey }

  // fraktor-added: next-state relation with `mutantSleepsAfterLease`.
  action mutantStepSleepsAfterLease: bool = any { step, mutantSleepsAfterLease }

  // fraktor-added: next-state relation with `mutantLogsAfterRelease`.
  action mutantStepLogsAfterRelease: bool = any { step, mutantLogsAfterRelease }

  // fraktor-added: next-state relation with `mutantSleepsAfterLogPanic`.
  action mutantStepSleepsAfterLogPanic: bool = any { step, mutantSleepsAfterLogPanic }

  // fraktor-added: next-state relation with `mutantSleepsAfterFailure`.
  action mutantStepSleepsAfterFailure: bool = any { step, mutantSleepsAfterFailure }

  // fraktor-added: next-state relation with `mutantSleepsAfterPanic`.
  action mutantStepSleepsAfterPanic: bool = any { step, mutantSleepsAfterPanic }

  // fraktor-added: next-state relation with `mutantPanicKeepsKey`.
  action mutantStepPanicKeepsKey: bool = any { step, mutantPanicKeepsKey }

  // fraktor-added: next-state relation with `mutantBoundaryNameIsIgnored`.
  action mutantStepBoundaryNameIsIgnored: bool = any { step, mutantBoundaryNameIsIgnored }

  // fraktor-added: next-state relation with `mutantUnnamedCallerIsRefused`.
  action mutantStepUnnamedCallerIsRefused: bool = any { step, mutantUnnamedCallerIsRefused }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f coordination/src/main/scala/org/apache/pekko/coordination/lease/scaladsl/LeaseProvider.scala:65-97
  val invariant: bool = and {
    contractHolds(state.seen, state.waiting),
    (isInside(state.phase) or state.phase == WaitsForItself) iff contract::making(state.seen) == 1,
    state.phase == WaitsForItself implies state.naming == ByNobody,
    state.refused > 0 implies state.naming != ByNobody,
    state.phase == Made iff state.seen.made == 1,
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f coordination/src/main/scala/org/apache/pekko/coordination/lease/scaladsl/LeaseProvider.scala:65
  run everyoneGetsTheLeaseTest = init
    .then(ask).then(ask).then(ask).expect(state.waiting == 2 and state.seen.begun == 1 and invariant)
    .then(makeLease).expect(state.waiting == 0 and state.seen.found == 3 and invariant)
    .then(ask).expect(state.seen.found == 4 and state.seen.begun == 1 and invariant)

  // fraktor-added: a refused lookup leaves the maker and those who wait as they are.
  run refusalKeepsTheMakerTest = initByHost
    .then(ask).then(askAgainInside).then(ask)
    .expect(state.refused == 1 and state.waiting == 1 and state.seen.begun == 1 and invariant)
    .then(makeLease).expect(state.seen.found == 2 and invariant)

  // fraktor-added: the name that the boundary gives is enough for the refusal, and another caller still waits.
  run boundaryNameRefusesTheMakerTest = initByBoundary
    .then(ask).then(ask).then(askAgainInside)
    .expect(state.refused == 1 and state.waiting == 1 and state.seen.begun == 1 and invariant)
    .then(makeLease).expect(state.waiting == 0 and state.seen.found == 2 and invariant)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f coordination/src/main/scala/org/apache/pekko/coordination/lease/scaladsl/LeaseProvider.scala:65-97
  run oneWaiterTriesAgainTest = init
    .then(ask).then(ask).then(ask)
    .then(failToMake).then(finishLogging)
    .expect(state.seen.begun == 2 and state.waiting == 1 and state.seen.failed == 1 and invariant)
    .then(unwindMaker).expect(state.seen.begun == 3 and state.waiting == 0 and state.seen.unwound == 1 and invariant)
    .then(unwindMaker).expect(state.phase == Vacant and invariant)
    .then(ask).then(makeLease).expect(state.seen.found == 1 and invariant)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f coordination/src/main/scala/org/apache/pekko/coordination/lease/scaladsl/LeaseProvider.scala:85-96
  run errorIsLoggedBeforeTheNextMakerTest = init
    .then(ask).then(ask).then(failToMake).then(ask)
    .expect(state.phase == Logging and state.waiting == 2 and state.seen.begun == 1 and state.seen.logged == 0)
    .expect(state.seen.failed == 0 and invariant)
    .then(finishLogging)
    .expect(state.phase == Making and state.seen.begun == 2 and state.seen.logged == 1 and state.seen.failed == 1)
    .expect(state.waiting == 1 and invariant)
    .then(makeLease).expect(state.seen.found == 2 and invariant)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f coordination/src/main/scala/org/apache/pekko/coordination/lease/scaladsl/LeaseProvider.scala:65-97
  run panicWhileLoggingFreesTheKeyTest = init
    .then(ask).then(ask).then(failToMake).then(unwindLogger)
    .expect(state.phase == Making and state.seen.begun == 2 and state.seen.unwound == 1 and state.seen.logged == 0)
    .expect(state.waiting == 0 and invariant)
    .then(failToMake).then(unwindLogger).expect(state.phase == Vacant and invariant)
    .then(ask).then(makeLease).expect(state.seen.found == 1 and invariant)

  // fraktor-added: a subscriber of the error is inside the creation, so it is refused as the implementation is.
  run lookupWhileLoggingIsRefusedTest = initByHost
    .then(ask).then(failToMake).then(askAgainInside)
    .expect(state.phase == Logging and state.refused == 1 and state.seen.begun == 1 and invariant)
    .then(finishLogging).expect(state.phase == Vacant and state.seen.failed == 1 and invariant)

  // fraktor-added: the difference. Without a name the maker waits for itself, and another caller waits as in Pekko.
  run unnamedMakerWaitsForItselfTest = initByNobody
    .then(ask).then(askAgainUnnamed).then(ask).then(ask)
    .expect(state.phase == WaitsForItself and state.refused == 0 and state.waiting == 2 and invariant)
    .then(rest).expect(state.seen.found == 0 and invariant)

  // fraktor-added: without a name another caller still waits for the maker and gets its lease.
  run unnamedCallerWaitsTest = initByNobody
    .then(ask).then(ask).expect(state.waiting == 1 and state.refused == 0 and invariant)
    .then(makeLease).expect(state.waiting == 0 and state.seen.found == 2 and invariant)

  // fraktor-added: the negative control breaks the contract.
  run mutantRefusalFreesKeyTest = initByHost
    .then(ask).then(askAgainInside).then(mutantRefusalFreesKey).expect(not(invariant))

  // fraktor-added: the negative control breaks the contract.
  run mutantSleepsAfterLeaseTest = init.then(ask).then(ask).then(mutantSleepsAfterLease).expect(not(invariant))

  // fraktor-added: the negative control breaks the contract.
  run mutantLogsAfterReleaseTest = init.then(ask).then(ask).then(mutantLogsAfterRelease).expect(not(invariant))

  // fraktor-added: the negative control breaks the contract.
  run mutantSleepsAfterFailureTest = init
    .then(ask).then(ask).then(failToMake).then(mutantSleepsAfterFailure).expect(not(invariant))

  // fraktor-added: the negative control breaks the contract.
  run mutantSleepsAfterLogPanicTest = init
    .then(ask).then(ask).then(failToMake).then(mutantSleepsAfterLogPanic).expect(not(invariant))

  // fraktor-added: the negative control breaks the contract.
  run mutantSleepsAfterPanicTest = init.then(ask).then(ask).then(mutantSleepsAfterPanic).expect(not(invariant))

  // fraktor-added: the negative control breaks the contract.
  run mutantPanicKeepsKeyTest = init.then(ask).then(unwindMaker).then(mutantPanicKeepsKey).expect(not(invariant))

  // fraktor-added: the negative control breaks the contract.
  run mutantBoundaryNameIsIgnoredTest = initByBoundary
    .then(ask).then(mutantBoundaryNameIsIgnored).expect(not(invariant))

  // fraktor-added: the negative control breaks the contract.
  run mutantUnnamedCallerIsRefusedTest = initByNobody
    .then(ask).then(mutantUnnamedCallerIsRefused).expect(not(invariant))
}
