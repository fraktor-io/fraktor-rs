// SPDX-License-Identifier: Apache-2.0
// spec-kind: boundary
// spec-version: 0.2.0
//
// Boundary between a call of `BehaviorTestKit` that checks the oldest effect, `expect_effect` or
// `expect_effect_matching`, and the drop of that effect (#3993).
//
// The call takes the effect out of the kit. Pekko leaves it to the garbage collector. Rust drops it
// before the call ends, and a `Drop` of the user may panic. Every effect of this model does. While
// the panic of a failed check unwinds, that second panic would end the test process.
//
// So the call keeps the panic of the drop inside, and its result depends on the check alone. This
// also holds when the comparison itself panics: the `PartialEq` of a message, or the matcher.
// What the kit still keeps when the test lets go of it is not part of this model (#3948).
//
// Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f
// impl: actor-testkit-typed/src/main/scala/org/apache/pekko/actor/testkit/typed/internal/BehaviorTestKitImpl.scala:119-124, actor-testkit-typed/src/main/scala/org/apache/pekko/actor/testkit/typed/internal/BehaviorTestKitImpl.scala:136-145
// spec: actor-testkit-typed/src/test/scala/org/apache/pekko/actor/testkit/typed/scaladsl/BehaviorTestKitSpec.scala:234, actor-testkit-typed/src/test/scala/org/apache/pekko/actor/testkit/typed/scaladsl/BehaviorTestKitSpec.scala:244-253, actor-testkit-typed/src/test/scala/org/apache/pekko/actor/testkit/typed/scaladsl/BehaviorTestKitSpec.scala:255-262
// Differences: an effect may fail as it is dropped, which the garbage collector never does.
module behavior_test_kit_expect_effect_drop_rules {
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor-testkit-typed/src/main/scala/org/apache/pekko/actor/testkit/typed/internal/BehaviorTestKitImpl.scala:119-145
  type Method = ExpectEffect | ExpectEffectMatching

  // fraktor-added: how the expectation of a call compares with the oldest effect. `Breaks` is
  // a comparison that panics itself.
  type Answer = Fits | Differs | Breaks

  // fraktor-added: how the last call ended for the test. `DropFailed` is the panic of a drop that
  // took the place of the result.
  type Verdict = NoCall | Passed | AssertionFailed | ComparisonFailed | DropFailed

  // fraktor-added: the last call of the test.
  type Call = NotAsked | Asked({ method: Method, answer: Answer })

  // fraktor-added: what the test sees of the calls.
  type Contract = {
    recorded: int,
    kept: int,
    dropped: int,
    call: Call,
    verdict: Verdict,
    testGoesOn: bool,
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor-testkit-typed/src/main/scala/org/apache/pekko/actor/testkit/typed/internal/BehaviorTestKitImpl.scala:119-124
  // The check alone decides. A comparison that throws lets its own error through.
  pure def verdictOf(answer: Answer): Verdict = match answer {
    | Fits => Passed
    | Differs => AssertionFailed
    | Breaks => ComparisonFailed
  }

  // fraktor-added: an effect that was taken out was dropped once.
  pure def takenEffectsGo(c: Contract): bool = c.dropped == c.recorded - c.kept

  // fraktor-added: no drop changes the result of a call.
  pure def checkDecides(c: Contract): bool = match c.call {
    | NotAsked => c.verdict == NoCall
    | Asked(call) => c.verdict == verdictOf(call.answer)
  }

  // fraktor-added: the test process never ends early.
  pure def processGoesOn(c: Contract): bool = c.testGoesOn

  // fraktor-added: all three rules together.
  pure def contractHolds(c: Contract): bool = and {
    takenEffectsGo(c),
    checkDecides(c),
    processGoesOn(c),
  }
}

module behavior_test_kit_expect_effect_drop_boundary {
  import behavior_test_kit_expect_effect_drop_rules.*

  // fraktor-added: bound of the effects in one run of the model.
  pure val MAX_EFFECTS = 3

  // fraktor-added: both calls that check the oldest effect.
  pure val METHODS: Set[Method] = Set(ExpectEffect, ExpectEffectMatching)

  // fraktor-added: one kit, and what the test has seen of its calls.
  type State = {
    recorded: int,
    kept: int,
    dropped: int,
    call: Call,
    verdict: Verdict,
    testGoesOn: bool,
  }

  // fraktor-added: the single state variable.
  var state: State

  // fraktor-added: a kit without effects, which the test has not asked yet.
  pure val initial: State = {
    recorded: 0,
    kept: 0,
    dropped: 0,
    call: NotAsked,
    verdict: NoCall,
    testGoesOn: true,
  }

  // fraktor-added: projects the state into the boundary contract.
  pure def view(s: State): Contract = {
    recorded: s.recorded,
    kept: s.kept,
    dropped: s.dropped,
    call: s.call,
    verdict: s.verdict,
    testGoesOn: s.testGoesOn,
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor-testkit-typed/src/main/scala/org/apache/pekko/actor/testkit/typed/internal/BehaviorTestKitImpl.scala:119-124
  // Both methods poll the oldest effect, whatever the check says. With none left they compare with
  // `NoEffects`, and there is nothing to drop.
  pure def checked(s: State, method: Method, answer: Answer): State = {
    val taken = if (s.kept > 0) 1 else 0
    {
      ...s,
      kept: s.kept - taken,
      dropped: s.dropped + taken,
      call: Asked({ method: method, answer: answer }),
      verdict: verdictOf(answer),
    }
  }

  // fraktor-added: a kit without effects.
  action init: bool = state' = initial

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor-testkit-typed/src/main/scala/org/apache/pekko/actor/testkit/typed/internal/EffectfulActorContext.scala:150-153
  action record: bool = all {
    state.recorded < MAX_EFFECTS,
    state' = { ...state, recorded: state.recorded + 1, kept: state.kept + 1 },
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor-testkit-typed/src/main/scala/org/apache/pekko/actor/testkit/typed/internal/BehaviorTestKitImpl.scala:119-145
  // A comparison panics only on a message, so `Breaks` needs an effect.
  action checkWith(method: Method, answer: Answer): bool = all {
    answer == Breaks implies state.kept > 0,
    state' = checked(state, method, answer),
  }

  // fraktor-added: the test checks the oldest effect with either call.
  action check: bool = {
    nondet method = METHODS.oneOf()
    nondet answer = Set(Fits, Differs, Breaks).oneOf()
    checkWith(method, answer)
  }

  // fraktor-added: next-state relation of the model.
  action step: bool = any { record, check }

  // fraktor-added: the behavior records an effect as the first step of a walk.
  action recordFirst: bool = all {
    state == initial,
    record,
  }

  // fraktor-added: stutters once the test has asked.
  action rest: bool = all {
    state.call != NotAsked,
    state' = state,
  }

  // fraktor-added: negative control, the drop ends the process while `expect_effect` fails (#3993).
  action mutantExpectEffectAborts: bool = {
    nondet answer = Set(Differs, Breaks).oneOf()
    all {
      state.kept > 0,
      state' = { ...checked(state, ExpectEffect, answer), testGoesOn: false },
    }
  }

  // fraktor-added: negative control, the same for `expect_effect_matching` (#3993).
  action mutantMatchingAborts: bool = {
    nondet answer = Set(Differs, Breaks).oneOf()
    all {
      state.kept > 0,
      state' = { ...checked(state, ExpectEffectMatching, answer), testGoesOn: false },
    }
  }

  // fraktor-added: negative control, the panic of the drop fails a check that holds.
  action mutantDropFailsCheck: bool = {
    nondet method = METHODS.oneOf()
    all {
      state.kept > 0,
      state' = { ...checked(state, method, Fits), verdict: DropFailed },
    }
  }

  // fraktor-added: negative control, the panic of the drop takes the place of the failure.
  action mutantDropHidesFailure: bool = {
    nondet method = METHODS.oneOf()
    nondet answer = Set(Differs, Breaks).oneOf()
    all {
      state.kept > 0,
      state' = { ...checked(state, method, answer), verdict: DropFailed },
    }
  }

  // fraktor-added: negative control, the call never drops the effect that it took.
  action mutantEffectLeaks: bool = {
    nondet method = METHODS.oneOf()
    nondet answer = Set(Fits, Differs, Breaks).oneOf()
    all {
      state.kept > 0,
      state' = { ...checked(state, method, answer), dropped: state.dropped },
    }
  }

  // fraktor-added: walks that may take `mutantExpectEffectAborts`.
  action mutantStepExpectEffectAborts: bool = any { recordFirst, mutantExpectEffectAborts, rest }

  // fraktor-added: walks that may take `mutantMatchingAborts`.
  action mutantStepMatchingAborts: bool = any { recordFirst, mutantMatchingAborts, rest }

  // fraktor-added: walks that may take `mutantDropFailsCheck`.
  action mutantStepDropFailsCheck: bool = any { recordFirst, mutantDropFailsCheck, rest }

  // fraktor-added: walks that may take `mutantDropHidesFailure`.
  action mutantStepDropHidesFailure: bool = any { recordFirst, mutantDropHidesFailure, rest }

  // fraktor-added: walks that may take `mutantEffectLeaks`.
  action mutantStepEffectLeaks: bool = any { recordFirst, mutantEffectLeaks, rest }

  // fraktor-added: invariant checked by `quint verify`.
  val invariant: bool = contractHolds(view(state))

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor-testkit-typed/src/test/scala/org/apache/pekko/actor/testkit/typed/scaladsl/BehaviorTestKitSpec.scala:244-253
  // The failed check takes its effect along, and the next check sees the next effect.
  run failedChecksGoOnWithTheNextEffectTest = init
    .then(record)
    .then(record)
    .then(checkWith(ExpectEffect, Differs))
    .expect(state.verdict == AssertionFailed and state.dropped == 1 and state.kept == 1 and invariant)
    .then(checkWith(ExpectEffectMatching, Differs))
    .expect(state.verdict == AssertionFailed and state.dropped == 2 and state.kept == 0 and invariant)

  // fraktor-added: a comparison that panics itself takes the effect along as well.
  run brokenComparisonsDropTheEffectTest = init
    .then(record)
    .then(record)
    .then(checkWith(ExpectEffect, Breaks))
    .expect(state.verdict == ComparisonFailed and state.dropped == 1 and invariant)
    .then(checkWith(ExpectEffectMatching, Breaks))
    .expect(state.verdict == ComparisonFailed and state.dropped == 2 and invariant)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor-testkit-typed/src/test/scala/org/apache/pekko/actor/testkit/typed/scaladsl/BehaviorTestKitSpec.scala:255-262
  run checksThatHoldPassTest = init
    .then(record)
    .then(record)
    .then(checkWith(ExpectEffectMatching, Fits))
    .expect(state.verdict == Passed and state.dropped == 1 and invariant)
    .then(checkWith(ExpectEffect, Fits))
    .expect(state.verdict == Passed and state.dropped == 2 and invariant)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor-testkit-typed/src/test/scala/org/apache/pekko/actor/testkit/typed/scaladsl/BehaviorTestKitSpec.scala:234
  run noEffectsLeaveNothingToDropTest = init
    .then(checkWith(ExpectEffect, Fits))
    .expect(state.verdict == Passed and state.dropped == 0 and invariant)
    .then(checkWith(ExpectEffect, Differs))
    .expect(state.verdict == AssertionFailed and state.dropped == 0 and invariant)

  // fraktor-added: negative control breaks `processGoesOn` for `expect_effect`.
  run mutantExpectEffectAbortsTest = init
    .then(recordFirst)
    .then(mutantExpectEffectAborts)
    .expect(not(processGoesOn(view(state))) and not(invariant))

  // fraktor-added: negative control breaks `processGoesOn` for `expect_effect_matching`.
  run mutantMatchingAbortsTest = init
    .then(recordFirst)
    .then(mutantMatchingAborts)
    .expect(not(processGoesOn(view(state))) and not(invariant))

  // fraktor-added: negative control breaks `checkDecides` for a check that holds.
  run mutantDropFailsCheckTest = init
    .then(recordFirst)
    .then(mutantDropFailsCheck)
    .expect(not(checkDecides(view(state))) and not(invariant))

  // fraktor-added: negative control breaks `checkDecides` for a check that fails.
  run mutantDropHidesFailureTest = init
    .then(recordFirst)
    .then(mutantDropHidesFailure)
    .expect(not(checkDecides(view(state))) and not(invariant))

  // fraktor-added: negative control breaks `takenEffectsGo`.
  run mutantEffectLeaksTest = init
    .then(recordFirst)
    .then(mutantEffectLeaks)
    .expect(not(takenEffectsGo(view(state))) and not(invariant))
}
