// SPDX-License-Identifier: Apache-2.0
// spec-kind: interface
// spec-version: 0.2.0
//
// Which exponential backoff factor and which random factor a circuit breaker accepts, when it is looked up by its
// identifier and when `withRandomFactor` copies it, and which of the two a refusal names.
//
// Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f
// impl: actor/src/main/scala/org/apache/pekko/pattern/CircuitBreaker.scala:145-146, actor/src/main/scala/org/apache/pekko/pattern/CircuitBreaker.scala:246-257, actor/src/main/scala/org/apache/pekko/pattern/CircuitBreakersRegistry.scala:72-100
// spec: actor-tests/src/test/scala/org/apache/pekko/pattern/CircuitBreakerSpec.scala:481-501
// Differences: none.
module circuit_breaker_factors_contract {
  import backoff_options_rules.* from "./backoff_options_contract"

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/pattern/CircuitBreaker.scala:139-140
  type Factors = { exponentialBackoff: Factor, random: Factor }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/pattern/CircuitBreaker.scala:145-146
  type Rule = ExponentialBackoffFactor | RandomFactor

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/pattern/CircuitBreakersRegistry.scala:99-100
  // The caller has a breaker with these factors, or an error that names the rule.
  type Outcome = NoBreaker | Breaker(Factors) | Refused(Rule)

  // fraktor-added: the factors of the section, the factors of the last constructor call, and what it gave.
  type State = { section: Factors, asked: Factors, outcome: Outcome }

  // fraktor-added: the one state variable.
  var state: State

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/resources/reference.conf:1480-1485
  pure val initial: State = {
    section: { exponentialBackoff: One, random: Zero },
    asked: { exponentialBackoff: One, random: Zero },
    outcome: NoBreaker,
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/pattern/CircuitBreaker.scala:145-146
  // Each `require` throws, so the second is reached only when the first holds.
  pure def constructed(f: Factors): Outcome =
    if (not(isAtMost(One, f.exponentialBackoff))) Refused(ExponentialBackoffFactor)
    else if (not(isInUnitInterval(f.random))) Refused(RandomFactor)
    else Breaker(f)

  // fraktor-added: the numbers from 1 upwards one by one, to check the first `require` against. No bound is above
  // them, so the infinity belongs to them.
  pure def isNumberFromOneUpwards(f: Factor): bool = match f {
    | NotANumber => false
    | MinusInfinity => false
    | JustBelowZero => false
    | MinusZero => false
    | Zero => false
    | JustAboveZero => false
    | JustBelowOne => false
    | One => true
    | JustAboveOne => true
    | Largest => true
    | PlusInfinity => true
  }

  // fraktor-added: the numbers from 0 to 1 one by one, to check the second `require` against.
  pure def isNumberFromZeroToOne(f: Factor): bool =
    f.in(Set(MinusZero, Zero, JustAboveZero, JustBelowOne, One))

  // fraktor-added: the factors of the section in `reference.conf`, and no breaker yet.
  action init: bool = state' = initial

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/pattern/CircuitBreakersRegistry.scala:81-82
  action configures(section: Factors): bool =
    state' = { section: section, asked: section, outcome: NoBreaker }

  // fraktor-added: starts a system with another section.
  action configure: bool = {
    nondet exponentialBackoff = FACTORS.oneOf()
    nondet random = FACTORS.oneOf()
    configures({ exponentialBackoff: exponentialBackoff, random: random })
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/pattern/CircuitBreakersRegistry.scala:99-100
  // A refusal leaves no breaker behind, so the next lookup constructs again.
  action lookup: bool = state' = { ...state, asked: state.section, outcome: constructed(state.section) }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/pattern/CircuitBreaker.scala:246-257
  action copies(random: Factor): bool = all {
    state.outcome == Breaker(state.asked),
    state' = {
      ...state,
      asked: { ...state.asked, random: random },
      outcome: constructed({ ...state.asked, random: random }),
    },
  }

  // fraktor-added: picks the random factor of the copy.
  action withRandomFactor: bool = {
    nondet random = FACTORS.oneOf()
    copies(random)
  }

  // fraktor-added: next-state relation of the model.
  action step: bool = any { configure, lookup, withRandomFactor }

  // fraktor-added: looks up with a wrong outcome, and only where it is wrong.
  action mutantLooksUp(wrong: Outcome): bool = all {
    wrong != constructed(state.section),
    state' = { ...state, asked: state.section, outcome: wrong },
  }

  // fraktor-added: negative control, the random factor is checked first.
  action mutantChecksRandomFirst: bool = all {
    not(isInUnitInterval(state.section.random)),
    mutantLooksUp(Refused(RandomFactor)),
  }

  // fraktor-added: negative control, NaN passes because it is neither below nor above a bound.
  action mutantAcceptsNotANumber: bool = all {
    state.section.exponentialBackoff == NotANumber or state.section.random == NotANumber,
    state.section.exponentialBackoff == NotANumber or isAtMost(One, state.section.exponentialBackoff),
    state.section.random == NotANumber or isInUnitInterval(state.section.random),
    mutantLooksUp(Breaker(state.section)),
  }

  // fraktor-added: negative control, the exponential backoff factor has to be above 1.0.
  action mutantExcludesOne: bool = all {
    state.section.exponentialBackoff == One,
    mutantLooksUp(Refused(ExponentialBackoffFactor)),
  }

  // fraktor-added: negative control, the exponential backoff factor has to be finite.
  action mutantRefusesInfinity: bool = all {
    state.section.exponentialBackoff == PlusInfinity,
    mutantLooksUp(Refused(ExponentialBackoffFactor)),
  }

  // fraktor-added: the walks of `mutantChecksRandomFirst`.
  action mutantStepChecksRandomFirst: bool = any { configure, mutantChecksRandomFirst }

  // fraktor-added: the walks of `mutantAcceptsNotANumber`.
  action mutantStepAcceptsNotANumber: bool = any { configure, mutantAcceptsNotANumber }

  // fraktor-added: the walks of `mutantExcludesOne`.
  action mutantStepExcludesOne: bool = any { configure, mutantExcludesOne }

  // fraktor-added: the walks of `mutantRefusesInfinity`.
  action mutantStepRefusesInfinity: bool = any { configure, mutantRefusesInfinity }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/pattern/CircuitBreaker.scala:145-146
  // The rule that a refusal names is broken, and the one before it holds.
  val refusalNamesTheFirstBrokenRule: bool = match state.outcome {
    | Refused(rule) => match rule {
        | ExponentialBackoffFactor => not(isNumberFromOneUpwards(state.asked.exponentialBackoff))
        | RandomFactor => and {
            isNumberFromOneUpwards(state.asked.exponentialBackoff),
            not(isNumberFromZeroToOne(state.asked.random)),
          }
      }
    | NoBreaker => true
    | Breaker(_) => true
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/pattern/CircuitBreaker.scala:145-146
  val breakerKeepsAskedFactors: bool = match state.outcome {
    | Breaker(factors) => and {
        factors == state.asked,
        isNumberFromOneUpwards(factors.exponentialBackoff),
        isNumberFromZeroToOne(factors.random),
      }
    | NoBreaker => true
    | Refused(_) => true
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/pattern/CircuitBreaker.scala:145-146
  val invariant: bool = refusalNamesTheFirstBrokenRule and breakerKeepsAskedFactors

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/pattern/CircuitBreaker.scala:145-146
  run firstBrokenRuleIsNamedTest = init
    .then(configures({ exponentialBackoff: NotANumber, random: NotANumber }))
    .then(lookup)
    .expect(state.outcome == Refused(ExponentialBackoffFactor) and invariant)
    .then(configures({ exponentialBackoff: PlusInfinity, random: NotANumber }))
    .then(lookup)
    .expect(state.outcome == Refused(RandomFactor) and invariant)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/pattern/CircuitBreaker.scala:246-257
  run copyIsCheckedAsWellTest = init
    .then(lookup)
    .then(copies(One))
    .expect(state.outcome == Breaker({ exponentialBackoff: One, random: One }) and invariant)
    .then(copies(NotANumber))
    .expect(state.outcome == Refused(RandomFactor) and invariant)

  // fraktor-added: the first negative control breaks the invariant.
  run mutantChecksRandomFirstTest = init
    .then(configures({ exponentialBackoff: NotANumber, random: NotANumber }))
    .then(mutantChecksRandomFirst)
    .expect(not(refusalNamesTheFirstBrokenRule))

  // fraktor-added: the second negative control breaks the invariant.
  run mutantAcceptsNotANumberTest = init
    .then(configures({ exponentialBackoff: NotANumber, random: Zero }))
    .then(mutantAcceptsNotANumber)
    .expect(not(breakerKeepsAskedFactors))

  // fraktor-added: the third negative control breaks the invariant.
  run mutantExcludesOneTest = init
    .then(mutantExcludesOne)
    .expect(not(refusalNamesTheFirstBrokenRule))

  // fraktor-added: the fourth negative control breaks the invariant.
  run mutantRefusesInfinityTest = init
    .then(configures({ exponentialBackoff: PlusInfinity, random: Zero }))
    .then(mutantRefusesInfinity)
    .expect(not(refusalNamesTheFirstBrokenRule))
}
