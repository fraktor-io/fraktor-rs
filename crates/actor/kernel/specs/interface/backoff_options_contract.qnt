// SPDX-License-Identifier: Apache-2.0
// spec-kind: interface
// spec-version: 0.2.0
//
// Which options a backoff supervisor accepts, which reset of the restart count they stand for, and which
// rule a refusal names when the options break more than one.
//
// Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f
// impl: actor/src/main/scala/org/apache/pekko/pattern/BackoffOptions.scala:349-389, actor/src/main/scala/org/apache/pekko/pattern/BackoffOptions.scala:404-436, actor/src/main/scala/org/apache/pekko/pattern/BackoffOptions.scala:450-453
// spec: actor-tests/src/test/scala/org/apache/pekko/pattern/BackoffSupervisorSpec.scala:141-186
// Differences: none.
module backoff_options_rules {
  // fraktor-added: every `Factor`.
  pure val FACTORS = Set(
    NotANumber, MinusInfinity, JustBelowZero, MinusZero, Zero, JustAboveZero, JustBelowOne, One, JustAboveOne,
    Largest, PlusInfinity
  )

  // fraktor-added: a number of the type `Double`, one for each side of each bound that a check of a factor has.
  // `Just…` are the neighbours of the bound, and `Largest` is the largest finite number.
  type Factor =
    NotANumber | MinusInfinity | JustBelowZero | MinusZero | Zero | JustAboveZero | JustBelowOne | One
    | JustAboveOne | Largest | PlusInfinity

  // fraktor-added: where the number stands in the order of `Double`. `-0.0` equals `0.0`, and NaN has no place.
  pure def place(f: Factor): int = match f {
    | NotANumber => 0
    | MinusInfinity => -2
    | JustBelowZero => -1
    | MinusZero => 0
    | Zero => 0
    | JustAboveZero => 1
    | JustBelowOne => 2
    | One => 3
    | JustAboveOne => 4
    | Largest => 5
    | PlusInfinity => 6
  }

  // fraktor-added: `a <= b`, which is false when one of them is NaN.
  pure def isAtMost(a: Factor, b: Factor): bool = and {
    a != NotANumber,
    b != NotANumber,
    place(a) <= place(b),
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/pattern/BackoffOptions.scala:383
  pure def isInUnitInterval(f: Factor): bool = isAtMost(Zero, f) and isAtMost(f, One)
}

module backoff_options_contract {
  import backoff_options_rules.*

  // fraktor-added: the minimum and the maximum backoff, in one unit of time.
  pure val BACKOFFS = Set(0, 1, 2)

  // fraktor-added: what a caller may configure as the reset. The durations reach below and above every backoff.
  pure val RESETS =
    Set(Unset, Configured(ManualReset), Configured(AutoReset(0)), Configured(AutoReset(1)),
      Configured(AutoReset(2)), Configured(AutoReset(3)))

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/pattern/BackoffOptions.scala:349-436
  // `BackoffOnStopOptionsImpl` or `BackoffOnFailureOptionsImpl`.
  type Builder = OnStop | OnFailure

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/pattern/BackoffOptions.scala:450-453
  type BackoffReset = ManualReset | AutoReset(int)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/pattern/BackoffOptions.scala:355
  type ConfiguredReset = Unset | Configured(BackoffReset)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/pattern/BackoffOptions.scala:349-355
  type Options = {
    builder: Builder,
    minBackoff: int,
    maxBackoff: int,
    randomFactor: Factor,
    reset: ConfiguredReset,
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/pattern/BackoffOptions.scala:381-388
  type Rule = MinBackoff | MaxBackoff | RandomFactor | ResetBackoff

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/pattern/BackoffOptions.scala:380-401
  // The supervisor has the reset, or the error names the rule.
  type Outcome = NotBuilt | Accepted(BackoffReset) | Refused(Rule)

  // fraktor-added: the options, and what `props` made of them.
  type State = { options: Options, outcome: Outcome }

  // fraktor-added: the one state variable.
  var state: State

  // fraktor-added: options that nobody has built.
  pure val initial: State = {
    options: { builder: OnStop, minBackoff: 1, maxBackoff: 1, randomFactor: Zero, reset: Unset },
    outcome: NotBuilt,
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/pattern/BackoffOptions.scala:361
  pure def backoffReset(o: Options): BackoffReset = match o.reset {
    | Unset => AutoReset(o.minBackoff)
    | Configured(reset) => reset
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/pattern/BackoffOptions.scala:384-388
  pure def resetHolds(o: Options): bool = match backoffReset(o) {
    | ManualReset => true
    | AutoReset(resetBackoff) => o.minBackoff <= resetBackoff and resetBackoff <= o.maxBackoff
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/pattern/BackoffOptions.scala:380-388
  // Each `require` throws, so a later one is reached only when the earlier ones hold.
  pure def built(o: Options): Outcome =
    if (not(o.minBackoff > 0)) Refused(MinBackoff)
    else if (not(o.maxBackoff >= o.minBackoff)) Refused(MaxBackoff)
    else if (not(isInUnitInterval(o.randomFactor))) Refused(RandomFactor)
    else if (not(resetHolds(o))) Refused(ResetBackoff)
    else Accepted(backoffReset(o))

  // fraktor-added: the numbers from 0 to 1 one by one, to check `isInUnitInterval` against.
  pure def isNumberFromZeroToOne(f: Factor): bool = match f {
    | NotANumber => false
    | MinusInfinity => false
    | JustBelowZero => false
    | MinusZero => true
    | Zero => true
    | JustAboveZero => true
    | JustBelowOne => true
    | One => true
    | JustAboveOne => false
    | Largest => false
    | PlusInfinity => false
  }

  // fraktor-added: options that nobody has built.
  action init: bool = state' = initial

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/pattern/BackoffOptions.scala:349-365
  action configures(options: Options): bool = state' = { options: options, outcome: NotBuilt }

  // fraktor-added: picks the options.
  action configure: bool = {
    nondet builder = Set(OnStop, OnFailure).oneOf()
    nondet minBackoff = BACKOFFS.oneOf()
    nondet maxBackoff = BACKOFFS.oneOf()
    nondet randomFactor = FACTORS.oneOf()
    nondet reset = RESETS.oneOf()
    configures({
      builder: builder,
      minBackoff: minBackoff,
      maxBackoff: maxBackoff,
      randomFactor: randomFactor,
      reset: reset,
    })
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/pattern/BackoffOptions.scala:380-401
  action build: bool = all {
    state.outcome == NotBuilt,
    state' = { ...state, outcome: built(state.options) },
  }

  // fraktor-added: next-state relation of the model.
  action step: bool = any { configure, build }

  // fraktor-added: builds with a wrong outcome, and only where it is wrong.
  action mutantBuilds(wrong: Outcome): bool = all {
    state.outcome == NotBuilt,
    wrong != built(state.options),
    state' = { ...state, outcome: wrong },
  }

  // fraktor-added: negative control, the random factor is checked before the durations.
  action mutantChecksFactorFirst: bool = all {
    not(isInUnitInterval(state.options.randomFactor)),
    mutantBuilds(Refused(RandomFactor)),
  }

  // fraktor-added: negative control, options without a configured reset never reset the count on their own.
  action mutantDefaultsToManualReset: bool = all {
    state.options.reset == Unset,
    built(state.options) == Accepted(backoffReset(state.options)),
    mutantBuilds(Accepted(ManualReset)),
  }

  // fraktor-added: negative control, the random factor has to be below 1.0.
  action mutantExcludesOne: bool = all {
    state.options.randomFactor == One,
    built(state.options) == Accepted(backoffReset(state.options)),
    mutantBuilds(Refused(RandomFactor)),
  }

  // fraktor-added: negative control, the sign of `-0.0` counts.
  action mutantRefusesMinusZero: bool = all {
    state.options.randomFactor == MinusZero,
    built(state.options) == Accepted(backoffReset(state.options)),
    mutantBuilds(Refused(RandomFactor)),
  }

  // fraktor-added: negative control, NaN passes because it is neither below 0.0 nor above 1.0.
  action mutantAcceptsNotANumber: bool = all {
    state.options.randomFactor == NotANumber,
    built({ ...state.options, randomFactor: Zero }) == Accepted(backoffReset(state.options)),
    mutantBuilds(Accepted(backoffReset(state.options))),
  }

  // fraktor-added: negative control, the automatic reset has no bounds.
  action mutantIgnoresResetBounds: bool = all {
    built(state.options) == Refused(ResetBackoff),
    mutantBuilds(Accepted(backoffReset(state.options))),
  }

  // fraktor-added: the walks of `mutantChecksFactorFirst`.
  action mutantStepChecksFactorFirst: bool = any { configure, mutantChecksFactorFirst }

  // fraktor-added: the walks of `mutantDefaultsToManualReset`.
  action mutantStepDefaultsToManualReset: bool = any { configure, mutantDefaultsToManualReset }

  // fraktor-added: the walks of `mutantExcludesOne`.
  action mutantStepExcludesOne: bool = any { configure, mutantExcludesOne }

  // fraktor-added: the walks of `mutantRefusesMinusZero`.
  action mutantStepRefusesMinusZero: bool = any { configure, mutantRefusesMinusZero }

  // fraktor-added: the walks of `mutantAcceptsNotANumber`.
  action mutantStepAcceptsNotANumber: bool = any { configure, mutantAcceptsNotANumber }

  // fraktor-added: the walks of `mutantIgnoresResetBounds`.
  action mutantStepIgnoresResetBounds: bool = any { configure, mutantIgnoresResetBounds }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/pattern/BackoffOptions.scala:381-388
  // The rule that a refusal names is broken, and every rule before it holds.
  val refusalNamesTheFirstBrokenRule: bool = match state.outcome {
    | Refused(rule) => match rule {
        | MinBackoff => state.options.minBackoff <= 0
        | MaxBackoff => 0 < state.options.minBackoff and state.options.maxBackoff < state.options.minBackoff
        | RandomFactor => and {
            0 < state.options.minBackoff,
            state.options.minBackoff <= state.options.maxBackoff,
            not(isNumberFromZeroToOne(state.options.randomFactor)),
          }
        | ResetBackoff => and {
            0 < state.options.minBackoff,
            state.options.minBackoff <= state.options.maxBackoff,
            isNumberFromZeroToOne(state.options.randomFactor),
            not(resetHolds(state.options)),
          }
      }
    | NotBuilt => true
    | Accepted(_) => true
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/pattern/BackoffOptions.scala:381-388
  val acceptedOptionsBreakNoRule: bool = match state.outcome {
    | Accepted(reset) => and {
        0 < state.options.minBackoff,
        state.options.minBackoff <= state.options.maxBackoff,
        isNumberFromZeroToOne(state.options.randomFactor),
        match reset {
          | ManualReset => true
          | AutoReset(resetBackoff) =>
            state.options.minBackoff <= resetBackoff and resetBackoff <= state.options.maxBackoff
        },
      }
    | NotBuilt => true
    | Refused(_) => true
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/pattern/BackoffOptions.scala:361
  val acceptedResetIsTheConfiguredOne: bool = match state.outcome {
    | Accepted(reset) => match state.options.reset {
        | Unset => reset == AutoReset(state.options.minBackoff)
        | Configured(configured) => reset == configured
      }
    | NotBuilt => true
    | Refused(_) => true
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/pattern/BackoffOptions.scala:380-401
  val invariant: bool = and {
    refusalNamesTheFirstBrokenRule,
    acceptedOptionsBreakNoRule,
    acceptedResetIsTheConfiguredOne,
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/pattern/BackoffOptions.scala:361
  run defaultResetsAfterTheMinimumTest = init
    .then(configures({ ...initial.options, minBackoff: 1, maxBackoff: 2 }))
    .then(build)
    .expect(state.outcome == Accepted(AutoReset(1)) and invariant)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor-tests/src/test/scala/org/apache/pekko/pattern/BackoffSupervisorSpec.scala:141-186
  run manualResetIsKeptTest = init
    .then(configures({ ...initial.options, builder: OnFailure, reset: Configured(ManualReset) }))
    .then(build)
    .expect(state.outcome == Accepted(ManualReset) and invariant)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/pattern/BackoffOptions.scala:381-388
  run firstBrokenRuleIsNamedTest = init
    .then(configures({ ...initial.options, minBackoff: 0, randomFactor: NotANumber, reset: Configured(AutoReset(3)) }))
    .then(build)
    .expect(state.outcome == Refused(MinBackoff) and invariant)
    .then(configures({ ...initial.options, minBackoff: 2, randomFactor: NotANumber, reset: Configured(AutoReset(3)) }))
    .then(build)
    .expect(state.outcome == Refused(MaxBackoff) and invariant)
    .then(configures({ ...initial.options, randomFactor: NotANumber, reset: Configured(AutoReset(3)) }))
    .then(build)
    .expect(state.outcome == Refused(RandomFactor) and invariant)
    .then(configures({ ...initial.options, reset: Configured(AutoReset(3)) }))
    .then(build)
    .expect(state.outcome == Refused(ResetBackoff) and invariant)

  // fraktor-added: the first negative control breaks the invariant.
  run mutantChecksFactorFirstTest = init
    .then(configures({ ...initial.options, minBackoff: 0, randomFactor: NotANumber }))
    .then(mutantChecksFactorFirst)
    .expect(not(refusalNamesTheFirstBrokenRule))

  // fraktor-added: the second negative control breaks the invariant.
  run mutantDefaultsToManualResetTest = init
    .then(mutantDefaultsToManualReset)
    .expect(not(acceptedResetIsTheConfiguredOne))

  // fraktor-added: the third negative control breaks the invariant.
  run mutantExcludesOneTest = init
    .then(configures({ ...initial.options, randomFactor: One }))
    .then(mutantExcludesOne)
    .expect(not(refusalNamesTheFirstBrokenRule))

  // fraktor-added: the fourth negative control breaks the invariant.
  run mutantRefusesMinusZeroTest = init
    .then(configures({ ...initial.options, randomFactor: MinusZero }))
    .then(mutantRefusesMinusZero)
    .expect(not(refusalNamesTheFirstBrokenRule))

  // fraktor-added: the fifth negative control breaks the invariant.
  run mutantAcceptsNotANumberTest = init
    .then(configures({ ...initial.options, randomFactor: NotANumber }))
    .then(mutantAcceptsNotANumber)
    .expect(not(acceptedOptionsBreakNoRule))

  // fraktor-added: the sixth negative control breaks the invariant.
  run mutantIgnoresResetBoundsTest = init
    .then(configures({ ...initial.options, reset: Configured(AutoReset(2)) }))
    .then(mutantIgnoresResetBounds)
    .expect(not(acceptedOptionsBreakNoRule))
}
