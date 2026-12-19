// SPDX-License-Identifier: Apache-2.0
// spec-kind: boundary
// The validation a fixture's `violates = [term, action]` declaration demands
// from `xtask quint-fixtures`, and the verdict of tools/xtask/quint-fixtures-domain.
// The original spec's invariant must hold. Each named term and the invariant
// must fail right after the declared action on the mutant, and when both fail
// they must fail on the same trace.
module quint_fixture_violations {
  type Verdict = {
    baselineHolds: bool,
    invariantActionOk: bool,
    termActionOk: bool,
    tracesAgree: bool,
  }

  pure def verdictOf(
    baselineFailed: bool,
    invariantFails: bool,
    invariantActionMatches: bool,
    termFails: bool,
    termActionMatches: bool,
    sameTrace: bool,
  ): Verdict = {
    baselineHolds: if (baselineFailed) false else true,
    invariantActionOk: if (invariantFails) invariantActionMatches else false,
    termActionOk: if (termFails) termActionMatches else false,
    tracesAgree: if (invariantFails and termFails) sameTrace else true,
  }

  pure def clean(v: Verdict): bool =
    and { v.baselineHolds, v.invariantActionOk, v.termActionOk, v.tracesAgree }

  var scenario: int
  var baselineFailed: bool
  var invariantFails: bool
  var invariantActionMatches: bool
  var termFails: bool
  var termActionMatches: bool
  var sameTrace: bool
  var baselineHolds: bool
  var invariantActionOk: bool
  var termActionOk: bool
  var tracesAgree: bool
  var exitCode: int

  action observe(
    sc: int,
    b: bool,
    invFails: bool,
    invMatches: bool,
    termFailsInput: bool,
    termMatches: bool,
    same: bool,
  ): bool = {
    val v = verdictOf(b, invFails, invMatches, termFailsInput, termMatches, same)
    all {
      scenario' = sc,
      baselineFailed' = b,
      invariantFails' = invFails,
      invariantActionMatches' = invMatches,
      termFails' = termFailsInput,
      termActionMatches' = termMatches,
      sameTrace' = same,
      baselineHolds' = v.baselineHolds,
      invariantActionOk' = v.invariantActionOk,
      termActionOk' = v.termActionOk,
      tracesAgree' = v.tracesAgree,
      exitCode' = if (clean(v)) 0 else 1,
    }
  }

  action init = observe(0, false, true, true, true, true, true)

  action step = {
    nondet b = Set(false, true).oneOf()
    nondet invFails = Set(false, true).oneOf()
    nondet invMatches = Set(false, true).oneOf()
    nondet termFailsInput = Set(false, true).oneOf()
    nondet termMatches = Set(false, true).oneOf()
    nondet same = Set(false, true).oneOf()
    observe(9, b, invFails, invMatches, termFailsInput, termMatches, same)
  }

  val invariant = and {
    baselineHolds == (not(baselineFailed)),
    invariantActionOk == (invariantFails and invariantActionMatches),
    termActionOk == (termFails and termActionMatches),
    tracesAgree == (not(invariantFails and termFails) or sameTrace),
    exitCode == (if (baselineHolds and invariantActionOk and termActionOk and tracesAgree) 0 else 1),
    (not(baselineHolds) or not(invariantActionOk) or not(termActionOk) or not(tracesAgree)) implies (exitCode == 1),
    (exitCode == 0) implies (baselineHolds and invariantActionOk and termActionOk and tracesAgree),
  }

  run validationTest =
    observe(0, false, true, true, true, true, true)
      .then(observe(1, true, false, false, false, false, true))
      .then(observe(2, false, true, false, true, false, false))
      .then(observe(3, false, true, true, true, true, false))
      .then(observe(4, false, true, true, false, false, true))
      .then(observe(5, false, false, false, false, false, true))
}
