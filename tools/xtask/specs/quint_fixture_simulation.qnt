// SPDX-License-Identifier: Apache-2.0
// spec-kind: boundary
// What `xtask quint-fixtures` demands from a `quint run` simulation declaration (#1746),
// and the verdict of tools/xtask/quint-fixtures-domain. The fixed step must exit 0 having
// observed `complete`, each counterexample step must exit 1 having violated `invariant`,
// a run must leave a state after the initial one, and a registration may claim the
// negative role only when the declaration lists counterexamples.
module quint_fixture_simulation {
  // One judged `quint run` and the registration of its output. `observed` and `violated`
  // are whether Quint printed `Observed complete` and `Invariant violated`. `states` counts
  // the ITF states, the initial one included, and is 0 when Quint wrote no ITF. `declared` is whether the declaration lists
  // counterexamples, and `negative` whether a registration claims the negative role.
  type Case = {
    counterexample: bool,
    exitCode: int,
    observed: bool,
    violated: bool,
    states: int,
    declared: bool,
    negative: bool,
  }

  type Verdict = { outcomeOk: bool, hasRows: bool, roleOk: bool, status: int }

  pure def outcomeOk(c: Case): bool =
    if (c.counterexample) c.exitCode == 1 and c.violated else c.exitCode == 0 and c.observed

  pure def hasRows(c: Case): bool = c.states > 1

  pure def roleOk(c: Case): bool = if (c.negative) c.declared else true

  pure def verdict(c: Case): Verdict = {
    outcomeOk: outcomeOk(c),
    hasRows: hasRows(c),
    roleOk: roleOk(c),
    status: if (not(roleOk(c))) 2 else if (outcomeOk(c) and hasRows(c)) 0 else 1,
  }

  pure def case(
    counterexample: bool, exitCode: int, observed: bool, violated: bool,
    states: int, declared: bool, negative: bool,
  ): Case = {
    counterexample: counterexample,
    exitCode: exitCode,
    observed: observed,
    violated: violated,
    states: states,
    declared: declared,
    negative: negative,
  }

  pure val cases = [
    // The fixed step observes `complete` after three states, with a counterexample declared.
    case(false, 0, true, false, 4, true, true),
    // The counterexample step violates `invariant` at its third state.
    case(true, 1, false, true, 3, true, true),
    // The fixed step violates `invariant`.
    case(false, 1, false, true, 3, false, false),
    // A declared counterexample step observes `complete` instead.
    case(true, 0, true, false, 4, true, true),
    // A declared counterexample step reaches neither: Quint exits 1 without a violation or an ITF.
    case(true, 1, false, false, 0, true, true),
    // The fixed step observes `complete` in the initial state and leaves no row.
    case(false, 0, true, false, 1, false, false),
    // A negative registration for an output without counterexamples.
    case(false, 0, true, false, 4, false, true),
    // A positive registration alone for an output without counterexamples.
    case(false, 0, true, false, 4, false, false),
    // A positive registration alone for an output with counterexamples.
    case(false, 0, true, false, 4, true, false),
  ]

  var current: Case
  var result: Verdict

  action observe(c: Case): bool = all { current' = c, result' = verdict(c) }
  action init = observe(cases[0])
  // Every combination of exit code, output text, states and registration, including
  // the ones where the exit code and the text disagree.
  action step = {
    nondet counterexample = Set(false, true).oneOf()
    nondet exitCode = Set(0, 1, 2).oneOf()
    nondet observed = Set(false, true).oneOf()
    nondet violated = Set(false, true).oneOf()
    nondet states = 0.to(4).oneOf()
    nondet declared = Set(false, true).oneOf()
    nondet negative = Set(false, true).oneOf()
    observe(case(counterexample, exitCode, observed, violated, states, declared, negative))
  }

  // The rule stated without the decision order of `verdict`.
  val invariant = and {
    result == verdict(current),
    (result.status == 0) iff (result.roleOk and result.outcomeOk and result.hasRows),
    (current.negative and not(current.declared)) implies result.status == 2,
    (current.counterexample and (current.exitCode != 1 or not(current.violated))) implies result.status != 0,
    (not(current.counterexample) and (current.exitCode != 0 or not(current.observed))) implies result.status != 0,
    current.states <= 1 implies result.status != 0,
  }

  run verdictsTest = init.expect(invariant and result.status == 0)
    .then(observe(cases[1])).expect(invariant and result.status == 0)
    .then(observe(cases[2])).expect(invariant and result.status == 1 and not(result.outcomeOk))
    .then(observe(cases[3])).expect(invariant and result.status == 1 and not(result.outcomeOk))
    .then(observe(cases[4])).expect(invariant and result.status == 1 and not(result.outcomeOk))
    .then(observe(cases[5])).expect(invariant and result.status == 1 and not(result.hasRows))
    .then(observe(cases[6])).expect(invariant and result.status == 2)
    .then(observe(cases[7])).expect(invariant and result.status == 0)
    .then(observe(cases[8])).expect(invariant and result.status == 0)
}
