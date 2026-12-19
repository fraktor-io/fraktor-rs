// SPDX-License-Identifier: Apache-2.0
// spec-kind: boundary
// What `xtask quint-fixtures` demands from a `quint run` simulation declaration (#1746),
// and the verdict of tools/xtask/quint-fixtures-domain. The fixed step must exit 0 having
// observed `complete`, each counterexample step must exit 1 having violated `invariant`,
// a run must leave a state after the initial one, and a registration may claim the
// negative role only when the declaration lists counterexamples.
module quint_fixture_simulation {
  // One judged `quint run` and the registration of its output. `states` counts the ITF
  // states, the initial one included. `declared` is whether the declaration lists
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

  pure def judged(counterexample: bool, exitCode: int, states: int, declared: bool, negative: bool): Case = {
    counterexample: counterexample,
    exitCode: exitCode,
    observed: exitCode == 0,
    violated: exitCode == 1,
    states: states,
    declared: declared,
    negative: negative,
  }

  pure val cases = [
    // The fixed step observes `complete` after three states, with a counterexample declared.
    judged(false, 0, 4, true, true),
    // The counterexample step violates `invariant` at its third state.
    judged(true, 1, 3, true, true),
    // The fixed step violates `invariant`.
    judged(false, 1, 3, false, false),
    // A declared counterexample step observes `complete` instead.
    judged(true, 0, 4, true, true),
    // The fixed step observes `complete` in the initial state and leaves no row.
    judged(false, 0, 1, false, false),
    // A negative registration for an output without counterexamples.
    judged(false, 0, 4, false, true),
    // A positive registration alone for an output without counterexamples.
    judged(false, 0, 4, false, false),
  ]

  var index: int
  var current: Case
  var result: Verdict

  action visit(i: int): bool = all {
    index' = i,
    current' = cases[i],
    result' = verdict(cases[i]),
  }
  action init = visit(0)
  action step = visit((index + 1) % cases.length())

  // The rule stated without the decision order of `verdict`.
  val invariant = and {
    result == verdict(current),
    (result.status == 0) iff (result.roleOk and result.outcomeOk and result.hasRows),
    (current.negative and not(current.declared)) implies result.status == 2,
    (current.counterexample and current.exitCode == 0) implies result.status != 0,
    (not(current.counterexample) and current.exitCode != 0) implies result.status != 0,
    current.states <= 1 implies result.status != 0,
  }

  run verdictsTest = init.expect(invariant and result.status == 0)
    .then(step).expect(invariant and result.status == 0)
    .then(step).expect(invariant and result.status == 1 and not(result.outcomeOk))
    .then(step).expect(invariant and result.status == 1 and not(result.outcomeOk))
    .then(step).expect(invariant and result.status == 1 and not(result.hasRows))
    .then(step).expect(invariant and result.status == 2)
    .then(step).expect(invariant and result.status == 0)
}
