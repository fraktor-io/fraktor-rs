// SPDX-License-Identifier: Apache-2.0
// spec-kind: boundary
// spec-version: 0.2.0
//
// The first applicable row of website/docs/common/crate-status-matrix.md:41-52 (#3535).
// The walks sample the thresholds. Lean checks the same contract for all u32 counts.
// Pekko: no counterpart.
module crate_maturity_rules {
  // fraktor-added: roles visible to an application.
  type Layers = OnlyDomain | Partial | Bundled

  // fraktor-added: the four labels in the matrix.
  type Level = Usable | Beta | InProgress | DomainOnly

  // fraktor-added: the evidence for one group.
  type Facts = { layers: Layers, green: int, counted: int, examples: int }

  // fraktor-added: the evidence and the published level.
  type Contract = { facts: Facts, level: Level }

  // fraktor-added: rows 1 and 2 overlap, so Beta excludes every group that qualifies for Usable.
  pure def contractHolds(c: Contract): bool = {
    val f = c.facts
    val runnable = f.layers == Bundled and f.examples > 0
    val ready = f.examples >= 5 and f.counted > 0 and 2 * f.green >= f.counted
    match c.level {
      | Usable => runnable and ready
      | Beta => runnable and not(ready)
      | InProgress => f.layers != OnlyDomain and not(runnable)
      | DomainOnly => f.layers == OnlyDomain
    }
  }
}

module crate_maturity_boundary {
  import crate_maturity_rules.*

  // fraktor-added: a bundle exactly at both thresholds.
  pure val HALF: Facts = { layers: Bundled, green: 1, counted: 2, examples: 5 }

  // fraktor-added: the most recent row.
  type State = { seen: Contract }

  // fraktor-added: replay inputs, including an incorrect promotion without suites.
  type Action = Init(Facts) | Classify(Facts) | MutantPromote(Facts)

  // fraktor-added: the observed row.
  var state: State

  // fraktor-added: the call that produced the row.
  var lastAction: Action

  // fraktor-added: the threshold is inclusive.
  pure val initial: State = { seen: { facts: HALF, level: Usable } }

  // fraktor-added: apply the published rules in order.
  pure def levelOf(f: Facts): Level =
    if (f.layers == Bundled and f.counted > 0 and f.green * 100 >= f.counted * 50 and f.examples >= 5) Usable
    else if (f.layers == Bundled and f.examples >= 1) Beta
    else if (f.layers != OnlyDomain) InProgress
    else DomainOnly

  // fraktor-added: begin at the L3 boundary.
  action init: bool = all { state' = initial, lastAction' = Init(HALF) }

  // fraktor-added: decide another group independently of the previous one.
  action classify(f: Facts): bool = all {
    state' = { seen: { facts: f, level: levelOf(f) } },
    lastAction' = Classify(f),
  }

  // fraktor-added: zero, the two thresholds, odd totals and the largest u32.
  action step: bool = {
    nondet layers = Set(OnlyDomain, Partial, Bundled).oneOf()
    nondet green = Set(0, 1, 2, 2147483647, 2147483648, 4294967295).oneOf()
    nondet counted = Set(0, 1, 2, 3, 4294967295).oneOf()
    nondet examples = Set(0, 1, 4, 5, 4294967295).oneOf()
    classify({ layers: layers, green: green, counted: counted, examples: examples })
  }

  // fraktor-added: dropping the denominator guard turns 0/0 into a passing score.
  action mutantPromote: bool = {
    val empty = { ...HALF, green: 0, counted: 0 }
    all { state' = { seen: { facts: empty, level: Usable } }, lastAction' = MutantPromote(empty) }
  }

  // fraktor-added: every level must satisfy its row of the rubric.
  val invariant: bool = contractHolds(state.seen)

  // fraktor-added: witness each outcome of the classifier.
  run levelsTest = init.expect(invariant)
    .then(classify({ ...HALF, examples: 4 })).expect(state.seen.level == Beta and invariant)
    .then(classify({ ...HALF, examples: 0 })).expect(state.seen.level == InProgress and invariant)
    .then(classify({ ...HALF, layers: Partial })).expect(state.seen.level == InProgress and invariant)
    .then(classify({ ...HALF, layers: OnlyDomain })).expect(state.seen.level == DomainOnly and invariant)
    .then(classify({ ...HALF, counted: 3 })).expect(state.seen.level == Beta and invariant)
    .then(classify({ ...HALF, green: 2, counted: 3 })).expect(state.seen.level == Usable and invariant)

  // fraktor-added: a missing denominator cannot justify L3.
  run mutantPromoteTest = init.then(mutantPromote).expect(not(invariant))
}
