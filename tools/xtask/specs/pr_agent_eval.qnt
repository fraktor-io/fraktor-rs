// SPDX-License-Identifier: Apache-2.0
// Decision rules of the PR-Agent evaluation harness (#1118), written before the first run.
// Each case is one arm over three runs on `prs` frozen pull requests. Per run it lists whether
// the labelled valid finding recurs, and how many false, low-value, unlabelled and
// pattern-matching (a subset of low-value) findings appear. `a0` holds the baseline's
// non-valid findings per run and `a0Rec` how often A0 raised the valid finding.
module pr_agent_eval {
  type Case = { scenario: str, prs: int, valid: List[int], falses: List[int], low: List[int],
    unlabelled: List[int], patterns: List[int], a0: List[int], a0Rec: int }
  pure val pass = { scenario: "pass", prs: 2, valid: [1, 1, 1], falses: [0, 0, 0], low: [1, 1, 1],
    unlabelled: [0, 0, 0], patterns: [0, 0, 0], a0: [6, 4, 5], a0Rec: 1 }
  pure val cases: List[Case] = [
    pass,
    pass.with("scenario", "unlabelled").with("unlabelled", [0, 1, 0]),
    pass.with("scenario", "no_decided").with("valid", [0, 0, 0]),
    pass.with("scenario", "precision").with("falses", [2, 2, 2]),
    pass.with("scenario", "wilson").with("valid", [1, 0, 0]).with("a0Rec", 0),
    pass.with("scenario", "per_pr").with("low", [3, 3, 3]).with("a0", [20, 20, 20]),
    pass.with("scenario", "pattern").with("patterns", [0, 1, 0]),
    pass.with("scenario", "spread").with("a0", [9, 1, 5]),
    pass.with("scenario", "recurrence").with("valid", [1, 1, 0]).with("a0Rec", 3),
    pass.with("scenario", "no_halving").with("prs", 3).with("low", [2, 2, 2]).with("a0", [3, 3, 3]),
    pass.with("scenario", "unlabelled_noise").with("unlabelled", [4, 4, 4])
  ]
  pure def sum(l: List[int]): int = l.foldl(0, (a, b) => a + b)
  pure def most(l: List[int]): int = l.foldl(l[0], (a, b) => if (a > b) a else b)
  pure def least(l: List[int]): int = l.foldl(l[0], (a, b) => if (a < b) a else b)
  pure def wilsonAbove30(k: int, miss: int): bool = {
    val n = k + miss
    10 * k > 3 * n and (10 * k - 3 * n) * (10 * k - 3 * n) * 10000 > 806736 * n
  }
  // An unlabelled finding counts as non-valid, so it never makes an arm look better.
  pure def nonValid(c: Case): int = sum(c.falses) + sum(c.low) + sum(c.unlabelled)
  pure def verdictOf(c: Case): str =
    if (sum(c.unlabelled) > 0) "rejected:Unlabelled"
    else if (sum(c.valid) + sum(c.falses) == 0) "rejected:NoDecidedFindings"
    else if (sum(c.falses) > sum(c.valid)) "rejected:PrecisionBelowHalf"
    else if (not(wilsonAbove30(sum(c.valid), sum(c.falses)))) "rejected:WilsonLowerBound"
    else if (nonValid(c) > 3 * c.prs) "rejected:NonValidPerPr"
    else if (sum(c.patterns) > 0) "rejected:NonFindingPattern"
    else "blocking"
  pure def adoptedOf(c: Case): bool =
    sum(c.valid) >= c.a0Rec and sum(c.a0) > nonValid(c) + 3 * (most(c.a0) - least(c.a0))
  pure def halvesOf(c: Case): bool = 2 * nonValid(c) <= sum(c.a0)

  var index: int
  var input: Case
  var scenario: str
  var bar: str
  var adopted: bool
  var halves: bool
  action visit(i: int): bool = all {
    index' = i, input' = cases[i], scenario' = cases[i].scenario, bar' = verdictOf(cases[i]),
    adopted' = adoptedOf(cases[i]), halves' = halvesOf(cases[i])
  }
  action init = visit(0)
  action step = visit((index + 1) % cases.length())

  // Blocking output needs every rule at once; the scenario names the one rule it breaks.
  val safe = and {
    (bar == "blocking") == Set("pass", "spread", "recurrence", "no_halving").contains(scenario),
    (scenario == "recurrence") implies not(adopted),
    (scenario == "spread") implies not(adopted),
    (scenario == "no_halving") implies (adopted and not(halves)),
    (scenario == "unlabelled_noise") implies not(adopted or halves),
  }
  // The census of #1117 (5 valid, 73 false of 162) fails the precision rule and the Wilson rule.
  pure val censusRejected = 73 > 5 and not(wilsonAbove30(5, 73))
  // Below the 30% point estimate the lower bound is never above 30%.
  pure val wilsonNeedsEstimate = 0.to(40).forall(k => 0.to(40).forall(m =>
    wilsonAbove30(k, m) implies 10 * k > 3 * (k + m)))
  run censusTest = init.then(all { assert(censusRejected), assert(wilsonNeedsEstimate), step })
  run passTest = init.then(all { assert(bar == "blocking" and adopted and halves), step })
}
