// SPDX-License-Identifier: Apache-2.0
// spec-kind: boundary
// The gate of the advisory Claude review workflow: which pull_request runs may spend an API key.
// A key is reachable only after the gate, so every skip reason is a security boundary.
module claude_review_gate {
  type Request = {
    trigger: str,
    keyPresent: bool,
    sameRepository: bool,
    inScope: bool,
    reviewed: bool,
  }

  pure val DECISIONS = Set("review", "no_key", "fork", "out_of_scope", "reviewed")

  pure def opened(trigger: str): Request =
    { trigger: trigger, keyPresent: true, sameRepository: true, inScope: true, reviewed: false }

  // One row per decision, both triggers, and the rows where an earlier check must win.
  pure val SCENARIOS: List[Request] = [
    opened("opened"),
    opened("ready_for_review"),
    { ...opened("ready_for_review"), reviewed: true },
    { ...opened("opened"), inScope: false },
    { ...opened("opened"), sameRepository: false },
    { ...opened("opened"), keyPresent: false },
    { ...opened("ready_for_review"), keyPresent: false, sameRepository: false },
    { ...opened("opened"), inScope: false, reviewed: true },
    { ...opened("ready_for_review"), sameRepository: false, inScope: false },
  ]

  pure def decide(r: Request): str =
    if (not(r.keyPresent)) "no_key"
    else if (not(r.sameRepository)) "fork"
    else if (not(r.inScope)) "out_of_scope"
    else if (r.reviewed) "reviewed"
    else "review"

  var index: int
  var request: Request
  var decision: str

  action visit(i: int): bool = all {
    index' = i,
    request' = SCENARIOS[i],
    decision' = decide(SCENARIOS[i]),
  }
  action init = visit(0)
  action step = visit((index + 1) % SCENARIOS.length())

  val reviews = decision == "review"
  val key_required = reviews implies request.keyPresent
  val same_repository_only = reviews implies request.sameRepository
  val scoped_once = reviews implies (request.inScope and not(request.reviewed))
  val decisions_closed = DECISIONS.contains(decision)
  val safe = and {
    key_required,
    same_repository_only,
    scoped_once,
    decisions_closed,
  }

  run decisionsTest = init
    .then(all { assert(decision == "review"), visit(2) })
    .then(all { assert(decision == "reviewed"), visit(4) })
    .then(all { assert(decision == "fork"), visit(5) })
    .then(all { assert(decision == "no_key"), visit(6) })
    .then(all { assert(decision == "no_key"), visit(7) })
    .then(all { assert(decision == "out_of_scope"), visit(8) })
    .then(all { assert(decision == "fork"), step })
}
