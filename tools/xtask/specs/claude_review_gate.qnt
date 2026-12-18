// SPDX-License-Identifier: Apache-2.0
// The gate of the advisory Claude review workflow: which runs may spend the API key.
// Its secret is reachable only after the gate, so every skip reason is a security boundary.
module claude_review_gate {
  type Request = {
    trigger: str,
    association: str,
    keyPresent: bool,
    onPullRequest: bool,
    mentioned: bool,
    sameRepository: bool,
    inScope: bool,
    reviewed: bool,
  }

  pure val WRITERS = Set("OWNER", "MEMBER", "COLLABORATOR")
  pure val DECISIONS = Set("review", "no_key", "not_pull_request", "not_requested", "unauthorized", "fork",
    "out_of_scope", "reviewed")

  pure def opened(trigger: str): Request = {
    trigger: trigger, association: "NONE", keyPresent: true, onPullRequest: true, mentioned: false,
    sameRepository: true, inScope: true, reviewed: false,
  }
  pure def asked(association: str): Request = {
    ...opened("comment"), association: association, mentioned: true, inScope: false, reviewed: true,
  }

  // One row per decision, both automatic triggers, and the rows where a later check would differ.
  pure val SCENARIOS: List[Request] = [
    opened("opened"),
    opened("ready_for_review"),
    { ...opened("ready_for_review"), reviewed: true },
    { ...opened("opened"), inScope: false },
    { ...opened("opened"), sameRepository: false },
    { ...opened("opened"), keyPresent: false },
    asked("OWNER"),
    asked("COLLABORATOR"),
    { ...asked("MEMBER"), sameRepository: false },
    asked("CONTRIBUTOR"),
    { ...asked("OWNER"), mentioned: false },
    { ...asked("OWNER"), onPullRequest: false },
    { ...asked("OWNER"), keyPresent: false },
  ]

  pure def decide(r: Request): str =
    if (not(r.keyPresent)) "no_key"
    else if (not(r.onPullRequest)) "not_pull_request"
    else if (r.trigger == "comment") {
      if (not(r.mentioned)) "not_requested"
      else if (not(WRITERS.contains(r.association))) "unauthorized"
      else if (not(r.sameRepository)) "fork"
      else "review"
    }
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
  val same_repository_only = reviews implies (request.onPullRequest and request.sameRepository)
  val comment_needs_writer = (reviews and request.trigger == "comment")
    implies (request.mentioned and WRITERS.contains(request.association))
  val automatic_needs_scope_once = (reviews and request.trigger != "comment")
    implies (request.inScope and not(request.reviewed))
  val decisions_closed = DECISIONS.contains(decision)
  val safe = and {
    key_required,
    same_repository_only,
    comment_needs_writer,
    automatic_needs_scope_once,
    decisions_closed,
  }

  run decisionsTest = init
    .then(all { assert(decision == "review"), visit(2) })
    .then(all { assert(decision == "reviewed"), visit(4) })
    .then(all { assert(decision == "fork"), visit(5) })
    .then(all { assert(decision == "no_key"), visit(8) })
    .then(all { assert(decision == "fork"), visit(9) })
    .then(all { assert(decision == "unauthorized"), visit(6) })
    .then(all { assert(decision == "review"), step })
}
