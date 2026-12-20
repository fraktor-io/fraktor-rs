// SPDX-License-Identifier: Apache-2.0
// spec-kind: boundary
module fast_gate_execution {
  pure val cases = [
    {name:"regular", paused:false, failed:false},
    {name:"parallel-failure", paused:false, failed:true},
    {name:"docs-failure", paused:false, failed:true},
    {name:"paused-ci", paused:true, failed:false},
    {name:"docs", paused:false, failed:false},
  ]
  var index: int
  var scenario: str
  var started: bool
  var accepted: bool
  action visit(i: int): bool = all {
    index' = i, scenario' = cases[i].name,
    started' = not(cases[i].paused),
    accepted' = not(cases[i].paused or cases[i].failed)
  }
  action init = { nondet i = cases.indices().oneOf() visit(i) }
  action start = visit(0)
  action step = visit((index+1) % cases.length())
  val safe = started == (scenario != "paused-ci") and accepted == Set("regular","docs").contains(scenario)
  run gateExecutionTest = start.then(all {assert(accepted and started),step})
    .then(all {assert(not(accepted) and started),step})
    .then(all {assert(not(accepted) and started),step})
    .then(all {assert(not(accepted) and not(started)),step})
    .then(all {assert(accepted and started),step})
}
