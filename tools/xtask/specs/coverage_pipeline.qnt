// SPDX-License-Identifier: Apache-2.0
// spec-kind: boundary
module coverage_pipeline {
  var fault: str
  var phase: str
  var complete: bool
  var checked: bool
  var published: bool

  action init = {
    nondet scenario = Set(
      "clean", "swap", "child", "missing", "mismatch", "abort", "group",
      "macro", "wrapped", "disagree", "unmapped", "tools", "out_of_scope"
    ).oneOf()
    all { fault' = scenario, phase' = "discover", complete' = true, checked' = false, published' = false }
  }

  action step = all {
    fault' = fault,
    any {
      all { phase == "discover", phase' = "dense",
            complete' = (fault != "swap" and fault != "child"), checked' = checked, published' = false },
      all { phase == "dense", phase' = "export", complete' = complete, checked' = checked, published' = false },
      all { phase == "export", phase' = "reconcile", complete' = complete,
            checked' = (fault != "mismatch" and fault != "abort" and fault != "unmapped"), published' = false },
      all { phase == "reconcile", phase' = "gate", complete' = complete,
            checked' = (checked and fault != "missing" and fault != "group" and fault != "disagree" and fault != "out_of_scope"),
            published' = false },
      all { phase == "gate" or phase == "done", phase' = "done", complete' = complete,
            checked' = checked, published' = (complete and checked) }
    }
  }

  val integrity = published == (phase == "done" and (fault == "clean" or fault == "macro" or fault == "wrapped" or fault == "tools"))
  val failClosed = published implies (complete and checked)
  val safe = integrity and failClosed

  // "wrapped": an instance count wrapped below zero hides a real hit in the file view.
  // "disagree": the views disagree on a line with no wrapped count.
  // "unmapped": an in-scope object has no coverage mappings, so its export fails.
  // "tools": a measured workspace member under tools/<crate>/src/... reconciles and publishes.
  // "out_of_scope": a source path outside measured package src/ roots fails closed in reconciliation.
  action replay(scenario) = all {
    fault' = scenario, phase' = "discover", complete' = true, checked' = false, published' = false
  }

  run wrappedCountPublishesTest = replay("wrapped").then(5.reps(_ => step)).expect(safe and published)
  run unwrappedDisagreementFailsClosedTest = replay("disagree").then(5.reps(_ => step)).expect(safe and not(published))
  run unmappedObjectFailsClosedTest = replay("unmapped").then(5.reps(_ => step)).expect(safe and not(published))
  run toolsMemberPublishesTest = replay("tools").then(5.reps(_ => step)).expect(safe and published)
  run outOfScopeSourceFailsClosedTest = replay("out_of_scope").then(5.reps(_ => step)).expect(safe and not(published))
}
