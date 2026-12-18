// SPDX-License-Identifier: Apache-2.0
module coverage_pipeline {
  var fault: str
  var phase: str
  var complete: bool
  var checked: bool
  var published: bool

  action init = {
    nondet scenario = Set("clean", "swap", "child", "missing", "mismatch", "abort", "group", "macro").oneOf()
    all { fault' = scenario, phase' = "discover", complete' = true, checked' = false, published' = false }
  }

  action step = all {
    fault' = fault,
    any {
      all { phase == "discover", phase' = "dense",
            complete' = (fault != "swap" and fault != "child"), checked' = checked, published' = false },
      all { phase == "dense", phase' = "export", complete' = complete, checked' = checked, published' = false },
      all { phase == "export", phase' = "reconcile", complete' = complete,
            checked' = (fault != "mismatch" and fault != "abort"), published' = false },
      all { phase == "reconcile", phase' = "gate", complete' = complete,
            checked' = (checked and fault != "missing" and fault != "group"), published' = false },
      all { phase == "gate" or phase == "done", phase' = "done", complete' = complete,
            checked' = checked, published' = (complete and checked) }
    }
  }

  val integrity = published == (phase == "done" and (fault == "clean" or fault == "macro"))
  val failClosed = published implies (complete and checked)
  val safe = integrity and failClosed
}
