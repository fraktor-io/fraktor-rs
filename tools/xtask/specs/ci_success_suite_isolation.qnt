// SPDX-License-Identifier: Apache-2.0
// spec-kind: boundary
// One action is one CI Success sweep across two unrelated open PRs (#1818).
// An unreadable or over-limit suite on PR #1 leaves PR #2's verdict unchanged,
// and suites or check runs past the 100-item GraphQL page limit are paged cleanly.
module ci_success_suite_isolation {
  var phase: int
  var pr1: str
  var pr2: str

  action init = all {
    phase' = 0, pr1' = "unpublished", pr2' = "unpublished"
  }

  action sweep(at: int, first: str, second: str): bool = all {
    phase == at,
    phase' = at + 1,
    pr1' = first,
    pr2' = second,
  }

  action bothGreen = sweep(0, "success", "success")
  action pr1OverLimitCheckRuns = sweep(1, "pending", "success")
  action pr1PagedCheckRuns = sweep(2, "success", "success")
  action pr1PagedSuites = sweep(3, "success", "success")
  action pr1UnreadableSuites = sweep(4, "pending", "success")

  action step = any {
    bothGreen, pr1OverLimitCheckRuns, pr1PagedCheckRuns, pr1PagedSuites, pr1UnreadableSuites
  }

  val safe = all {
    phase > 0 implies pr2 == "success",
    phase.in(Set(1, 3, 4)) implies pr1 == "success",
    phase.in(Set(2, 5)) implies pr1 == "pending",
  }

  run isolationTest = init
    .then(bothGreen)
    .then(all { assert(safe and phase == 1), pr1OverLimitCheckRuns })
    .then(all { assert(safe and phase == 2), pr1PagedCheckRuns })
    .then(all { assert(safe and phase == 3), pr1PagedSuites })
    .then(all { assert(safe and phase == 4), pr1UnreadableSuites })
    .then(all { assert(safe and phase == 5), init })
}
