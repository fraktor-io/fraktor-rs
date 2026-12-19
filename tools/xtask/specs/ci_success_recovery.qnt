// SPDX-License-Identifier: Apache-2.0
// spec-kind: boundary
// One action is one CI Success sweep of two PRs on the same SHA. A review blocker clears
// while CI is pending. The pending write lands but its response and its echo are missing.
module ci_success_recovery {
  var phase: int
  var accepted: List[str]
  var lost: bool
  var overtakable: bool
  var warning: bool

  action init = all {
    phase' = 0, accepted' = [], lost' = false, overtakable' = false, warning' = false
  }

  pure def correction(clear: List[bool]): str =
    if (clear.foldl(true, (both, row) => both and row)) "pending" else "failure"

  action sweep(at: int, clear: List[bool]): bool = all {
    phase == at,
    phase' = at + 1,
    accepted' = ["failure", "pending", correction(clear)],
    lost' = true,
    overtakable' = true,
    warning' = true,
  }

  action clearReread = sweep(0, [true, true])
  action mixedReread = sweep(1, [true, false])
  action step = any { clearReread, mixedReread }

  val safe = all {
    phase > 0 implies (lost and overtakable and warning),
    phase == 1 implies accepted == ["failure", "pending", "pending"],
    phase == 2 implies accepted == ["failure", "pending", "failure"],
  }

  run recoveryTest = init.then(clearReread)
    .then(all { assert(safe and phase == 1), mixedReread })
    .then(all { assert(safe and phase == 2), init })
}
