// SPDX-License-Identifier: Apache-2.0
// spec-kind: boundary
module review_gate {
  var phase: int
  var review: str
  var arm: bool

  action sample(i: int, seconds: int, started: bool, pending: bool, green: bool): bool = {
    val wait = pending or (not(started) and seconds < 900)
    all {
      phase' = i,
      review' = (if (not(wait)) "ready" else if (seconds >= 3600) "override" else "wait"),
      arm' = (green and (not(wait) or seconds >= 3600))
    }
  }
  action init = sample(0, 899, false, false, true)
  action grace = all { phase == 0, sample(1, 900, false, false, true) }
  action reviewing = all { phase == 1, sample(2, 3599, true, true, true) }
  action cap = all { phase == 2, sample(3, 3600, true, true, true) }
  action queued = all { phase == 3, sample(4, 3601, true, false, false) }
  action rerun = all { phase == 4, sample(5, 3602, true, false, true) }
  action step = any { grace, reviewing, cap, queued, rerun }
  val safe = and {
    arm == Set(1, 3, 5).contains(phase),
    (review == "wait") == Set(0, 2).contains(phase),
    (review == "override") == (phase == 3)
  }
  run boundaryTest = init
    .then(all { assert(safe), grace })
    .then(all { assert(safe), reviewing })
    .then(all { assert(safe), cap })
    .then(all { assert(safe), queued })
    .then(all { assert(safe), rerun })
    .then(all { assert(safe), init })
}
