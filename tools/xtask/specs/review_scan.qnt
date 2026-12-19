// SPDX-License-Identifier: Apache-2.0
// spec-kind: boundary
module review_scan {
  // Fixed head and IDs 1..101. Only the resolutions at the two ends change.
  var phase: int
  var openThreads: Set[int]
  var observed: Set[int]
  var arm: bool

  action init = all {
    phase' = 0, openThreads' = Set(101), observed' = Set(), arm' = false
  }
  action pageOne = all {
    phase == 0 or phase == 6, phase' = phase + 1,
    observed' = openThreads.intersect(1.to(100)),
    openThreads' = openThreads, arm' = false
  }
  action reopenFirst = all {
    phase == 1, phase' = 2,
    openThreads' = openThreads.union(Set(1)), observed' = observed, arm' = false
  }
  action resolveLast = all {
    phase == 2, phase' = 3,
    openThreads' = openThreads.exclude(Set(101)), observed' = observed, arm' = false
  }
  action pageTwo = all {
    phase == 3 or phase == 7, phase' = phase + 1,
    observed' = observed.union(openThreads.intersect(Set(101))),
    openThreads' = openThreads, arm' = false
  }
  // The confirming traversal is stable in this trace.
  action confirm = all {
    phase == 4 or phase == 8, phase' = phase + 1,
    arm' = (observed == openThreads and observed == Set()),
    openThreads' = openThreads, observed' = observed
  }
  action recover = all {
    phase == 5, phase' = 6, openThreads' = Set(), observed' = Set(), arm' = false
  }
  action step = any { pageOne, reopenFirst, resolveLast, pageTwo, confirm, recover }
  val safe = and {
    arm implies (phase == 9 and openThreads == Set() and observed == Set()),
    phase == 2 implies openThreads.size() == 2,
    phase == 4 implies (observed == Set() and openThreads == Set(1)),
    phase == 5 implies not(arm),
    phase == 9 implies arm
  }
  run switchTest = init.then(pageOne).then(reopenFirst)
    .then(all { assert(openThreads.size() == 2), resolveLast }).then(pageTwo)
    .then(all { assert(observed == Set() and openThreads == Set(1)), confirm })
    .then(all { assert(not(arm)), recover }).then(pageOne).then(pageTwo)
    .then(confirm).then(all { assert(arm), init })
}
