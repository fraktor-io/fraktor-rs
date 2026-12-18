// SPDX-License-Identifier: Apache-2.0
// spec-kind: boundary
// The Lean proofs job's Lean thread count (#1336).
module lean_layer1 {
  // `cpu.max`: `unlimited` is `max <period>`, otherwise `quota` microseconds per `period`.
  type Quota = { unlimited: bool, quota: int, period: int }

  // 0 stands for "leave LEAN_NUM_THREADS unset".
  pure def threads(q: Quota): int =
    if (q.unlimited or q.period == 0) 0
    else if (q.quota / q.period == 0) 1
    else q.quota / q.period

  pure def quota(unlimited: bool, q: int, period: int): Quota = { unlimited: unlimited, quota: q, period: period }

  pure val cases = [
    quota(false, 350000, 100000),
    quota(true, 0, 100000),
    quota(false, 50000, 100000),
    quota(false, 400000, 100000),
    quota(false, 100000, 100000),
    quota(false, 350000, 0),
  ]

  var index: int
  var current: Quota
  var leanThreads: int

  action visit(i: int): bool = all {
    index' = i,
    current' = cases[i],
    leanThreads' = threads(cases[i]),
  }
  action init = visit(0)
  action step = visit((index + 1) % cases.length())

  // The rule, stated without the decision order of `threads`.
  val threadsWithinQuota = and {
    (current.unlimited or current.period == 0) iff leanThreads == 0,
    leanThreads > 0 implies and {
      leanThreads >= 1,
      leanThreads == 1 or leanThreads * current.period <= current.quota,
      (leanThreads + 1) * current.period > current.quota,
    },
  }
  val covered = Set(0, 1, 3, 4).forall(n => cases.indices().exists(i => threads(cases[i]) == n))
  val safe = and { covered, threadsWithinQuota }

  run threadsTest = init
    .then(all { assert(leanThreads == 3), step })
    .then(all { assert(leanThreads == 0), step })
    .then(all { assert(leanThreads == 1), step })
    .then(all { assert(leanThreads == 4), step })
    .then(all { assert(leanThreads == 1), step })
    .then(all { assert(leanThreads == 0), step })
}
