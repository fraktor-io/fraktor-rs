// SPDX-License-Identifier: Apache-2.0
module pr_readiness_reconcile {
  var code: int
  var warning: bool
  var summary: str

  action finish(outcome: str, fatal: bool, repair: bool): bool = all {
    summary' = outcome,
    code' = if (fatal) 1 else 0,
    warning' = (repair and not(fatal)),
  }
  action init = finish("", false, false)
  action readFailed = finish("readFailed", true, false)
  action writeDenied = finish("writeDenied", true, true)
  action deferred = finish("deferred", false, true)
  action rejected = finish("rejected", false, true)
  action awaiting = finish("awaiting", false, true)
  action complete = finish("complete", false, false)

  // A refusal concerns SHA 1. Only a fresh listing of the same PR on a new SHA proves movement.
  action refused(heads: int -> int): bool = {
    val current = heads.keys().exists(n => heads.get(n) == 1)
    val seen = heads.keys().contains(1)
    val result = if (current) "refusedCurrent" else if (seen) "refusedStale" else "refusedMissing"
    finish(result, current or not(seen), true)
  }
  action refusedCurrent = refused(Map(1 -> 1))
  action refusedStale = refused(Map(1 -> 2))
  action refusedMissing = refused(Map())
  action step = any {
    readFailed, writeDenied, deferred, rejected, awaiting, complete, refusedCurrent, refusedStale, refusedMissing,
  }

  val safe = and {
    (code != 0) == summary.in(Set("readFailed", "writeDenied", "refusedCurrent", "refusedMissing")),
    warning == summary.in(Set("deferred", "rejected", "awaiting", "refusedStale")),
  }

  run outcomesTest = init.then(readFailed)
    .then(all { assert(safe and code == 1), writeDenied })
    .then(all { assert(safe and code == 1), deferred })
    .then(all { assert(safe and warning), rejected })
    .then(all { assert(safe and warning), awaiting })
    .then(all { assert(safe and warning), complete })
    .then(all { assert(safe and code == 0), refusedCurrent })
    .then(all { assert(safe and code == 1), refusedStale })
    .then(all { assert(safe and warning and code == 0), refusedMissing })
    .then(all { assert(safe and code == 1), init })
}
