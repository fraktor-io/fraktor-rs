// SPDX-License-Identifier: Apache-2.0
module pr_readiness_reconcile {
  var code: int
  var warning: bool
  var summary: str

  pure val failures = Set("readFailed", "writeDenied")
  pure val repairs = Set("deferred", "rejected", "awaiting")
  action finish(outcome: str): bool = all {
    summary' = outcome,
    code' = if (failures.contains(outcome)) 1 else 0,
    warning' = repairs.contains(outcome),
  }
  action init = finish("")
  action readFailed = finish("readFailed")
  action writeDenied = finish("writeDenied")
  action deferred = finish("deferred")
  action rejected = finish("rejected")
  action awaiting = finish("awaiting")
  action complete = finish("complete")
  action step = any { readFailed, writeDenied, deferred, rejected, awaiting, complete }

  val safe = and {
    (code != 0) == summary.in(failures),
    summary.in(repairs) implies (warning and code == 0),
    summary == "complete" implies not(warning),
  }

  run outcomesTest = init.then(readFailed)
    .then(all { assert(safe and code == 1), writeDenied })
    .then(all { assert(safe and code == 1), deferred })
    .then(all { assert(safe and warning), rejected })
    .then(all { assert(safe and warning), awaiting })
    .then(all { assert(safe and warning), complete })
    .then(all { assert(safe and code == 0), init })
}
