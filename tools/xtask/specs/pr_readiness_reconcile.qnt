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

  // SHA 1 was the target. A missing PR (0) is not evidence of a move to SHA 2.
  pure def accepted(status: int): bool = status >= 200 and status < 300
  action write(responses: Set[int], fresh: Set[int]): bool = {
    nondet status = responses.oneOf()
    nondet oid = fresh.oneOf()
    val result = if (oid == 1) "refusedCurrent" else if (oid == 2) "refusedStale" else "refusedMissing"
    if (accepted(status)) finish("published", false, false)
    else finish(result, oid != 2, true)
  }
  action step = any {
    readFailed, writeDenied, deferred, rejected, awaiting, complete,
    write(Set(100, 199, 300, 400, 401, 403, 404, 409, 410, 422, 429, 500, 503, 599), Set(0, 1, 2)),
    write(Set(200, 201, 299), Set(1)),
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
    .then(all { assert(safe and code == 0), write(Set(400, 409, 410), Set(1)) })
    .then(all { assert(safe and code == 1), write(Set(400, 409, 410), Set(2)) })
    .then(all { assert(safe and warning and code == 0), write(Set(422), Set(0)) })
    .then(all { assert(safe and code == 1), write(Set(201), Set(1)) })
    .then(all { assert(safe and code == 0 and not(warning)), init })
}
