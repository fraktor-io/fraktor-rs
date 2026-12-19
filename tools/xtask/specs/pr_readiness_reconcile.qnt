// SPDX-License-Identifier: Apache-2.0
// spec-kind: boundary
module pr_readiness_reconcile {
  var code: int
  // Attempts of the scripted HTTP write. Other actions have no scripted HTTP status.
  var attempts: int
  var warning: bool
  var summary: str

  action report(outcome: str, fatal: bool, repair: bool, count: int): bool = all {
    attempts' = count,
    summary' = outcome,
    code' = if (fatal) 1 else 0,
    warning' = (repair and not(fatal)),
  }
  action finish(outcome: str, fatal: bool, repair: bool): bool = report(outcome, fatal, repair, 0)
  action init = finish("", false, false)
  action readFailed = finish("readFailed", true, false)
  action writeDenied = finish("writeDenied", true, true)
  action deferred = finish("deferred", false, true)
  action rejected = finish("rejected", false, true)
  action awaiting = finish("awaiting", false, true)
  action complete = finish("complete", false, false)

  // SHA 1 was the target. A missing PR (0) is not evidence of a move to SHA 2.
  pure def accepted(status: int): bool = status >= 200 and status < 300
  pure def transient(status: int, secondary: bool): bool =
    status.in(Set(429, 502, 503, 504)) or (status == 403 and secondary)
  // The given number of identical responses is followed by a successful POST if we retry.
  action write(responses: Set[int], fresh: Set[int], limits: Set[bool], lengths: Set[int]): bool = {
    nondet status = responses.oneOf()
    nondet oid = fresh.oneOf()
    nondet secondary = limits.oneOf()
    nondet repeats = lengths.oneOf()
    val retry = transient(status, secondary)
    val count = if (not(retry)) 1 else if (repeats < 3) repeats + 1 else 3
    val result = if (oid == 1) "refusedCurrent" else if (oid == 2) "refusedStale" else "refusedMissing"
    if (accepted(status) or (retry and repeats < 3)) report("published", false, false, count)
    else report(result, oid != 2, true, count)
  }
  action step = any {
    readFailed, writeDenied, deferred, rejected, awaiting, complete,
    write(Set(100, 199, 300, 400, 401, 403, 404, 409, 410, 422, 500, 599), Set(0, 1, 2), Set(false), Set(3)),
    write(Set(429, 502, 503, 504), Set(0, 1, 2), Set(false), Set(1, 2, 3)),
    write(Set(403), Set(0, 1, 2), Set(true), Set(1, 2, 3)),
    write(Set(200, 201, 299), Set(1), Set(false), Set(1)),
  }

  val safe = and {
    attempts >= 0 and attempts <= 3,
    (code != 0) == summary.in(Set("readFailed", "writeDenied", "refusedCurrent", "refusedMissing")),
    warning == summary.in(Set("deferred", "rejected", "awaiting", "refusedStale")),
  }

  run outcomesTest = init.then(readFailed)
    .then(all { assert(safe and code == 1), writeDenied })
    .then(all { assert(safe and code == 1), deferred })
    .then(all { assert(safe and warning), rejected })
    .then(all { assert(safe and warning), awaiting })
    .then(all { assert(safe and warning), complete })
    .then(all { assert(safe and code == 0), write(Set(400, 409, 410), Set(1), Set(false), Set(1)) })
    .then(all { assert(safe and code == 1), write(Set(400, 409, 410), Set(2), Set(false), Set(1)) })
    .then(all { assert(safe and warning and code == 0), write(Set(422), Set(0), Set(false), Set(1)) })
    .then(all { assert(safe and code == 1), write(Set(201), Set(1), Set(false), Set(1)) })
    .then(all { assert(safe and code == 0 and attempts == 1), write(Set(429), Set(1), Set(false), Set(2)) })
    .then(all { assert(safe and code == 0 and attempts == 3), write(Set(403), Set(1), Set(true), Set(3)) })
    .then(all { assert(safe and code == 1 and attempts == 3), write(Set(503), Set(2), Set(false), Set(3)) })
    .then(all { assert(safe and warning and attempts == 3), init })
}
