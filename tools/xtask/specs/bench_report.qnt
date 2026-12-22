// SPDX-License-Identifier: Apache-2.0
// spec-kind: boundary
// Whether `xtask bench-report` shows a benchmark run as a results table (#2253). It has no Apache
// Pekko counterpart: it covers this repository's benchmark workflow only. The model follows two of
// the expected cases, the first and the last cell of the table; every other case is usable.
module bench_report {
  // `kind` is "missing", "malformed" or "measured". Times are picoseconds per batch.
  type Reading = { kind: str, batch: int, lower: int, median: int, upper: int }

  pure def judge(r: Reading): str =
    if (r.kind != "measured") r.kind
    else if (r.batch == 0) "empty-batch"
    else if (r.lower == 0) "zero-time"
    else if (r.median < r.lower or r.upper < r.median) "median-outside-interval"
    else "usable"

  pure def verdict(succeeded: bool, unexpected: bool, readings: List[Reading]): str =
    if (not(succeeded)) "run-failed"
    else if (unexpected) "unexpected-case"
    else if (readings.length() == 0 or readings.indices().exists(i => judge(readings[i]) != "usable")) "incomplete"
    else "table"

  pure val good: Reading = { kind: "measured", batch: 1000, lower: 1000000, median: 2000000, upper: 3000000 }
  pure val point: Reading = { ...good, lower: 2000000, upper: 2000000 }
  pure val missing: Reading = { kind: "missing", batch: 0, lower: 0, median: 0, upper: 0 }
  pure val malformed: Reading = { ...missing, kind: "malformed" }

  var actionName: str
  var succeeded: bool
  var unexpected: bool
  var first: Reading
  var last: Reading
  var firstVerdict: str
  var lastVerdict: str
  var result: str
  var tableShown: bool

  action publish(name: str, ok: bool, extra: bool, a: Reading, b: Reading): bool = all {
    actionName' = name,
    succeeded' = ok,
    unexpected' = extra,
    first' = a,
    last' = b,
    firstVerdict' = judge(a),
    lastVerdict' = judge(b),
    result' = verdict(ok, extra, [a, b]),
    tableShown' = (verdict(ok, extra, [a, b]) == "table"),
  }

  action init = publish("init", true, false, good, good)
  // The command failed after it had written every case.
  action failedLate = all { actionName == "init", publish("failedLate", false, false, good, good) }
  action failedEarly = all { actionName == "failedLate", publish("failedEarly", false, false, good, missing) }
  action unknownCase = all { actionName == "failedEarly", publish("unknownCase", true, true, good, good) }
  action firstMissing = all { actionName == "unknownCase", publish("firstMissing", true, false, missing, good) }
  action lastMissing = all { actionName == "firstMissing", publish("lastMissing", true, false, good, missing) }
  action lastMalformed = all { actionName == "lastMissing", publish("lastMalformed", true, false, good, malformed) }
  action emptyBatch = all {
    actionName == "lastMalformed",
    publish("emptyBatch", true, false, { ...good, batch: 0 }, good),
  }
  action zeroTime = all { actionName == "emptyBatch", publish("zeroTime", true, false, { ...good, lower: 0 }, good) }
  action medianBelow = all {
    actionName == "zeroTime",
    publish("medianBelow", true, false, good, { ...good, median: 999000 }),
  }
  action medianAbove = all {
    actionName == "medianBelow",
    publish("medianAbove", true, false, good, { ...good, median: 3001000 }),
  }
  action pointInterval = all {
    actionName == "medianAbove" or actionName == "pointInterval",
    publish("pointInterval", true, false, point, good),
  }

  action step = any {
    failedLate, failedEarly, unknownCase, firstMissing, lastMissing, lastMalformed,
    emptyBatch, zeroTime, medianBelow, medianAbove, pointInterval,
  }

  pure def fillsCell(r: Reading): bool = and {
    r.kind == "measured",
    r.batch > 0,
    r.lower > 0,
    r.lower <= r.median,
    r.median <= r.upper,
  }

  // A table is shown exactly when the command succeeded and every cell can be filled.
  val completeOnly = tableShown == and { succeeded, not(unexpected), fillsCell(first), fillsCell(last) }
  // Without a table the result names a reason.
  val reasonGiven = tableShown == (result == "table")
  val caseVerdicts = and {
    (firstVerdict == "usable") == fillsCell(first),
    (lastVerdict == "usable") == fillsCell(last),
  }
  val safe = and { completeOnly, reasonGiven, caseVerdicts }

  run everyReportTest = init.expect(safe and tableShown)
    .then(failedLate).expect(safe and result == "run-failed")
    .then(failedEarly).expect(safe and result == "run-failed")
    .then(unknownCase).expect(safe and result == "unexpected-case")
    .then(firstMissing).expect(safe and result == "incomplete" and firstVerdict == "missing")
    .then(lastMissing).expect(safe and result == "incomplete" and lastVerdict == "missing")
    .then(lastMalformed).expect(safe and result == "incomplete" and lastVerdict == "malformed")
    .then(emptyBatch).expect(safe and result == "incomplete" and firstVerdict == "empty-batch")
    .then(zeroTime).expect(safe and result == "incomplete" and firstVerdict == "zero-time")
    .then(medianBelow).expect(safe and result == "incomplete" and lastVerdict == "median-outside-interval")
    .then(medianAbove).expect(safe and result == "incomplete" and lastVerdict == "median-outside-interval")
    .then(pointInterval).expect(safe and tableShown)
}
