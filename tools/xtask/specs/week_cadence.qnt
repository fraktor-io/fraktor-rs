// SPDX-License-Identifier: Apache-2.0
// spec-kind: boundary
// Independent weekly timeline model for scheduled heavy CI cron cadence (#2189).
// Represents each cron case by its representative sorted weekly minute offsets (in 0..10079,
// where day * 1440 + hour * 60 + minute) and decides acceptance or rejection from cyclic neighbor
// distances around the 7-day week (including Sat -> Sun wrap-around).
module week_cadence {
  pure val MINUTES_PER_DAY = 1440
  pure val MINUTES_PER_WEEK = 7 * MINUTES_PER_DAY
  pure val MIN_INTERVAL = 180

  type Case = {
    name: str,
    crons: List[str],
    parseOk: bool,
    // Sorted weekly minute offsets (0..10079); cross-cron duplicates appear as adjacent equal
    // offsets.
    times: List[int],
    // True when any day has > 8 total firings across all crons.
    overflow: bool,
  }

  pure def caseAt(i: int): Case =
    // 0: Current ci.yml crons (every 3h at :17 across all 7 days; Sun 00:17, 03:17, 06:17, Sat 21:17)
    if (i == 0) {
      name: "ci-current",
      crons: ["17 0,6,9,12,15,18,21 * * *", "17 3 * * *"],
      parseOk: true,
      times: [17, 197, 377, 1440 + 17, 6 * 1440 + 21 * 60 + 17],
      overflow: false,
    }
    // 1: Current lean-verify.yml cron (every 3h at :57 across all 7 days)
    else if (i == 1) {
      name: "lean-current",
      crons: ["57 */3 * * *"],
      parseOk: true,
      times: [57, 237, 417, 1440 + 57, 6 * 1440 + 21 * 60 + 57],
      overflow: false,
    }
    // 2: Current quint-verify.yml crons (every 3h at :37, Sat 18:37 weekly Full)
    else if (i == 2) {
      name: "quint-current",
      crons: ["37 18 * * 6", "37 */3 * * 0-5", "37 0,3,6,9,12,15,21 * * 6"],
      parseOk: true,
      times: [37, 217, 6 * 1440 + 15 * 60 + 37, 6 * 1440 + 18 * 60 + 37, 6 * 1440 + 21 * 60 + 37],
      overflow: false,
    }
    // 3: Hourly cron (>8 firings/day)
    else if (i == 3) {
      name: "hourly",
      crons: ["17 * * * *"],
      parseOk: true,
      times: [17, 77, 137, 197, 257, 317, 377, 437, 497],
      overflow: true,
    }
    // 4: Overlapping distinct crons (<=8/day) -> duplicate at 03:17
    else if (i == 4) {
      name: "cross-cron-dup",
      crons: ["17 0,3,9,15,21 * * *", "17 3 * * *"],
      parseOk: true,
      times: [17, 197, 197, 557, 917, 1277],
      overflow: false,
    }
    // 5: Same-day 179 minutes -> too_frequent
    else if (i == 5) {
      name: "same-day-179",
      crons: ["0 0 * * 1", "59 2 * * 1"],
      parseOk: true,
      times: [1440, 1440 + 179],
      overflow: false,
    }
    // 6: Same-day 180 minutes -> accepted
    else if (i == 6) {
      name: "same-day-180",
      crons: ["0 0 * * 1", "0 3 * * 1"],
      parseOk: true,
      times: [1440, 1440 + 180],
      overflow: false,
    }
    // 7: Cross-day Mon->Tue 179 minutes -> wrap_too_close
    else if (i == 7) {
      name: "cross-day-179",
      crons: ["0 22 * * 1", "59 0 * * 2"],
      parseOk: true,
      times: [1440 + 22 * 60, 2 * 1440 + 59],
      overflow: false,
    }
    // 8: Cross-day Mon->Tue 180 minutes -> accepted
    else if (i == 8) {
      name: "cross-day-180",
      crons: ["0 22 * * 1", "0 1 * * 2"],
      parseOk: true,
      times: [1440 + 22 * 60, 2 * 1440 + 60],
      overflow: false,
    }
    // 9: Sat->Sun wrap-around 179 minutes -> wrap_too_close
    else if (i == 9) {
      name: "sat-sun-179",
      crons: ["0 22 * * 6", "59 0 * * 0"],
      parseOk: true,
      times: [59, 6 * 1440 + 22 * 60],
      overflow: false,
    }
    // 10: Sat->Sun wrap-around 180 minutes -> accepted
    else if (i == 10) {
      name: "sat-sun-180",
      crons: ["0 22 * * 6", "0 1 * * 0"],
      parseOk: true,
      times: [60, 6 * 1440 + 22 * 60],
      overflow: false,
    }
    // 11: Empty week -> empty
    else if (i == 11) {
      name: "empty-week",
      crons: [],
      parseOk: true,
      times: [],
      overflow: false,
    }
    // 12: Day-of-month specified -> unparseable
    else if (i == 12) {
      name: "dom-specified",
      crons: ["17 3 1 * *"],
      parseOk: false,
      times: [],
      overflow: false,
    }
    // 13: Month specified -> unparseable
    else if (i == 13) {
      name: "month-specified",
      crons: ["17 3 * 1 *"],
      parseOk: false,
      times: [],
      overflow: false,
    }
    // 14: Weekday 0 and 7 inside one cron (collapses to Sunday) -> accepted
    else if (i == 14) {
      name: "dow-0-and-7-single",
      crons: ["0 12 * * 0,7"],
      parseOk: true,
      times: [12 * 60],
      overflow: false,
    }
    // 15: Weekday 0 and 7 across separate crons -> duplicate
    else if (i == 15) {
      name: "dow-0-and-7-separate",
      crons: ["0 12 * * 0", "0 12 * * 7"],
      parseOk: true,
      times: [12 * 60, 12 * 60],
      overflow: false,
    }
    // 16: Minute-sensitive gap (00:59 and 03:00 -> 121m < 180m; dropping minutes would see 180m)
    else {
      name: "minute-sensitive-121",
      crons: ["59 0 * * 1", "0 3 * * 1"],
      parseOk: true,
      times: [1440 + 59, 1440 + 3 * 60],
      overflow: false,
    }

  pure val caseCount = 17

  pure def sameDay(a: int, b: int): bool =
    (a / MINUTES_PER_DAY) == (b / MINUTES_PER_DAY)

  pure def hasDuplicate(ts: List[int]): bool =
    ts.indices().exists(i => i + 1 < ts.length() and ts[i] == ts[i + 1])

  pure def hasSameDayClose(ts: List[int]): bool =
    ts.indices().exists(i =>
      i + 1 < ts.length()
        and sameDay(ts[i], ts[i + 1])
        and (ts[i + 1] - ts[i] < MIN_INTERVAL)
    )

  pure def hasCrossDayClose(ts: List[int]): bool =
    if (ts.length() < 2) false
    else or {
      ts.indices().exists(i =>
        i + 1 < ts.length()
          and not(sameDay(ts[i], ts[i + 1]))
          and (ts[i + 1] - ts[i] < MIN_INTERVAL)
      ),
      (ts[0] + MINUTES_PER_WEEK) - ts[ts.length() - 1] < MIN_INTERVAL,
    }

  pure def verdict(c: Case): str =
    if (not(c.parseOk)) "unparseable"
    else if (c.overflow) "too_frequent"
    else if (hasDuplicate(c.times)) "duplicate"
    else if (hasSameDayClose(c.times)) "too_frequent"
    else if (c.times.length() == 0) "empty"
    else if (hasCrossDayClose(c.times)) "wrap_too_close"
    else "accepted"

  var index: int
  var caseName: str
  var crons: List[str]
  var result: str

  action visit(i: int): bool = {
    val c = caseAt(i)
    all {
      index' = i,
      caseName' = c.name,
      crons' = c.crons,
      result' = verdict(c),
    }
  }

  action init = visit(0)
  action step = visit((index + 1) % caseCount)

  // Safety invariant: every accepted week is parseable, non-empty, strictly ascending,
  // and keeps >= 180 minutes between every cyclic neighbor (including Sat -> Sun wrap-around).
  val safe = {
    val c = caseAt(index)
    val ts = c.times
    result == "accepted" implies and {
      c.parseOk,
      not(c.overflow),
      ts.length() > 0,
      ts.indices().forall(i =>
        (i + 1 < ts.length()) implies (ts[i + 1] - ts[i] >= MIN_INTERVAL)
      ),
      (ts.length() >= 2) implies ((ts[0] + MINUTES_PER_WEEK) - ts[ts.length() - 1] >= MIN_INTERVAL),
    }
  }

  run verdictsTest = init
    .then(all { assert(result == "accepted"), step })
    .then(all { assert(result == "accepted"), step })
    .then(all { assert(result == "accepted"), step })
    .then(all { assert(result == "too_frequent"), step })
    .then(all { assert(result == "duplicate"), step })
    .then(all { assert(result == "too_frequent"), step })
    .then(all { assert(result == "accepted"), step })
    .then(all { assert(result == "wrap_too_close"), step })
    .then(all { assert(result == "accepted"), step })
    .then(all { assert(result == "wrap_too_close"), step })
    .then(all { assert(result == "accepted"), step })
    .then(all { assert(result == "empty"), step })
    .then(all { assert(result == "unparseable"), step })
    .then(all { assert(result == "unparseable"), step })
    .then(all { assert(result == "accepted"), step })
    .then(all { assert(result == "duplicate"), step })
    .then(all { assert(result == "too_frequent"), step })
}
