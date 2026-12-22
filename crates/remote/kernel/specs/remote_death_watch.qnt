// SPDX-License-Identifier: Apache-2.0
// spec-kind: interface
module remote_death_watch {
  // Two local observers share A. Only B replies, then changes its system UID.
  var op: str
  var a: int
  var b: int
  var fired: bool
  var effects: List[str]
  var events: List[str]

  action record(name: str, left: int, right: int, timer: bool, commands: List[str], notices: List[str]): bool = all {
    op' = name, a' = left, b' = right, fired' = timer, effects' = commands, events' = notices
  }
  action init = record("init", 0, 0, false, [], [])
  action watchA = all { op == "init", record("watchA", a + 1, b, false, ["watchA"], []) }
  action shareA = all { op == "watchA", record("shareA", a + 1, b, false, [], []) }
  action watchB = all { op == "shareA", record("watchB", a, b + 1, false, ["watchB"], []) }
  action tick = all {
    op == "watchB",
    record("tick", a, b, false, ["scheduleA", "probeA", "scheduleB", "probeB"], [])
  }
  action firstA = all { op == "tick", record("firstA", a, b, true, [], []) }
  action repeatA = all { op == "firstA", record("repeatA", a, b, false, [], []) }
  action reply7 = all { op == "repeatA", record("reply7", a, b, false, ["rewatchB"], []) }
  action reply9 = all { op == "reply7", record("reply9", a, b, false, ["rewatchB"], []) }
  action lateB = all { op == "reply9", record("lateB", a, b, false, [], []) }
  action monitored = all { op == "lateB", record("monitored", a, b, false, ["probeA", "probeB"], []) }
  action healthy = all { op == "monitored", record("healthy", a, b, false, [], []) }
  action expire = all {
    op == "healthy",
    record("expire", 0, 0, false,
      ["unknownA", "publishA", "quarantine9", "publishB"],
      ["detectA", "ignoreA", "terminateA1", "terminateA2", "detectB", "quarantine9", "terminateB"])
  }
  action reapAgain = all { op == "expire", record("reapAgain", a, b, false, [], []) }
  action identifyA = all { op == "watchB", record("identifyA", a, b, false, [], []) }
  action identifyB = all { op == "identifyA", record("identifyB", a, b, false, [], []) }
  action unknownA = all {
    op == "identifyB",
    record("unknownA", 0, b, false, [], ["terminateA1", "terminateA2", "absentA"])
  }
  action retryA = all { op == "unknownA", record("retryA", a, b, false, [], []) }
  action unknownB = all {
    op == "retryA", record("unknownB", a, 0, false, [], ["terminateB", "absentB"])
  }
  action step = any {
    watchA, shareA, watchB, tick, firstA, repeatA, reply7, reply9, lateB, monitored, healthy,
    expire, reapAgain, identifyA, identifyB, unknownA, retryA, unknownB,
    all { or { op == "unknownB", op == "reapAgain" }, init }
  }

  val firstOnly = fired == (op == "firstA")
  val latestUid = if (op == "expire") (events.nth(5) == "quarantine9" and effects.nth(2) == "quarantine9") else true
  val onceOnly = (op == "retryA" or op == "reapAgain") implies (events == [] and effects == [])
  val invariant = firstOnly and latestUid and onceOnly

  run detectorTest = init.then(watchA).then(shareA).then(watchB).then(tick).then(firstA)
    .then(repeatA).then(reply7).then(reply9).then(lateB).then(monitored).then(healthy).then(expire).then(reapAgain)
  run resolutionTest = init.then(watchA).then(shareA).then(watchB).then(identifyA).then(identifyB)
    .then(unknownA).then(retryA).then(unknownB)
}
