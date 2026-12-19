// SPDX-License-Identifier: Apache-2.0
// spec-kind: interface
module remote_death_watch_replies {
  // One watchee per peer. A counts observers. B is idle (0), watched (1), or monitored (2).
  var a: int
  var b: int
  var uid: int
  var pendingA: bool
  var pendingB: bool
  var output: List[str]

  action record(x: int, y: int, id: int, pa: bool, pb: bool, events: List[str]): bool = all {
    a' = x, b' = y, uid' = id, pendingA' = pa, pendingB' = pb, output' = events
  }
  action init = record(0, 0, 0, false, false, [])
  action emit(events: List[str]): bool = record(a, b, uid, pendingA, pendingB, events)
  action watchA = all { a == 0, record(1, b, 0, pendingA, pendingB, ["watchA"]) }
  action secondObserver = all { a == 1, record(2, b, uid, pendingA, pendingB, []) }
  action watchB = all { b == 0, record(a, 1, uid, pendingA, pendingB, ["watchB"]) }
  action identifyA = all { not(pendingA), record(a, b, uid, true, pendingB, []) }
  action identifyB = all { not(pendingB), record(a, b, uid, pendingA, true, []) }
  action wrongCorrelation = emit([])
  action replyA = record(a, b, uid, false, pendingB, if (pendingA) ["foundA"] else [])
  action replyB = record(a, b, uid, pendingA, false, if (pendingB) ["missingB"] else [])

  action heartbeat(id: int): bool = all {
    a > 0,
    record(a, b, id, pendingA, pendingB, if (id != uid) ["rewatchA"] else [])
  }
  action terminateA = all {
    a != 1,
    record(0, b, 0, pendingA, pendingB, if (a == 2) ["confirmed1", "confirmed2"] else [])
  }
  action terminateB = record(a, 0, uid, pendingA, pendingB, if (b > 0) ["unconfirmedB"] else [])

  // The timer fires only for B. A supplies its UID through a real response.
  action tick = all { a == 2, b == 1, uid == 0, emit(["scheduleA", "beatA", "scheduleB", "beatB"]) }
  action firstB = all { b == 1, record(a, 2, uid, pendingA, pendingB, ["startedB"]) }
  action expire = all {
    a == 2, b == 2, uid != 0,
    record(0, 0, 0, pendingA, pendingB, [
      "downA", if (uid == 22) "quarantine22" else "quarantine11", "lost1", "lost2",
      "downB", "unknownB", "lostB"
    ])
  }
  action reapAgain = all { a == 0, b == 0, emit([]) }

  val invariant = all {
    a >= 0, a <= 2, b >= 0, b <= 2,
    uid == 0 or (a > 0 and (uid == 11 or uid == 22)),
    output.length() <= 7,
    output == ["foundA"] implies not(pendingA),
    output == ["confirmed1", "confirmed2"] implies a == 0
  }
  action step = any {
    watchA, secondObserver, watchB, identifyA, identifyB, wrongCorrelation, replyA, replyB,
    heartbeat(11), heartbeat(22), terminateA, terminateB, tick, firstB, expire, reapAgain
  }

  run identityTest = init.then(identifyA).then(replyB).then(identifyB).then(wrongCorrelation)
    .then(replyA).expect(output == ["foundA"]).then(replyA).expect(output == []).then(replyB).then(replyB).expect(invariant)
  run terminationTest = init.then(watchA).then(secondObserver).then(watchB)
    .then(terminateA).expect(output == ["confirmed1", "confirmed2"]).then(terminateA).then(terminateB).then(terminateB).expect(invariant)
  run restartTest = init.then(watchA).then(secondObserver).then(watchB).then(tick).then(firstB)
    .then(heartbeat(11)).then(heartbeat(11)).expect(output == [])
    .then(heartbeat(22)).expect(output == ["rewatchA"])
    .then(expire).expect(output[1] == "quarantine22").then(reapAgain).expect(invariant)
}
