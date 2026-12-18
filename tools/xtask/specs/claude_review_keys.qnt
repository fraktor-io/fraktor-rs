// SPDX-License-Identifier: Apache-2.0
// Which of the secrets CLAUDE_API_KEY_1 to CLAUDE_API_KEY_3 an advisory Claude review tries, and
// in what order: the registered keys rotated by one place every 60 seconds, then the remaining
// registered keys while each failure is the key's own (authentication, rate limit, credit).
module claude_review_keys {
  // `results` holds, per key 1 to 3, how an attempt with that key ends: "ok"; a failure the key
  // caused, "auth", "limit" or "credit"; a failure of the review itself, "other"; a rate limit the
  // SDK retried before the review failed for another reason, "retried"; or a failure before the
  // session started, "setup", which leaves no log of its own. The rest pin how the log is read:
  // "midauth", a key rejected after some work, still moves on; "recovered", an API error followed
  // by more work, "unmarked", a key code without the API-error marker, and "noerror", an API error
  // whose result is not an error, all stop.
  type Run = { unix: int, flags: List[bool], results: List[str] }

  pure val INTERVAL = 60
  pure val LABELS = ["1", "2", "3"]
  pure val ALL = [true, true, true]
  pure val OK = ["ok", "ok", "ok"]

  pure def mkRun(unix: int, flags: List[bool], results: List[str]): Run = { unix: unix, flags: flags, results: results }

  // One row per behaviour; rows 0 to 3 are consecutive intervals with all keys registered.
  pure val RUNS: List[Run] = [
    mkRun(0, ALL, OK),
    mkRun(60, ALL, OK),
    mkRun(120, ALL, OK),
    mkRun(180, ALL, OK),
    mkRun(180, ALL, ["auth", "ok", "ok"]),
    mkRun(60, ALL, ["limit", "credit", "auth"]),
    mkRun(60, ALL, ["ok", "other", "ok"]),
    mkRun(0, [true, false, true], ["credit", "ok", "ok"]),
    mkRun(60, [true, false, true], OK),
    mkRun(0, [false, false, false], OK),
    mkRun(0, [false, true, false], ["ok", "limit", "ok"]),
    mkRun(61, ALL, OK),
    mkRun(1767225600, ALL, ["auth", "limit", "ok"]),
    mkRun(120, [false, true, true], ["ok", "credit", "other"]),
    mkRun(0, ALL, ["retried", "ok", "ok"]),
    mkRun(0, ALL, ["limit", "setup", "ok"]),
    mkRun(0, ALL, ["midauth", "ok", "ok"]),
    mkRun(0, ALL, ["recovered", "ok", "ok"]),
    mkRun(0, ALL, ["unmarked", "ok", "ok"]),
    mkRun(0, ALL, ["noerror", "ok", "ok"]),
  ]

  pure def isKeyFailure(result: str): bool = Set("auth", "limit", "credit", "midauth").contains(result)

  pure def registered(flags: List[bool]): List[str] =
    range(0, 3).foldl([], (acc, i) => if (flags[i]) acc.append(LABELS[i]) else acc)

  pure def tryOrder(unix: int, flags: List[bool]): List[str] = {
    val listed = registered(flags)
    val count = listed.length()
    if (count == 0) []
    else {
      val shift = (unix / INTERVAL) % count
      range(0, 3).foldl([], (acc, i) => if (i < count) acc.append(listed[(i + shift) % count]) else acc)
    }
  }

  pure def resultOf(r: Run, key: str): str =
    if (key == "1") r.results[0] else if (key == "2") r.results[1] else r.results[2]

  // The attempts a run makes and why it ends.
  pure def simulate(r: Run): { attempts: List[str], final: str } = {
    val order = tryOrder(r.unix, r.flags)
    if (order.length() == 0) { attempts: [], final: "unconfigured" }
    else {
      val s = order.foldl({ attempts: [], final: "exhausted", done: false }, (s, key) =>
        if (s.done) s
        else {
          val attempts = s.attempts.append(key)
          val result = resultOf(r, key)
          if (result == "ok") { attempts: attempts, final: "reviewed", done: true }
          else if (isKeyFailure(result)) { attempts: attempts, final: "exhausted", done: false }
          else { attempts: attempts, final: "stopped", done: true }
        })
      { attempts: s.attempts, final: s.final }
    }
  }

  pure def isRegistered(flags: List[bool], key: str): bool =
    if (key == "1") flags[0] else if (key == "2") flags[1] else if (key == "3") flags[2] else false

  pure def nextRegistered(flags: List[bool], key: str): str = {
    val listed = registered(flags)
    val count = listed.length()
    if (count == 0) "none"
    else range(0, 3).foldl("none", (found, i) => if (i < count and listed[i] == key) listed[(i + 1) % count] else found)
  }

  var index: int
  var current: Run
  var order: List[str]
  var attempts: List[str]
  var final: str
  var previous: Run
  var previousOrder: List[str]

  action visit(i: int): bool = {
    val r = RUNS[i]
    val outcome = simulate(r)
    all {
      index' = i,
      current' = r,
      order' = tryOrder(r.unix, r.flags),
      attempts' = outcome.attempts,
      final' = outcome.final,
      previous' = current,
      previousOrder' = order,
    }
  }
  action init = all {
    index' = 0,
    current' = RUNS[0],
    order' = tryOrder(RUNS[0].unix, RUNS[0].flags),
    attempts' = simulate(RUNS[0]).attempts,
    final' = simulate(RUNS[0]).final,
    previous' = RUNS[0],
    previousOrder' = tryOrder(RUNS[0].unix, RUNS[0].flags),
  }
  action step = visit((index + 1) % RUNS.length())

  pure def distinct(xs: List[str]): bool =
    xs.indices().forall(i => xs.indices().forall(j => i == j or xs[i] != xs[j]))

  val only_registered_keys = attempts.foldl(true, (ok, key) => ok and isRegistered(current.flags, key))
  val no_key_twice = distinct(attempts)
  val at_most_three_attempts = attempts.length() <= 3
  val non_key_failure_stops = attempts.indices().forall(i =>
    (resultOf(current, attempts[i]) != "ok" and not(isKeyFailure(resultOf(current, attempts[i]))))
      implies (i == attempts.length() - 1 and final == "stopped"))
  // A usable key is reached unless an earlier key already ended the run.
  val usable_key_reached = order.indices().forall(i =>
    (resultOf(current, order[i]) == "ok" and order.indices().forall(j => j >= i or isKeyFailure(resultOf(current, order[j]))))
      implies (attempts.length() == i + 1 and final == "reviewed"))
  val rotates_with_time =
    (current.unix / INTERVAL == previous.unix / INTERVAL + 1 and current.flags == previous.flags and order.length() > 0)
      implies order[0] == nextRegistered(current.flags, previousOrder[0])
  val safe = and {
    only_registered_keys,
    no_key_twice,
    at_most_three_attempts,
    non_key_failure_stops,
    usable_key_reached,
    rotates_with_time,
  }

  run rotationTest = init
    .then(all { assert(order == ["1", "2", "3"] and attempts == ["1"]), step })
    .then(all { assert(order == ["2", "3", "1"] and attempts == ["2"]), step })
    .then(all { assert(order == ["3", "1", "2"]), step })
    .then(all { assert(order == ["1", "2", "3"]), step })
    .then(all { assert(attempts == ["1", "2"] and final == "reviewed"), step })
    .then(all { assert(attempts == ["2", "3", "1"] and final == "exhausted"), step })
    .then(all { assert(attempts == ["2"] and final == "stopped"), step })
    .then(all { assert(order == ["1", "3"] and attempts == ["1", "3"]), step })
    .then(all { assert(order == ["3", "1"]), step })
    .then(all { assert(order == [] and final == "unconfigured"), step })
}
