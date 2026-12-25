// SPDX-License-Identifier: Apache-2.0
// spec-kind: interface

// The keyed timers of the stages of a remote association.
//
// The stages of Pekko's transport that wait for time are `TimerGraphStageLogic`s
// (remote/src/main/scala/org/apache/pekko/remote/artery/Handshake.scala:78,
// SystemMessageDelivery.scala:97), so their timers behave as that class says.
//
// Pekko v2.0.0, stream-tests/src/test/scala/org/apache/pekko/stream/scaladsl/GraphStageTimersSpec.scala:
// - "receive single-shot timer", "resubmit single-shot timer", "correctly cancel a named timer",
//   "receive and cancel a repeated timer" (:109-166).
//
// Pekko v2.0.0, stream/src/main/scala/org/apache/pekko/stream/stage/GraphStage.scala, `TimerGraphStageLogic`:
// - A timer is a task of the scheduler. It sends the key and the number of the schedule to the
//   stage (`scheduleOnce` :1999, `scheduleWithFixedDelay` :2024), so that a firing can wait for the stage.
// - Scheduling a key again cancels the earlier timer of the key, and `cancelTimer` (:2091) cancels it.
// - `onInternalTimer` (:1966) runs the stage only when the key still belongs to the schedule that fired,
//   and frees the key of a single-shot timer first.
// - `afterPostStop` (:1986) cancels every timer.
//
// Left out: the initial delay of a repeating timer that differs from its interval (no remote stage
// has one), and delays that the scheduler refuses.
//
// No step polls the timers. `timePasses` is one unit of time, in which the scheduler sends what is
// due, and `handle` is the stage that takes the oldest waiting firing of a key.
module remote_timer_contract {
  // `id` is 0 when the key has no timer. `every` is 0 for a single-shot timer.
  type Timer = { id: int, left: int, every: int }
  type Firing = { id: int, repeating: bool }
  // What the stage sees of a key.
  type View = { active: bool, waiting: int, ran: int }

  pure val KEYS = Set("timeout", "retry")
  pure val DELAYS = Set(1, 2)
  pure val FREE: Timer = { id: 0, left: 0, every: 0 }
  pure val MOST = 3

  var timers: str -> Timer
  var sent: str -> List[Firing]
  var s: { timeout: View, retry: View }
  var stopped: bool
  var nextId: int
  // For the invariants: the schedules that were given up, the single-shot ones that ran, and
  // whether a schedule ran that must not run.
  var givenUp: Set[int]
  var ranOnce: Set[int]
  var wrongRun: bool
  // The rule that the replayed walks of a negative control break; "none" otherwise.
  var mutant: str

  pure def viewed(t: Timer, f: List[Firing], ran: int): View = { active: t.id != 0, waiting: f.length(), ran: ran }

  action initWith(broken: str): bool = all {
    timers' = KEYS.mapBy(_ => FREE),
    sent' = KEYS.mapBy(_ => List()),
    s' = { timeout: viewed(FREE, List(), 0), retry: viewed(FREE, List(), 0) },
    stopped' = false,
    nextId' = 1,
    givenUp' = Set(),
    ranOnce' = Set(),
    wrongRun' = false,
    mutant' = broken,
  }

  action init = initWith("none")
  action initRunsStaleFirings = initWith("runsStaleFirings")
  action initSingleShotStaysActive = initWith("singleShotStaysActive")
  action initRepeatsOnlyOnce = initWith("repeatsOnlyOnce")
  action initCancelIsIgnored = initWith("cancelIsIgnored")
  action initTimersOutliveTheStage = initWith("timersOutliveTheStage")

  action show(ts: str -> Timer, fs: str -> List[Firing], timeoutRuns: int, retryRuns: int): bool = all {
    timers' = ts,
    sent' = fs,
    s' = {
      timeout: viewed(ts.get("timeout"), fs.get("timeout"), s.timeout.ran + timeoutRuns),
      retry: viewed(ts.get("retry"), fs.get("retry"), s.retry.ran + retryRuns),
    },
    mutant' = mutant,
  }

  action book(key: str, delay: int, every: int): bool = all {
    not(stopped),
    show(timers.set(key, { id: nextId, left: delay, every: every }), sent, 0, 0),
    nextId' = nextId + 1,
    givenUp' = givenUp.union(Set(timers.get(key).id)),
    stopped' = stopped,
    ranOnce' = ranOnce,
    wrongRun' = wrongRun,
  }

  action scheduleOnce(key: str, delay: int): bool = book(key, delay, 0)
  action scheduleRepeating(key: str, delay: int): bool = book(key, delay, delay)

  action cancel(key: str): bool = all {
    not(stopped),
    show(if (mutant == "cancelIsIgnored") timers else timers.set(key, FREE), sent, 0, 0),
    givenUp' = givenUp.union(Set(timers.get(key).id)),
    nextId' = nextId,
    stopped' = stopped,
    ranOnce' = ranOnce,
    wrongRun' = wrongRun,
  }

  // One unit of time: the scheduler sends the firings that are due. A single-shot timer keeps its
  // key until the stage has handled the firing.
  action timePasses: bool = {
    pure def due(t: Timer): bool = t.id != 0 and t.left == 1
    all {
      KEYS.forall(k => sent.get(k).length() < MOST),
      show(
        KEYS.mapBy(k => {
          val t = timers.get(k)
          if (due(t) and mutant != "repeatsOnlyOnce") { ...t, left: t.every }
          else if (t.left > 0) { ...t, left: t.left - 1 }
          else t
        }),
        KEYS.mapBy(k => {
          val t = timers.get(k)
          if (due(t)) sent.get(k).append({ id: t.id, repeating: t.every > 0 }) else sent.get(k)
        }),
        0, 0
      ),
      nextId' = nextId,
      stopped' = stopped,
      givenUp' = givenUp,
      ranOnce' = ranOnce,
      wrongRun' = wrongRun,
    }
  }

  // The stage takes the oldest firing of `key` (`onInternalTimer`).
  action handle(key: str): bool = all {
    sent.get(key).length() > 0,
    val firing = sent.get(key).head()
    val runs = timers.get(key).id == firing.id or (mutant == "runsStaleFirings" and not(stopped))
    val frees = runs and not(firing.repeating) and mutant != "singleShotStaysActive"
    val ran = if (runs) 1 else 0
    all {
      show(
        if (frees) timers.set(key, FREE) else timers,
        sent.set(key, sent.get(key).tail()),
        if (key == "timeout") ran else 0,
        if (key == "retry") ran else 0
      ),
      wrongRun' = (wrongRun or (runs and (firing.id.in(givenUp) or firing.id.in(ranOnce)))),
      ranOnce' = if (runs and not(firing.repeating)) ranOnce.union(Set(firing.id)) else ranOnce,
      nextId' = nextId,
      stopped' = stopped,
      givenUp' = givenUp,
    },
  }

  // The stage stops (`afterPostStop`).
  action stop: bool = all {
    not(stopped),
    show(if (mutant == "timersOutliveTheStage") timers else KEYS.mapBy(_ => FREE), sent, 0, 0),
    stopped' = true,
    givenUp' = givenUp.union(KEYS.map(k => timers.get(k).id)),
    nextId' = nextId,
    ranOnce' = ranOnce,
    wrongRun' = wrongRun,
  }

  // A random walk stops the stage in one of six draws only, so that it sees enough of the timers.
  action step = {
    nondet key = KEYS.oneOf()
    nondet delay = DELAYS.oneOf()
    nondet draw = 1.to(6).oneOf()
    any {
      scheduleOnce(key, delay),
      scheduleRepeating(key, delay),
      cancel(key),
      timePasses,
      handle(key),
      all { draw == 1, stop },
    }
  }

  val noScheduleRunsAfterItWasGivenUp = not(wrongRun)
  val everyActiveTimerIsBooked = KEYS.forall(k => timers.get(k).id != 0 implies timers.get(k).id < nextId)
  val givenUpTimersAreNotActive = KEYS.forall(k => timers.get(k).id == 0 or not(timers.get(k).id.in(givenUp)))
  val singleShotTimerFreesItsKey = KEYS.forall(k => not(timers.get(k).id.in(ranOnce)))
  val nothingIsActiveAfterTheStop = stopped implies not(s.timeout.active or s.retry.active)
  val repeatingTimersKeepTheirPace = KEYS.forall(k => timers.get(k).every > 0 implies timers.get(k).left > 0)

  val invariant = and {
    noScheduleRunsAfterItWasGivenUp,
    everyActiveTimerIsBooked,
    givenUpTimersAreNotActive,
    singleShotTimerFreesItsKey,
    nothingIsActiveAfterTheStop,
    repeatingTimersKeepTheirPace,
  }

  run singleShotTimerTest =
    init.then(scheduleOnce("timeout", 1)).then(timePasses).then(handle("timeout"))
      .expect(and { s.timeout.ran == 1, not(s.timeout.active), invariant })
      .then(timePasses).expect(and { s.timeout.waiting == 0, invariant })

  run resubmittedTimerTest =
    init.then(scheduleOnce("timeout", 1)).then(timePasses).then(handle("timeout"))
      .then(scheduleOnce("timeout", 1)).then(timePasses).then(handle("timeout"))
      .expect(and { s.timeout.ran == 2, not(s.timeout.active), invariant })

  // The firing of the cancelled timer waits already.
  run cancelledTimerTest =
    init.then(scheduleOnce("timeout", 1)).then(timePasses).then(cancel("timeout")).then(scheduleOnce("timeout", 2))
      .then(handle("timeout")).expect(and { s.timeout.ran == 0, s.timeout.active, invariant })
      .then(timePasses).then(timePasses).then(handle("timeout"))
      .expect(and { s.timeout.ran == 1, invariant })

  run repeatedTimerTest =
    init.then(scheduleRepeating("retry", 1)).then(timePasses).then(timePasses)
      .then(handle("retry")).then(cancel("retry")).then(handle("retry"))
      .expect(and { s.retry.ran == 1, not(s.retry.active), invariant })

  run stopCancelsEveryTimerTest =
    init.then(scheduleOnce("timeout", 2)).then(scheduleRepeating("retry", 1)).then(timePasses).then(stop)
      .then(timePasses).then(handle("retry"))
      .expect(and { s.timeout.waiting == 0, s.retry.ran == 0, s.retry.waiting == 0, invariant })
}
