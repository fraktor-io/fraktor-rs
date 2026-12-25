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
//
// `quint verify` proves `invariant` by induction, for walks of any length
// (`remote_timer_induction`, below).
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

// The proof by induction, for walks of any length. A trace starts with a new stage, or in any state
// in which `inductive` holds, and from there it takes one step.
//
// The start has a bound on the numbers of the schedules only. It names eight of them at most, one for
// each timer and one for each waiting firing, and `NUMBERS` has room for eight different ones. The rules
// compare the numbers and do nothing else with them, so larger numbers give no new case.
module remote_timer_induction {
  import remote_timer_contract as timer

  pure val NUMBERS = 8
  pure val LONGEST = 2

  // The trace has started in any state, and has not taken its step.
  var isAnywhere: bool

  pure def isTimer(t: timer::Timer, nextId: int): bool = all {
    0 <= t.id and t.id < nextId,
    0 <= t.left and t.left <= LONGEST,
    0 <= t.every and t.every <= LONGEST,
    t.id == 0 implies t == timer::FREE,
  }

  pure def areFirings(waiting: List[timer::Firing], nextId: int): bool = all {
    waiting.length() <= timer::MOST,
    0.to(timer::MOST - 1).forall(i =>
      i < waiting.length() implies (1 <= waiting.nth(i).id and waiting.nth(i).id < nextId)),
  }

  pure def shows(view: timer::View, t: timer::Timer, waiting: List[timer::Firing]): bool =
    view.active == (t.id != 0) and view.waiting == waiting.length()

  // What the invariants of the contract need from the state before a step.
  val recordsFit = {
    val timeout = timer::timers.get("timeout")
    val retry = timer::timers.get("retry")
    all {
      timer::mutant == "none",
      1 <= timer::nextId,
      isTimer(timeout, timer::nextId),
      isTimer(retry, timer::nextId),
      timeout.id == retry.id implies timeout.id == 0,
      areFirings(timer::sent.get("timeout"), timer::nextId),
      areFirings(timer::sent.get("retry"), timer::nextId),
      timer::givenUp.forall(id => 0 <= id and id < timer::nextId),
      timer::ranOnce.forall(id => 1 <= id and id < timer::nextId),
      shows(timer::s.timeout, timeout, timer::sent.get("timeout")),
      shows(timer::s.retry, retry, timer::sent.get("retry")),
    }
  }

  val inductive = recordsFit and timer::invariant

  pure def firstOf(
    count: int, first: timer::Firing, second: timer::Firing, third: timer::Firing
  ): List[timer::Firing] =
    if (count == 0) [] else if (count == 1) [first] else if (count == 2) [first, second] else [first, second, third]

  // Any records. `step` goes on from those that keep `inductive` only. No rule reads how often a key
  // ran, so 0 stands for every count.
  action anywhere = {
    nondet nextId = 1.to(NUMBERS + 1).oneOf()
    nondet timeoutId = 0.to(NUMBERS).oneOf()
    nondet timeoutLeft = 0.to(LONGEST).oneOf()
    nondet timeoutEvery = 0.to(LONGEST).oneOf()
    nondet retryId = 0.to(NUMBERS).oneOf()
    nondet retryLeft = 0.to(LONGEST).oneOf()
    nondet retryEvery = 0.to(LONGEST).oneOf()
    nondet timeoutCount = 0.to(timer::MOST).oneOf()
    nondet timeoutFirst = 1.to(NUMBERS).oneOf()
    nondet timeoutSecond = 1.to(NUMBERS).oneOf()
    nondet timeoutThird = 1.to(NUMBERS).oneOf()
    nondet timeoutRepeats = 0.to(timer::MOST - 1).powerset().oneOf()
    nondet retryCount = 0.to(timer::MOST).oneOf()
    nondet retryFirst = 1.to(NUMBERS).oneOf()
    nondet retrySecond = 1.to(NUMBERS).oneOf()
    nondet retryThird = 1.to(NUMBERS).oneOf()
    nondet retryRepeats = 0.to(timer::MOST - 1).powerset().oneOf()
    nondet givenUp = 0.to(NUMBERS).powerset().oneOf()
    nondet ranOnce = 1.to(NUMBERS).powerset().oneOf()
    nondet stopped = Set(true, false).oneOf()
    val timeout = { id: timeoutId, left: timeoutLeft, every: timeoutEvery }
    val retry = { id: retryId, left: retryLeft, every: retryEvery }
    val timeoutFirings = firstOf(
      timeoutCount,
      { id: timeoutFirst, repeating: 0.in(timeoutRepeats) },
      { id: timeoutSecond, repeating: 1.in(timeoutRepeats) },
      { id: timeoutThird, repeating: 2.in(timeoutRepeats) }
    )
    val retryFirings = firstOf(
      retryCount,
      { id: retryFirst, repeating: 0.in(retryRepeats) },
      { id: retrySecond, repeating: 1.in(retryRepeats) },
      { id: retryThird, repeating: 2.in(retryRepeats) }
    )
    all {
      timer::timers' = timer::KEYS.mapBy(key => if (key == "timeout") timeout else retry),
      timer::sent' = timer::KEYS.mapBy(key => if (key == "timeout") timeoutFirings else retryFirings),
      timer::s' = {
        timeout: timer::viewed(timeout, timeoutFirings, 0),
        retry: timer::viewed(retry, retryFirings, 0),
      },
      timer::stopped' = stopped,
      timer::nextId' = nextId,
      timer::givenUp' = givenUp,
      timer::ranOnce' = ranOnce,
      timer::wrongRun' = false,
      timer::mutant' = "none",
    }
  }

  action init = any {
    all { isAnywhere' = false, timer::init },
    all { isAnywhere' = true, anywhere },
  }

  action step = all { isAnywhere, inductive, isAnywhere' = false, timer::step }

  // `isAnywhere or inductive`. The checker takes the parts of a `forall` one by one, which is quicker.
  val invariant = (if (isAnywhere) Set() else Set(true)).forall(_ => inductive)
}
