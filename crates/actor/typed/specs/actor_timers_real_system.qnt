// SPDX-License-Identifier: Apache-2.0
// spec-kind: interface
// The typed timers of an actor on the actor system (#1967), from Pekko v2.0.0
// only:
// - `actor-typed/src/main/scala/org/apache/pekko/actor/typed/internal/TimerSchedulerImpl.scala`
//   (`startTimer`, `cancel`, `cancelAll`, `interceptTimerMsg`)
// - `actor-typed/src/main/scala/org/apache/pekko/actor/typed/internal/adapter/ActorAdapter.scala`
//   (`handleMessage` asks `interceptTimerMsg`; `postStop` calls `cancelAllTimers`)
// - `actor-typed/src/main/scala/org/apache/pekko/actor/typed/internal/Supervision.scala`
//   (the restart supervisor calls `cancelAllTimers` before restarting)
//
// Each start of a key takes a new generation and cancels the key's previous
// reservation; a reservation that fires puts a TimerMsg of its generation in
// the mailbox; the actor hands the behavior the timer's message only while the
// key still names that generation, and drops a single timer once handed over.
// TimerMsg entries survive cancellation and restart in the mailbox, but are
// discarded when received. Generations stand for the pair of owner and
// generation in Pekko, so a timer started on restart gets a fresh identity.
//
// Scope & check size: two keys ("A", "B"), bounded by `max_steps` in
// `quint-verify/actor_timers_real_system.json`. A fire represents advancing
// the scheduler to a reservation's deadline. The restart is immediate.
module actor_timers_real_system {
  pure val Keys = Set("A", "B")
  pure val MaxStarts = 4

  type Entry = { key: str, generation: int }
  type Delivery = HandedOver(Entry) | Discarded

  // The active timers: key -> generation (0 = none), and whether they repeat.
  var active: str -> int
  var repeating: str -> bool
  // The live reservations of the scheduler: key -> generation (0 = none).
  var reserved: str -> int
  var nextGeneration: int
  var mailbox: List[Entry]
  var delivered: List[Entry]
  // Each key's retired generations are at or below this watermark.
  var retiredThrough: str -> int
  // Set when a TimerMsg of a cancelled generation reaches the behavior.
  var staleDelivered: bool
  var alive: bool

  action init = all {
    active' = Keys.mapBy(_ => 0),
    repeating' = Keys.mapBy(_ => false),
    reserved' = Keys.mapBy(_ => 0),
    nextGeneration' = 1,
    mailbox' = [],
    delivered' = [],
    retiredThrough' = Keys.mapBy(_ => 0),
    staleDelivered' = false,
    alive' = true,
  }

  // `startSingleTimer` / `startTimerWithFixedDelay`: cancels the key's timer,
  // then reserves the new generation.
  action start(key: str, repeat: bool): bool = all {
    alive,
    nextGeneration <= MaxStarts,
    active' = active.set(key, nextGeneration),
    repeating' = repeating.set(key, repeat),
    reserved' = reserved.set(key, nextGeneration),
    nextGeneration' = nextGeneration + 1,
    retiredThrough' = retiredThrough.set(key, nextGeneration - 1),
    mailbox' = mailbox,
    delivered' = delivered,
    staleDelivered' = staleDelivered,
    alive' = alive,
  }

  // The scheduler runs the key's reservation: a TimerMsg goes to the mailbox.
  // A single reservation runs once.
  action fire(key: str): bool = all {
    reserved.get(key) != 0,
    mailbox' = mailbox.append({ key: key, generation: reserved.get(key) }),
    reserved' = if (repeating.get(key)) reserved else reserved.set(key, 0),
    active' = active,
    repeating' = repeating,
    nextGeneration' = nextGeneration,
    delivered' = delivered,
    retiredThrough' = retiredThrough,
    staleDelivered' = staleDelivered,
    alive' = alive,
  }

  // `cancel(key)`.
  action cancel(key: str): bool = all {
    alive,
    active.get(key) != 0,
    active' = active.set(key, 0),
    reserved' = reserved.set(key, 0),
    retiredThrough' = retiredThrough.set(key, nextGeneration - 1),
    repeating' = repeating,
    nextGeneration' = nextGeneration,
    mailbox' = mailbox,
    delivered' = delivered,
    staleDelivered' = staleDelivered,
    alive' = alive,
  }

  // The actor takes the next TimerMsg: `interceptTimerMsg`.
  action receiveTimer(unchecked: bool): bool = all {
    alive,
    mailbox.length() > 0,
    val entry = mailbox.head()
    val current = active.get(entry.key) == entry.generation
    val consumedSingle = current and not(repeating.get(entry.key))
    val emission = if (current or unchecked) HandedOver(entry) else Discarded
    val nextDelivered = match emission {
      | HandedOver(sent) => delivered.append(sent)
      | Discarded => delivered
    }
    val emittedRetired = match emission {
      | HandedOver(sent) => sent.generation <= retiredThrough.get(sent.key)
      | Discarded => false
    }
    all {
      mailbox' = mailbox.tail(),
      delivered' = nextDelivered,
      staleDelivered' = (staleDelivered or emittedRetired),
      active' = if (consumedSingle) active.set(entry.key, 0) else active,
      // The single timer's reservation is already spent when its message arrives.
      reserved' = if (consumedSingle) reserved.set(entry.key, 0) else reserved,
      repeating' = repeating,
      nextGeneration' = nextGeneration,
      retiredThrough' = retiredThrough,
      alive' = alive,
    },
  }

  action receive: bool = receiveTimer(false)

  // A restart retires every old timer. The restarted behavior can rearm the
  // same key before processing the old mailbox entries.
  action restart(rearm: bool): bool = all {
    alive,
    not(rearm) or nextGeneration <= MaxStarts,
    val fresh = Keys.mapBy(k => if (rearm and k == "A") nextGeneration else 0)
    all {
      active' = fresh,
      reserved' = fresh,
      repeating' = Keys.mapBy(k => rearm and k == "A"),
      nextGeneration' = if (rearm) nextGeneration + 1 else nextGeneration,
      retiredThrough' = Keys.mapBy(_ => nextGeneration - 1),
      mailbox' = mailbox,
      delivered' = delivered,
      staleDelivered' = staleDelivered,
      alive' = alive,
    },
  }

  // A message enters withTimers. The factory starts a repeating timer whose
  // first fire queues a TimerMsg, then throws before returning a behavior.
  // Restart must retire that entry and cancel the next reservation.
  action failTimerSetup(key: str): bool = all {
    alive,
    nextGeneration <= MaxStarts,
    active' = Keys.mapBy(_ => 0),
    reserved' = Keys.mapBy(_ => 0),
    mailbox' = mailbox.append({ key: key, generation: nextGeneration }),
    repeating' = Keys.mapBy(_ => false),
    nextGeneration' = nextGeneration + 1,
    retiredThrough' = Keys.mapBy(_ => nextGeneration),
    delivered' = delivered,
    staleDelivered' = staleDelivered,
    alive' = alive,
  }

  // Advance past a cancelled timer's deadline with an empty mailbox.
  action elapseWithoutTimer(key: str): bool = all {
    alive,
    Keys.forall(k => active.get(k) == 0),
    mailbox.length() == 0,
    val generation = reserved.get(key)
    all {
      mailbox' = if (generation == 0) mailbox else mailbox.append({ key: key, generation: generation }),
      reserved' = if (repeating.get(key)) reserved else reserved.set(key, 0),
      active' = active,
      repeating' = repeating,
      nextGeneration' = nextGeneration,
      delivered' = delivered,
      retiredThrough' = retiredThrough,
      staleDelivered' = staleDelivered,
      alive' = alive,
    },
  }

  // The actor stops: `postStop` cancels every timer.
  action stop: bool = all {
    alive,
    alive' = false,
    active' = Keys.mapBy(_ => 0),
    reserved' = Keys.mapBy(_ => 0),
    retiredThrough' = Keys.mapBy(_ => nextGeneration - 1),
    repeating' = repeating,
    nextGeneration' = nextGeneration,
    mailbox' = mailbox,
    delivered' = delivered,
    staleDelivered' = staleDelivered,
  }

  // A stopped actor takes no more steps; this keeps a state after `stop`.
  action idle: bool = all {
    not(alive),
    active' = active,
    repeating' = repeating,
    reserved' = reserved,
    nextGeneration' = nextGeneration,
    mailbox' = mailbox,
    delivered' = delivered,
    retiredThrough' = retiredThrough,
    staleDelivered' = staleDelivered,
    alive' = alive,
  }

  action step = any {
    nondet key = Keys.oneOf()
    nondet repeat = Set(true, false).oneOf()
    start(key, repeat),
    nondet key = Keys.oneOf()
    fire(key),
    nondet key = Keys.oneOf()
    cancel(key),
    receive,
    nondet rearm = Set(true, false).oneOf()
    restart(rearm),
    nondet key = Keys.oneOf()
    failTimerSetup(key),
    stop,
    idle,
  }

  // No TimerMsg of a cancelled or replaced timer reaches the behavior.
  val noStaleDelivery: bool = not(staleDelivered)
  // A retired generation cannot become active again, even on the same key.
  val noRetiredTimerActive: bool = Keys.forall(k => active.get(k) == 0 or active.get(k) > retiredThrough.get(k))
  // A key's reservation, when live, is of the key's active generation.
  val reservationsMatchActive: bool = Keys.forall(k => reserved.get(k) == 0 or reserved.get(k) == active.get(k))
  // A stopped actor has no active timer and no live reservation.
  val stoppedHoldsNothing: bool = alive or Keys.forall(k => active.get(k) == 0 and reserved.get(k) == 0)

  val invariant: bool = all { noStaleDelivery, noRetiredTimerActive, reservationsMatchActive, stoppedHoldsNothing }

  run singleFiresOnceTest =
    init
      .then(start("A", false))
      .then(fire("A"))
      .expect(reserved.get("A") == 0)
      .then(receive)
      .expect(delivered == [{ key: "A", generation: 1 }] and active.get("A") == 0 and invariant)

  run replaceDiscardsStaleTest =
    init
      .then(start("A", true))
      .then(fire("A"))
      .then(start("A", true))
      .then(receive)
      .then(fire("A"))
      .then(receive)
      .expect(delivered == [{ key: "A", generation: 2 }] and invariant)

  run cancelDiscardsEnqueuedTest =
    init
      .then(start("A", true))
      .then(fire("A"))
      .then(cancel("A"))
      .then(receive)
      .expect(delivered == [] and active.get("A") == 0 and invariant)

  run stopCancelsEveryTimerTest =
    init
      .then(start("A", true))
      .then(start("B", false))
      .then(stop)
      .expect(Keys.forall(k => reserved.get(k) == 0) and invariant)

  run restartDiscardsQueuedTimerTest =
    init
      .then(start("A", true))
      .then(fire("A"))
      .then(restart(true))
      .then(receive)
      .then(fire("A"))
      .then(receive)
      .expect(delivered == [{ key: "A", generation: 2 }] and invariant)

  run uncheckedDeliveryViolatesInvariantTest =
    init
      .then(start("A", true))
      .then(fire("A"))
      .then(restart(true))
      .then(receiveTimer(true))
      .expect(delivered == [{ key: "A", generation: 1 }] and not(noStaleDelivery))

  run restartCancelsTimerReservationTest =
    init
      .then(start("A", true))
      .then(fire("A"))
      .then(restart(false))
      .then(receive)
      .then(elapseWithoutTimer("A"))
      .expect(delivered == [] and mailbox == [] and invariant)

  run failedTimerSetupCancelsReservationTest =
    init
      .then(failTimerSetup("A"))
      .then(receive)
      .then(elapseWithoutTimer("A"))
      .expect(delivered == [] and mailbox == [] and invariant)
}
