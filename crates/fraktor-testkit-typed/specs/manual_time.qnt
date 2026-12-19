// -*- mode: Bluespec; -*-
// spec-kind: interface
//
// ManualTime of the typed test kit (#574,
// crates/fraktor-testkit-typed/src/manual_time.rs), written from the Pekko
// v2.0.0 sources alone:
//
// - `ManualTime.scala:73` (`timePasses`) delegates to
//   `ExplicitlyTriggeredScheduler.timePasses`, which first sleeps so the
//   dispatchers can clear (`ExplicitlyTriggeredScheduler.scala:69-72`), then
//   runs every job due at or before the new time
//   (`ExplicitlyTriggeredScheduler.scala:74-104`). fraktor drives the system
//   on the caller's thread, so clearing the dispatchers is delivering what is
//   already waiting, such as the start of an actor that registers a timer.
// - `ManualTime.scala:81-85` (`expectNoMessageFor`) advances the clock and
//   then has the probe wait, so a message the advance makes is detected
//   (`ManualTimeSpec.scala:38-110`).
// - `ManualTimerExampleSpec.scala` spawns an actor whose timer is started in
//   its setup: a single timer fires once at its delay, a fixed-delay timer
//   at every interval.
//
// One ticker actor at most. Its start waits in the system (`pending`) until
// the clock is next advanced, which delivers it and registers the timer at
// the current time. Each firing sends the actor a tick, and the actor tells
// the probe; `delivered` counts what the probe got.
//
// Rust hazards:
// - Callback re-entrancy: `timePassesFromActor` advances the clock from the
//   ticker's own message handler, so the drain runs inside a delivery.
// - In-flight work: a tick the advance enqueues is delivered after the
//   advance returns, and `expectNoMessageFor` must still see it.
// - Unrun Drop: the controller holds the system weakly, so an actor that
//   keeps it does not keep its own system alive (a reference-count property
//   of the Rust handle with no state here; covered by the leak test of
//   manual_time_test.rs).
module manual_time {
  pure val MaxOps = 6

  var now: int
  // The ticker was spawned and its start has not been delivered.
  var pending: bool
  // The ticker's timer is registered, with its next deadline.
  var registered: bool
  var deadline: int
  // The ticker's configuration: delay and whether it repeats every delay.
  var delay: int
  var repeating: bool
  var spawned: bool
  // Each Ping replaces itself until the one-shot Stop reaches the actor.
  var pingPending: bool
  var stopQueued: bool
  var delivered: int
  // Whether the last expectNoMessageFor saw no message.
  var lastNoMessage: bool
  var ops: int

  pure def firesBy(isRegistered: bool, due: int, every: int, repeats: bool, target: int): int =
    if (not(isRegistered) or due > target) 0
    else if (repeats) 1 + ((target - due) / every)
    else 1

  action unchanged(nextOps: int): bool = all {
    now' = now,
    pending' = pending,
    registered' = registered,
    deadline' = deadline,
    delay' = delay,
    repeating' = repeating,
    spawned' = spawned,
    pingPending' = pingPending,
    stopQueued' = stopQueued,
    delivered' = delivered,
    lastNoMessage' = lastNoMessage,
    ops' = nextOps,
  }

  action init = all {
    now' = 0,
    pending' = false,
    registered' = false,
    deadline' = 0,
    delay' = 0,
    repeating' = false,
    spawned' = false,
    pingPending' = false,
    stopQueued' = false,
    delivered' = 0,
    lastNoMessage' = true,
    ops' = 0,
  }

  action spawnTimer(after: int, repeats: bool, selfPing: bool): bool = all {
    not(spawned),
    after > 0,
    ops < MaxOps,
    now' = now,
    pending' = true,
    registered' = registered,
    deadline' = deadline,
    delay' = after,
    repeating' = repeats,
    pingPending' = selfPing,
    stopQueued' = false,
    spawned' = true,
    delivered' = delivered,
    lastNoMessage' = lastNoMessage,
    ops' = ops + 1,
  }

  action spawnTicker(after: int, repeats: bool): bool = spawnTimer(after, repeats, false)

  action spawnPinger(after: int): bool = spawnTimer(after, false, true)

  // Startup registers the timer before the clock moves. A self-sending
  // actor still has a Ping waiting when the callback enqueues Stop.
  action advance(amount: int, checksNoMessage: bool): bool = all {
    amount >= 0,
    not(stopQueued),
    not(pingPending and checksNoMessage),
    ops < MaxOps,
    val isRegistered = registered or pending
    val due = if (pending) now + delay else deadline
    val target = now + amount
    val fires = firesBy(isRegistered, due, delay, repeating, target)
    all {
      now' = target,
      pending' = false,
      registered' = (isRegistered and (repeating or fires == 0)),
      deadline' = (if (fires > 0) due + fires * delay else due),
      delay' = delay,
      repeating' = repeating,
      spawned' = spawned,
      pingPending' = pingPending,
      stopQueued' = (pingPending and fires > 0),
      delivered' = delivered + (if (pingPending) 0 else fires),
      lastNoMessage' = (if (checksNoMessage) fires == 0 else lastNoMessage),
      ops' = ops + 1,
    }
  }

  // The Ping ahead of Stop sends its replacement to the back of the queue.
  // Stop terminates the actor and acknowledges once, discarding that Ping.
  action deliverStop = all {
    pingPending,
    stopQueued,
    ops < MaxOps,
    now' = now,
    pending' = pending,
    registered' = registered,
    deadline' = deadline,
    delay' = delay,
    repeating' = repeating,
    spawned' = spawned,
    pingPending' = false,
    stopQueued' = false,
    delivered' = delivered + 1,
    lastNoMessage' = lastNoMessage,
    ops' = ops + 1,
  }

  action timePasses(amount: int): bool = advance(amount, false)

  action expectNoMessageFor(amount: int): bool = advance(amount, true)

  // The ticker advances the clock from its own handler; its start was
  // delivered already.
  action timePassesFromActor(amount: int): bool = all {
    spawned,
    not(pending),
    not(pingPending),
    advance(amount, false),
  }

  action idle = all {
    ops >= MaxOps,
    unchanged(ops),
  }

  action step = any {
    spawnTicker(10, false),
    spawnTicker(10, true),
    spawnPinger(10),
    deliverStop,
    timePasses(10),
    timePasses(1),
    timePasses(2),
    timePasses(9),
    expectNoMessageFor(9),
    expectNoMessageFor(10),
    timePassesFromActor(10),
    idle,
  }

  // An advance leaves no registered firing at or before the clock.
  val firingsNotAhead =
    registered implies deadline > now
  // A pending start has registered nothing yet.
  val pendingRegistersNothing =
    pending implies (not(registered) and delivered == 0)
  // A single timer fires at most once.
  val singleFiresOnce =
    (spawned and not(repeating)) implies delivered <= 1

  val invariant =
    firingsNotAhead and pendingRegistersNothing and singleFiresOnce

  run selfPingUntilStopTest =
    init
      .then(spawnPinger(10))
      .then(timePasses(10))
      .then(deliverStop)
      .expect(now == 10 and not(pingPending) and delivered == 1 and invariant)

  // ManualTimerExampleSpec "schedule non-repeated ticks".
  run nonRepeatedTicksTest =
    init
      .then(spawnTicker(10, false))
      .then(expectNoMessageFor(9))
      .then(timePasses(2))
      .then(expectNoMessageFor(10))
      .expect(delivered == 1 and lastNoMessage and invariant)

  // ManualTimerExampleSpec "schedule repeated ticks", two rounds.
  run repeatedTicksTest =
    init
      .then(spawnTicker(10, true))
      .then(expectNoMessageFor(9))
      .then(timePasses(1))
      .then(expectNoMessageFor(9))
      .then(timePasses(1))
      .expect(delivered == 2 and lastNoMessage and invariant)

  // ManualTimeSpec: the advance makes a message, and expectNoMessageFor
  // detects it after the clock has moved.
  run delayedMessageIsDetectedTest =
    init
      .then(spawnTicker(1, false))
      .then(expectNoMessageFor(2))
      .expect(delivered == 1 and not(lastNoMessage) and invariant)

  // ManualTimerExampleSpec "replace timer": the ticker advances the clock
  // from its own handler.
  run timePassesFromActorTest =
    init
      .then(spawnTicker(10, true))
      .then(timePasses(1))
      .then(timePassesFromActor(9))
      .then(expectNoMessageFor(9))
      .expect(delivered == 1 and lastNoMessage and invariant)
}
