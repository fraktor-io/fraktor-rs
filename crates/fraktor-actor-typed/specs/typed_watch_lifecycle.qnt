// -*- mode: Bluespec; -*-
// spec-kind: interface
//
// How a typed watcher registers, cancels and receives the termination of
// one target (#2297). Written from the Pekko v2.0.0 sources alone:
//
// - `DeathWatch.scala:36-50` (`watch`) and `52-66` (`watchWith`): a first
//   registration sends `Watch` and records the message (`None` for the
//   plain signal); a second one goes to `checkWatchingSame`.
// - `DeathWatch.scala:125-131` (`checkWatchingSame`): a registration with a
//   different message throws `IllegalStateException`; an equal one changes
//   nothing.
// - `DeathWatch.scala:68-79` (`unwatch`): drops the registration and also
//   `terminatedQueued -= a`, so a notification already queued is not
//   delivered.
// - `DeathWatch.scala:100-114` (`watchedActorTerminated`): drops the
//   registration and, unless the watcher is terminating, tells itself
//   `Terminated` and queues the registered message;
//   `DeathWatch.scala:116-118` (`terminatedQueuedFor`) keeps a message
//   already queued.
// - `DeathWatch.scala:81-94` (`receivedTerminated`): delivers the queued
//   message, or the `Terminated` signal for a plain watch, only while one is
//   queued.
// - `Behavior.scala:280-287` (`interpretSignal`): an unhandled `Terminated`
//   throws `DeathPactException`, and the typed default supervision stops the
//   watcher (`ActorAdapter.scala:224-233`).
// - The mailbox runs the system messages before each user message, so a
//   `DeathWatchNotification` that arrives while the watcher is busy is
//   handled before the user messages queued behind it.
//
// The watcher's state is its registration `reg` ("none", "plain" for
// `watch`, "a" or "b" for `watchWith`), the queued message `queued`, and the
// `Terminated` messages it told itself and has not yet taken (`tells`).
//
// The three Rust hazards each have an action: `stopTargetRacing("unwatch")`
// cancels a notification in flight (handled but not yet delivered),
// `stopTargetRacing("stopSelf")` stops the watcher with a notification
// still queued, whose envelope must be dropped and not delivered, and a
// watcher spawned with `rewatch` watches the dead target again from inside
// its `Terminated` callback (re-entry).
module typed_watch_lifecycle {
  type Watcher = {
    alive: bool,
    reg: str,
    queued: str,
    tells: int,
    registrations: int,
    rewatched: bool,
    delivered: List[str],
    plainUnhandled: bool,
  }

  var spawned: bool
  // Whether the watcher handles the `Terminated` signal, and whether it
  // watches the target again from that handler, once.
  var handles: bool
  var rewatch: bool
  var targetAlive: bool
  var watcher: Watcher
  // The registration before the last step, the last command, and what the
  // last step delivered.
  var regBefore: str
  var lastCommand: str
  var lastDelivered: List[str]

  pure val Idle: Watcher = {
    alive: false,
    reg: "none",
    queued: "none",
    tells: 0,
    registrations: 0,
    rewatched: false,
    delivered: List(),
    plainUnhandled: false,
  }

  pure def tagOf(command: str): str =
    if (command == "watch") "plain" else if (command == "watchA") "a" else "b"

  // `watchedActorTerminated` for a registered target.
  pure def notified(w: Watcher): Watcher =
    if (not(w.alive) or w.reg == "none") w
    else { ...w, reg: "none", queued: if (w.queued == "none") w.reg else w.queued, tells: w.tells + 1 }

  // A user command. Watching the dead target gets a notification at once.
  pure def command(w: Watcher, cmd: str, targetUp: bool): Watcher =
    if (not(w.alive)) w
    else if (cmd == "unwatch") { ...w, reg: "none", queued: "none" }
    else if (cmd == "stopSelf") { ...w, alive: false }
    else if (cmd == "none") w
    else {
      val tag = tagOf(cmd)
      if (w.reg == "none") {
        val registered = { ...w, reg: tag, registrations: w.registrations + 1 }
        if (targetUp) registered else notified(registered)
      } else if (w.reg == tag) w
      else { ...w, alive: false }
    }

  // Takes one `Terminated` the watcher told itself.
  pure def takeOne(w: Watcher, handlesSignal: bool, rewatchOnce: bool): Watcher =
    if (w.tells == 0) w
    else {
      val taken = { ...w, tells: w.tells - 1 }
      if (not(taken.alive) or taken.queued == "none") taken
      else if (taken.queued != "plain") { ...taken, queued: "none", delivered: taken.delivered.append(taken.queued) }
      else if (not(handlesSignal)) { ...taken, queued: "none", alive: false, plainUnhandled: true }
      else {
        val signalled = { ...taken, queued: "none", delivered: taken.delivered.append("terminated") }
        if (rewatchOnce and not(signalled.rewatched))
          notified({ ...signalled, reg: "plain", registrations: signalled.registrations + 1, rewatched: true })
        else signalled
      }
    }

  pure def drain(w: Watcher, handlesSignal: bool, rewatchOnce: bool): Watcher =
    range(0, 3).foldl(w, (acc, _) => takeOne(acc, handlesSignal, rewatchOnce))

  // One run of the watcher's mailbox: the notification of a target that
  // died while registered, then the user command, then the `Terminated`
  // messages queued behind them.
  pure def process(w: Watcher, died: bool, cmd: str, targetUp: bool, handlesSignal: bool, rewatchOnce: bool): Watcher = {
    val afterSystem = if (died) notified(w) else w
    drain(command(afterSystem, cmd, targetUp), handlesSignal, rewatchOnce)
  }

  action init = all {
    spawned' = false,
    handles' = false,
    rewatch' = false,
    targetAlive' = true,
    watcher' = Idle,
    regBefore' = "none",
    lastCommand' = "init",
    lastDelivered' = List(),
  }

  action spawnWatcher(handlesSignal: bool, rewatchOnce: bool): bool = all {
    not(spawned),
    spawned' = true,
    handles' = handlesSignal,
    rewatch' = rewatchOnce,
    targetAlive' = targetAlive,
    watcher' = { ...Idle, alive: true },
    regBefore' = "none",
    lastCommand' = "spawnWatcher",
    lastDelivered' = List(),
  }

  action stepWith(updated: Watcher, cmd: str, targetUp: bool): bool = all {
    spawned' = spawned,
    handles' = handles,
    rewatch' = rewatch,
    targetAlive' = targetUp,
    watcher' = updated,
    regBefore' = watcher.reg,
    lastCommand' = cmd,
    lastDelivered' = updated.delivered.slice(watcher.delivered.length(), updated.delivered.length()),
  }

  action tell(cmd: str): bool = all {
    spawned,
    watcher.alive,
    stepWith(process(watcher, false, cmd, targetAlive, handles, rewatch), cmd, targetAlive),
  }

  action stopTarget = all {
    spawned,
    targetAlive,
    stepWith(process(watcher, true, "none", false, handles, rewatch), "stopTarget", false),
  }

  // The target stops while the watcher is busy, and `cmd` is queued behind
  // the notification before the watcher takes either.
  action stopTargetRacing(cmd: str): bool = all {
    spawned,
    targetAlive,
    watcher.alive,
    stepWith(process(watcher, true, cmd, false, handles, rewatch), cmd, false),
  }

  action step = any {
    nondet handlesSignal = Set(false, true).oneOf()
    nondet rewatchOnce = Set(false, true).oneOf()
    spawnWatcher(handlesSignal, rewatchOnce),
    nondet cmd = Set("watch", "watchA", "watchB", "unwatch").oneOf()
    tell(cmd),
    stopTarget,
    nondet cmd = Set("watch", "watchA", "watchB", "unwatch", "stopSelf").oneOf()
    stopTargetRacing(cmd),
  }

  // --- Invariants ---

  // A registration is never replaced by one with another message: it ends
  // first, or the watcher fails.
  val registrationNeverOverwritten: bool =
    not(watcher.alive) or regBefore == "none" or watcher.reg == "none" or watcher.reg == regBefore

  // Each registration yields at most one notification.
  val atMostOneNoticePerRegistration: bool = watcher.delivered.length() <= watcher.registrations

  // A cancelled notification, by `unwatch` or by the watcher stopping, is
  // never delivered.
  val cancelledNeverDelivered: bool =
    (lastCommand != "unwatch" and lastCommand != "stopSelf") or lastDelivered == List()

  // A plain `Terminated` the watcher does not handle stops it.
  val deathPactStops: bool = not(watcher.plainUnhandled) or not(watcher.alive)

  // A watcher that does not handle the signal never sees it.
  val unhandledSignalNeverDelivered: bool =
    handles or watcher.delivered.select(notice => notice == "terminated") == List()

  val invariant: bool =
    registrationNeverOverwritten and
    atMostOneNoticePerRegistration and
    cancelledNeverDelivered and
    deathPactStops and
    unhandledSignalNeverDelivered

  // --- Positive runs (replayed 1:1 in Rust MBT) ---

  run idempotentWatchTest =
    init
      .then(spawnWatcher(true, false))
      .then(tell("watch"))
      .then(tell("watch"))
      .then(stopTarget)

  run idempotentWatchWithTest =
    init
      .then(spawnWatcher(true, false))
      .then(tell("watchA"))
      .then(tell("watchA"))
      .then(stopTarget)

  run redefinitionFailsTest =
    init
      .then(spawnWatcher(true, false))
      .then(tell("watchA"))
      .then(tell("watchB"))

  run watchAfterWatchWithFailsTest =
    init
      .then(spawnWatcher(true, false))
      .then(tell("watchA"))
      .then(tell("watch"))

  run unwatchThenRedefineTest =
    init
      .then(spawnWatcher(true, false))
      .then(tell("watch"))
      .then(tell("unwatch"))
      .then(tell("watchB"))
      .then(stopTarget)

  run deathPactTest =
    init
      .then(spawnWatcher(false, false))
      .then(tell("watch"))
      .then(stopTarget)

  run watchWithNeedsNoHandlerTest =
    init
      .then(spawnWatcher(false, false))
      .then(tell("watchA"))
      .then(stopTarget)

  run unwatchCancelsInFlightTest =
    init
      .then(spawnWatcher(true, false))
      .then(tell("watchA"))
      .then(stopTargetRacing("unwatch"))
      .then(tell("watchB"))

  // The notification in flight is handled before the queued `watchB`,
  // which then registers anew on the dead target; the first queued message
  // is kept and the second `Terminated` is dropped
  // (`DeathWatch.scala:116-118`). Had `watchB` run first, the watcher would
  // have failed on the registration with another message.
  run rewatchInFlightKeepsFirstMessageTest =
    init
      .then(spawnWatcher(true, false))
      .then(tell("watchA"))
      .then(stopTargetRacing("watchB"))

  run stoppingWatcherGetsNothingTest =
    init
      .then(spawnWatcher(true, false))
      .then(tell("watch"))
      .then(stopTargetRacing("stopSelf"))

  run watchDeadTargetTest =
    init
      .then(spawnWatcher(true, false))
      .then(stopTarget)
      .then(tell("watchA"))
      .then(tell("watchB"))

  run rewatchFromHandlerTest =
    init
      .then(spawnWatcher(true, true))
      .then(tell("watch"))
      .then(stopTarget)

  // --- Negative-control mutants ---

  // A registration with another message replaces the first one.
  action bugRedefinitionOverwrites(cmd: str): bool = all {
    spawned,
    watcher.alive,
    watcher.reg != "none",
    watcher.reg != tagOf(cmd),
    stepWith({ ...watcher, reg: tagOf(cmd) }, cmd, targetAlive),
  }

  action bugRedefinitionOverwritesStep = any { step, bugRedefinitionOverwrites("watchB") }

  run bugRedefinitionOverwritesTest =
    init
      .then(spawnWatcher(true, false))
      .then(tell("watchA"))
      .then(bugRedefinitionOverwrites("watchB"))

  // `unwatch` drops the registration but not the notification in flight.
  action bugUnwatchKeepsInFlight = all {
    spawned,
    targetAlive,
    watcher.alive,
    val afterSystem = notified(watcher)
    stepWith(drain({ ...afterSystem, reg: "none" }, handles, rewatch), "unwatch", false),
  }

  action bugUnwatchKeepsInFlightStep = any { step, bugUnwatchKeepsInFlight }

  run bugUnwatchKeepsInFlightTest =
    init
      .then(spawnWatcher(true, false))
      .then(tell("watchA"))
      .then(bugUnwatchKeepsInFlight)

  // A stopping watcher still takes the notification queued before it stopped.
  action bugStoppingWatcherNotified = all {
    spawned,
    targetAlive,
    watcher.alive,
    val delivered = drain(notified(watcher), handles, rewatch)
    stepWith({ ...delivered, alive: false }, "stopSelf", false),
  }

  action bugStoppingWatcherNotifiedStep = any { step, bugStoppingWatcherNotified }

  run bugStoppingWatcherNotifiedTest =
    init
      .then(spawnWatcher(true, false))
      .then(tell("watch"))
      .then(bugStoppingWatcherNotified)

  // An unhandled `Terminated` is dropped as other unhandled signals are.
  action bugNoDeathPact = all {
    spawned,
    targetAlive,
    not(handles),
    val died = notified(watcher)
    stepWith({ ...died, queued: "none", tells: 0, plainUnhandled: died.queued == "plain" }, "stopTarget", false),
  }

  action bugNoDeathPactStep = any { step, bugNoDeathPact }

  run bugNoDeathPactTest =
    init
      .then(spawnWatcher(false, false))
      .then(tell("watch"))
      .then(bugNoDeathPact)
}
