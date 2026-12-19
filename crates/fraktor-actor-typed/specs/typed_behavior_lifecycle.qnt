// -*- mode: Bluespec; -*-
// spec-kind: interface
//
// How a typed actor starts, canonicalizes and stops its behavior (#2297).
// Written from the Pekko v2.0.0 sources alone:
//
// - `Behavior.scala:194-202` (`canonicalize`): `same` and `unhandled` keep
//   the current behavior; a deferred one is started.
// - `Behavior.scala:208-223` (`start`): runs the factories of nested
//   deferred behaviors until a non-deferred one comes out.
// - `Behavior.scala:250-253` (`validateAsInitial`): `same` and `unhandled`
//   are not allowed as the started initial behavior.
// - `Behavior.scala:289-322` (`interpret`): `ignore` handles a message as
//   `same`, `empty` answers `unhandled`, a receive's result is started.
// - `ActorAdapter.scala:165-182` (`next`): `unhandled` publishes the message
//   as unhandled, `stopped` composes the current behavior with the stop
//   behavior and stops the actor, anything else is canonicalized.
// - `ActorAdapter.scala:303-311` (`preStart`): a living initial behavior is
//   started and validated; one that is or becomes stopped stops the actor.
//   A throw there leaves the had as it was, still deferred.
// - `ActorAdapter.scala:329-339` (`postStop`) and `345-365`
//   (`ComposedStoppingBehavior`): `PostStop` goes to the behavior the actor
//   had, except a deferred one, which is never started on stop.
// - The typed default supervision stops a failed actor.
//
// The actor's message handler is a receive that counts what it handles and
// `PostStop`, and returns the behavior the message names. A started setup
// counts its factory call. Signals other than `PostStop` are not sent.
//
// The three Rust hazards each have a step: `spawn("setupPanic")` and
// `spawn("setupSame")` stop an actor whose behavior is still deferred, whose
// factory must not run again on stop; `send("stopped")` drops the running
// behavior only after it has had `PostStop`; and `send("setupTellSelf")`
// re-enters the actor from a factory that tells the actor a message.
module typed_behavior_lifecycle {
  type Actor = {
    phase: str,
    current: str,
    factoryCalls: int,
    postStops: int,
    handled: int,
    unhandled: int,
    selfTold: int,
  }

  var actor: Actor
  // Ghosts: the factory calls when the actor stopped, the behavior it
  // stopped from, and the messages it got while `empty`.
  var factoryAtStop: int
  var stoppedFrom: str
  var sentWhileEmpty: int

  pure val Unspawned: Actor = {
    phase: "unspawned",
    current: "none",
    factoryCalls: 0,
    postStops: 0,
    handled: 0,
    unhandled: 0,
    selfTold: 0,
  }

  // `postStop`: a deferred behavior gets nothing, a receive counts PostStop.
  pure def stop(a: Actor, had: str): Actor =
    { ...a, phase: "stopped", current: "stopped", postStops: a.postStops + (if (had == "receive") 1 else 0) }

  // Starts a behavior named by a message or a spawn from `had`, the
  // behavior the actor has. Returns the actor after `next` or the failure.
  pure def started(a: Actor, name: str, had: str, initial: bool): Actor =
    if (name == "receive" or name == "empty" or name == "ignore") { ...a, current: name }
    else if (name == "same" or name == "unhandled") {
      if (initial) stop(a, "deferred")
      else if (name == "unhandled") { ...a, unhandled: a.unhandled + 1 }
      else a
    }
    else if (name == "stopped") stop(a, had)
    else if (name == "setupReceive") { ...a, factoryCalls: a.factoryCalls + 1, current: "receive" }
    else if (name == "setupSetupReceive") { ...a, factoryCalls: a.factoryCalls + 2, current: "receive" }
    else if (name == "setupSame" or name == "setupUnhandled") {
      if (initial) stop({ ...a, factoryCalls: a.factoryCalls + 1 }, "deferred")
      else { ...a, factoryCalls: a.factoryCalls + 1 }
    }
    else if (name == "setupStopped") stop({ ...a, factoryCalls: a.factoryCalls + 1 }, had)
    else if (name == "setupPanic") stop({ ...a, factoryCalls: a.factoryCalls + 1 }, had)
    else if (name == "setupTellSelf")
      // The factory tells the actor a message that answers `same`; it is
      // handled after this one.
      { ...a, factoryCalls: a.factoryCalls + 1, current: "receive", selfTold: a.selfTold + 1, handled: a.handled + 1 }
    else a

  action init = all {
    actor' = Unspawned,
    factoryAtStop' = 0,
    stoppedFrom' = "none",
    sentWhileEmpty' = 0,
  }

  action become(updated: Actor, had: str, extraEmpty: int): bool = all {
    actor' = updated,
    factoryAtStop' = if (actor.phase != "stopped" and updated.phase == "stopped") updated.factoryCalls else factoryAtStop,
    stoppedFrom' = if (actor.phase != "stopped" and updated.phase == "stopped") had else stoppedFrom,
    sentWhileEmpty' = sentWhileEmpty + extraEmpty,
  }

  // The initial behavior; an initial `stopped` is never started.
  action spawn(initial: str): bool = all {
    actor.phase == "unspawned",
    val running = { ...actor, phase: "running" }
    if (initial == "stopped") become(stop(running, "stopped"), "stopped", 0)
    else become(started(running, initial, "deferred", true), "deferred", 0),
  }

  action send(result: str): bool = all {
    actor.phase == "running",
    if (actor.current == "receive")
      become(started({ ...actor, handled: actor.handled + 1 }, result, "receive", false), "receive", 0)
    else if (actor.current == "empty")
      become({ ...actor, unhandled: actor.unhandled + 1 }, "empty", 1)
    else
      become(actor, actor.current, 0),
  }

  action stopActor = all {
    actor.phase == "running",
    become(stop(actor, actor.current), actor.current, 0),
  }

  pure val Initials = Set(
    "receive", "empty", "ignore", "stopped", "setupReceive", "setupSetupReceive",
    "setupSame", "setupUnhandled", "setupStopped", "setupPanic"
  )

  pure val Nexts = Set(
    "same", "unhandled", "stopped", "empty", "ignore", "setupReceive",
    "setupSame", "setupStopped", "setupPanic", "setupTellSelf"
  )

  action step = any {
    nondet initial = Initials.oneOf()
    spawn(initial),
    nondet result = Nexts.oneOf()
    send(result),
    stopActor,
  }

  // --- Invariants ---

  // A running actor's behavior is canonical: never a marker or deferred.
  val runningIsCanonical: bool =
    actor.phase != "running" or Set("receive", "empty", "ignore").contains(actor.current)

  // No factory runs once the actor has stopped.
  val noFactoryAfterStop: bool = actor.phase != "stopped" or actor.factoryCalls == factoryAtStop

  // A receive the actor had when it stopped gets exactly one PostStop;
  // anything else gets none.
  val postStopOnlyForReceive: bool =
    actor.phase != "stopped" or actor.postStops == (if (stoppedFrom == "receive") 1 else 0)

  // Every message an `empty` behavior got was published as unhandled.
  val emptyPublishesUnhandled: bool = sentWhileEmpty <= actor.unhandled

  val invariant: bool =
    runningIsCanonical and
    noFactoryAfterStop and
    postStopOnlyForReceive and
    emptyPublishesUnhandled

  // --- Positive runs (replayed 1:1 in Rust MBT) ---

  run nestedSetupStartsOnceTest =
    init
      .then(spawn("setupSetupReceive"))
      .then(send("same"))
      .then(send("unhandled"))
      .then(stopActor)

  run initialSameRejectedTest =
    init.then(spawn("setupSame"))

  run initialUnhandledRejectedTest =
    init.then(spawn("setupUnhandled"))

  run initialStoppedTest =
    init.then(spawn("stopped"))

  run setupStoppedTest =
    init.then(spawn("setupStopped"))

  run factoryPanicLeavesDeferredTest =
    init.then(spawn("setupPanic"))

  run setupSameKeepsReceiveTest =
    init
      .then(spawn("receive"))
      .then(send("setupSame"))
      .then(send("setupReceive"))
      .then(send("stopped"))

  run emptyAndIgnoreTest =
    init
      .then(spawn("receive"))
      .then(send("empty"))
      .then(send("same"))
      .then(stopActor)

  run ignoreSwallowsTest =
    init
      .then(spawn("ignore"))
      .then(send("same"))
      .then(stopActor)

  run handlerFactoryPanicTest =
    init
      .then(spawn("setupReceive"))
      .then(send("setupPanic"))

  run handlerSetupStoppedTest =
    init
      .then(spawn("receive"))
      .then(send("setupStopped"))

  run factoryReentersTest =
    init
      .then(spawn("receive"))
      .then(send("setupTellSelf"))
      .then(send("ignore"))
      .then(stopActor)

  // --- Negative-control mutants ---

  // The stop of a deferred actor starts the behavior to give it PostStop.
  // A factory that throws at spawn is run again to give the deferred
  // behavior PostStop.
  action bugUndeferOnStop = all {
    actor.phase == "unspawned",
    actor' = { ...actor, phase: "stopped", current: "stopped", factoryCalls: 2 },
    factoryAtStop' = 1,
    stoppedFrom' = "deferred",
    sentWhileEmpty' = sentWhileEmpty,
  }

  action bugUndeferOnStopStep = any { step, bugUndeferOnStop }

  run bugUndeferOnStopTest =
    init.then(bugUndeferOnStop)

  // A setup that answers `same` is taken as the initial behavior.
  action bugInitialSameAccepted = all {
    actor.phase == "unspawned",
    become({ ...actor, phase: "running", current: "same", factoryCalls: 1 }, "deferred", 0),
  }

  action bugInitialSameAcceptedStep = any { step, bugInitialSameAccepted }

  run bugInitialSameAcceptedTest =
    init.then(bugInitialSameAccepted)

  // A handler's `stopped` drops the running behavior without PostStop.
  action bugStoppedSkipsPostStop = all {
    actor.phase == "running",
    actor.current == "receive",
    become({ ...actor, handled: actor.handled + 1, phase: "stopped", current: "stopped" }, "receive", 0),
  }

  action bugStoppedSkipsPostStopStep = any { step, bugStoppedSkipsPostStop }

  run bugStoppedSkipsPostStopTest =
    init
      .then(spawn("receive"))
      .then(bugStoppedSkipsPostStop)

  // `empty` swallows a message as `ignore` does.
  action bugEmptyIgnores = all {
    actor.phase == "running",
    actor.current == "empty",
    become(actor, "empty", 1),
  }

  action bugEmptyIgnoresStep = any { step, bugEmptyIgnores }

  run bugEmptyIgnoresTest =
    init
      .then(spawn("empty"))
      .then(bugEmptyIgnores)
}
