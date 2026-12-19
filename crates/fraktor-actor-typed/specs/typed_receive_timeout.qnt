// -*- mode: Bluespec; -*-
// spec-kind: interface
//
// The receive timeout of a typed actor (#2625): the message its behavior
// sets, and what the actor does with each classic `ReceiveTimeout`. Written
// from the Pekko v2.0.0 sources and tests alone:
//
// - `scaladsl/ActorContext.scala:204-221`: `setReceiveTimeout(timeout, msg)`
//   sends `msg` once no message came for `timeout`, starting anew with each
//   received message, until `cancelReceiveTimeout`.
// - `ActorContextAdapter.scala:126-137`: `setReceiveTimeout` keeps the
//   message in `receiveTimeoutMsg` and sets the classic timeout;
//   `cancelReceiveTimeout` clears the message and turns the classic timeout
//   off.
// - `ActorAdapter.scala:102-107`: a classic `ReceiveTimeout` hands the
//   message kept *now* to the behavior, and is dropped when none is kept: a
//   timeout already queued when the behavior cancelled cannot be taken back
//   (#3084, `CancelReceiveTimeoutSpec.scala:56-104`).
// - `dungeon/ReceiveTimeout.scala`: the classic timeout is rescheduled after
//   each message that influences it, the `ReceiveTimeout` among them, so it
//   comes again after each period. Its timing, cancellation and
//   rescheduling are modelled in `crates/fraktor-actor/specs/receive_timeout.qnt`;
//   here a timeout is armed exactly while a message is kept.
// - `ActorContextSpec.scala:578-622`: a small timeout is delivered, and a
//   large one does not hold up other messages.
//
// `deadline` is the timeout passing while the actor is idle.
// `deadlineRacing(cmd)` is the timeout passing while `cmd` waits in the
// mailbox, so the `ReceiveTimeout` is queued behind it. `staleTimeout` is a
// classic `ReceiveTimeout` sent to the actor from outside, as the Spec sends
// one. The three Rust hazards each have a run: a `ReceiveTimeout` in flight
// behind a `cancel` (dropped when handled), the actor stopping with a
// `ReceiveTimeout` still queued (never delivered), and a behavior that
// cancels its timeout from the handler of the timeout message (re-entry
// into the context during the delivery).
module typed_receive_timeout {
  var spawned: bool
  var alive: bool
  // Whether the behavior cancels its timeout when it handles the timeout
  // message.
  var cancelsOnTimeout: bool
  // The message the behavior set last, "none" when none is kept.
  var kept: str
  // The timeout messages the behavior handled, in order.
  var delivered: List[str]
  // The command of the last step, the message kept when the last step
  // handled a `ReceiveTimeout`, and what the last step delivered.
  var lastCommand: str
  var keptWhenHandled: str
  var lastDelivered: List[str]

  pure val Commands: Set[str] = Set("setA", "setB", "cancel", "ping", "stop")

  // `setReceiveTimeout` and `cancelReceiveTimeout` on the message kept.
  pure def afterCommand(message: str, cmd: str): str =
    if (cmd == "setA") "a"
    else if (cmd == "setB") "b"
    else if (cmd == "cancel") "none"
    else message

  // What a classic `ReceiveTimeout` hands to the behavior.
  pure def handed(message: str): List[str] =
    if (message == "none") List() else List(message)

  // The message kept once the behavior handled what `handed` gave it.
  pure def afterHandling(message: str, cancels: bool): str =
    if (cancels and message != "none") "none" else message

  action init = all {
    spawned' = false,
    alive' = false,
    cancelsOnTimeout' = false,
    kept' = "none",
    delivered' = List(),
    lastCommand' = "init",
    keptWhenHandled' = "none",
    lastDelivered' = List(),
  }

  action spawnActor(cancels: bool): bool = all {
    not(spawned),
    spawned' = true,
    alive' = true,
    cancelsOnTimeout' = cancels,
    kept' = "none",
    delivered' = List(),
    lastCommand' = "spawnActor",
    keptWhenHandled' = "none",
    lastDelivered' = List(),
  }

  // One step that leaves `message` kept after the commands ahead of a
  // `ReceiveTimeout`, which hands `handedNow` to the behavior.
  action stepWith(cmd: str, message: str, handedNow: List[str], stillAlive: bool): bool = all {
    spawned' = spawned,
    alive' = stillAlive,
    cancelsOnTimeout' = cancelsOnTimeout,
    kept' = afterHandling(message, cancelsOnTimeout and handedNow != List()),
    delivered' = delivered.concat(handedNow),
    lastCommand' = cmd,
    keptWhenHandled' = message,
    lastDelivered' = handedNow,
  }

  action command(cmd: str): bool = all {
    spawned,
    alive,
    stepWith(cmd, afterCommand(kept, cmd), List(), cmd != "stop"),
  }

  // The timeout passes while the actor is idle; an armed timeout queues a
  // `ReceiveTimeout`, which the actor handles at once.
  action deadline = all {
    spawned,
    alive,
    kept != "none",
    stepWith("deadline", kept, handed(kept), true),
  }

  // The timeout passes while `cmd` waits in the mailbox: the `ReceiveTimeout`
  // is queued behind `cmd` and reads the message kept once `cmd` ran.
  action deadlineRacing(cmd: str): bool = all {
    spawned,
    alive,
    kept != "none",
    val updated = afterCommand(kept, cmd)
    if (cmd == "stop") stepWith(cmd, updated, List(), false)
    else stepWith(cmd, updated, handed(updated), true),
  }

  // A classic `ReceiveTimeout` sent to the actor from outside.
  action staleTimeout = all {
    spawned,
    alive,
    stepWith("staleTimeout", kept, handed(kept), true),
  }

  action step = any {
    nondet cancels = Set(false, true).oneOf()
    spawnActor(cancels),
    nondet cmd = Commands.oneOf()
    command(cmd),
    deadline,
    nondet cmd = Commands.oneOf()
    deadlineRacing(cmd),
    staleTimeout,
  }

  // --- Invariants ---

  // A `ReceiveTimeout` hands over the message kept when it is handled, not
  // the one kept when the timeout passed.
  val handsTheMessageKeptWhenHandled: bool =
    lastDelivered.foldl(true, (ok, message) => ok and message == keptWhenHandled)

  // Nothing is delivered in the step that cancels the timeout, also when a
  // `ReceiveTimeout` was already queued behind the cancel.
  val cancelledDeliversNothing: bool = lastCommand != "cancel" or lastDelivered == List()

  // An actor that stops with a `ReceiveTimeout` queued never handles it.
  val stoppedDeliversNothing: bool = lastCommand != "stop" or lastDelivered == List()

  // A behavior that cancels from its timeout handler keeps no message.
  val cancelFromHandlerKeepsNothing: bool =
    not(cancelsOnTimeout) or lastDelivered == List() or kept == "none"

  val invariant: bool =
    handsTheMessageKeptWhenHandled and
    cancelledDeliversNothing and
    stoppedDeliversNothing and
    cancelFromHandlerKeepsNothing

  // --- Runs (replayed 1:1 in Rust MBT) ---

  // `set small receive timeout` (`ActorContextSpec.scala:578-595`).
  run setThenDeadlineTest =
    init
      .then(spawnActor(false))
      .then(command("setA"))
      .then(deadline)

  run repeatsAfterEachPeriodTest =
    init
      .then(spawnActor(false))
      .then(command("setA"))
      .then(deadline)
      .then(deadline)

  run otherMessageThenDeadlineTest =
    init
      .then(spawnActor(false))
      .then(command("setA"))
      .then(command("ping"))
      .then(deadline)

  run setAgainReplacesMessageTest =
    init
      .then(spawnActor(false))
      .then(command("setA"))
      .then(command("setB"))
      .then(deadline)

  run cancelThenNothingTest =
    init
      .then(spawnActor(false))
      .then(command("setA"))
      .then(command("cancel"))
      .then(command("ping"))

  // `CancelReceiveTimeoutSpec.scala:60-104`: a `ReceiveTimeout` sent after
  // the timeout was set and cancelled is dropped, and the actor answers.
  run staleAfterCancelTest =
    init
      .then(spawnActor(false))
      .then(command("setA"))
      .then(command("cancel"))
      .then(staleTimeout)
      .then(command("ping"))

  run staleWithoutTimeoutTest =
    init
      .then(spawnActor(false))
      .then(staleTimeout)

  run cancelRacingDeadlineTest =
    init
      .then(spawnActor(false))
      .then(command("setA"))
      .then(deadlineRacing("cancel"))

  run setRacingDeadlineTest =
    init
      .then(spawnActor(false))
      .then(command("setA"))
      .then(deadlineRacing("setB"))

  run pingRacingDeadlineTest =
    init
      .then(spawnActor(false))
      .then(command("setA"))
      .then(deadlineRacing("ping"))

  run stopRacingDeadlineTest =
    init
      .then(spawnActor(false))
      .then(command("setA"))
      .then(deadlineRacing("stop"))

  run cancelFromHandlerTest =
    init
      .then(spawnActor(true))
      .then(command("setA"))
      .then(deadline)
      .then(staleTimeout)
}
