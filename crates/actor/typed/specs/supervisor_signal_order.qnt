// spec-kind: interface
// How a supervisor that restarts with a backoff takes the signals of its own
// timers among the messages of its actor (#2492).
//
// Apache Pekko v2.0.0, `actor-typed/src/main/scala/org/apache/pekko/actor/typed/internal`:
// - `Supervision.scala:386,403`: `ScheduledRestart` and `ResetRestartCount` are
//   sent to the actor itself with `scheduleOnce`. The handle is dropped, so no
//   signal is ever cancelled.
// - `adapter/ActorAdapter.scala:117-118`: the actor takes a signal from its
//   mailbox as it takes a message.
// - `Supervision.scala:224-250`: `ScheduledRestart` starts the behavior again,
//   and `ResetRestartCount` resets the count only if no failure came between.
// - `Supervision.scala:282-296`: a message that comes during the backoff goes to
//   the stash, or is dropped when the stash is full.
// - `Supervision.scala:336-355,357-392,394-433`: a failure counts one restart up
//   to the limit, and a restart replays the stash.
// - `Supervision.scala:202-207`: a signal that finds the actor stopped is a
//   suppressed dead letter.
//
// Deliberate differences:
// - The backoff and the reset last one tick each, so that every timer ends at
//   the next tick, in the order in which the timers were set.
// - The stash holds one message and the supervisor restarts twice.
// - `stop` stops an actor whose mailbox is empty. A message in the stash of a
//   supervisor is then lost, as in Pekko.
//
// Rust-specific abnormal transitions checked for this model (#2254):
// - in-flight: `queueWork` and `queueFail` leave a message in the mailbox while
//   the timers end behind it.
// - un-run `Drop`: a signal that is not taken is published by the mailbox, not
//   by its drop.
// - re-entry: a timer sends to the mailbox and never calls the actor.
//
// Check size: every action is reachable from `init` in two steps, and the
// broken rules show after four and five; see `quint-verify/supervisor_signal_order.json`.
module supervisor_signal_order {
  type Input = { kind: str, id: int, count: int, order: int }

  type Actor = {
    restarts: int,
    restarting: bool,
    stash: List[Input],
    timers: List[Input],
    starts: int,
    stopped: bool,
    handled: List[int],
    dropped: List[int],
    dead: List[int],
    lost: int,
    suppressed: int,
    signals: int,
    set: int,
    last: int,
    overtaken: bool,
  }

  pure val STASH_CAPACITY = 1
  pure val MAX_RESTARTS = 2

  /// A rule that is broken on purpose, or "none".
  var broken: str
  var actor: Actor
  /// The messages that wait in the mailbox.
  var mailbox: List[Input]
  var sent: int
  /// How many inputs have entered the mailbox.
  var entered: int

  pure def setTimer(a: Actor, kind: str): Actor =
    { ...a, timers: a.timers.append({ kind: kind, id: 0, count: a.restarts, order: 0 }), set: a.set + 1 }

  pure def failed(rule: str, a: Actor): Actor =
    if (a.restarts >= MAX_RESTARTS) { ...a, stopped: true }
    else {
      val kept = if (rule == "cancelsReset") a.timers.select(t => t.kind != "reset") else a.timers
      setTimer({ ...a, timers: kept, restarts: a.restarts + 1, restarting: true }, "restart")
    }

  pure def handle(rule: str, a: Actor, input: Input): Actor = {
    val seen = { ...a, handled: a.handled.append(input.id) }
    if (input.kind == "fail") failed(rule, seen) else seen
  }

  // The reset is set before the behavior starts and takes the stash.
  pure def restart(rule: str, a: Actor): Actor = {
    val started = { ...setTimer(a, "reset"), restarting: false, stash: List(), starts: a.starts + 1 }
    if (a.stash == List()) started else handle(rule, started, a.stash[0])
  }

  pure def takeSignal(rule: str, a: Actor, input: Input): Actor =
    if (a.stopped) { ...a, suppressed: a.suppressed + 1 }
    else {
      val taken = { ...a, signals: a.signals + 1 }
      if (input.kind == "restart") restart(rule, taken)
      else if (input.count == a.restarts) { ...taken, restarts: 0 }
      else taken
    }

  pure def takeMessage(rule: str, a: Actor, input: Input): Actor =
    if (a.stopped) { ...a, dead: a.dead.append(input.id) }
    else if (not(a.restarting)) handle(rule, a, input)
    else if (a.stash.length() < STASH_CAPACITY) { ...a, stash: a.stash.append(input) }
    else { ...a, dropped: a.dropped.append(input.id) }

  pure def isSignal(input: Input): bool = input.kind == "restart" or input.kind == "reset"

  pure def take(rule: str, a: Actor, input: Input): Actor = {
    val after = if (isSignal(input)) takeSignal(rule, a, input) else takeMessage(rule, a, input)
    { ...after, last: input.order, overtaken: a.overtaken or input.order < a.last }
  }

  // The actor takes every input that waits.
  pure def takeAll(rule: str, a: Actor, inputs: List[Input]): Actor = {
    val ordered =
      if (rule == "signalsFirst") inputs.select(isSignal).concat(inputs.select(i => not(isSignal(i)))) else inputs
    ordered.foldl(a, (state, input) => take(rule, state, input))
  }

  action start(rule: str): bool = all {
    broken' = rule,
    actor' = {
      restarts: 0,
      restarting: false,
      stash: List(),
      timers: List(),
      starts: 1,
      stopped: false,
      handled: List(),
      dropped: List(),
      dead: List(),
      lost: 0,
      suppressed: 0,
      signals: 0,
      set: 0,
      last: 0,
      overtaken: false,
    },
    mailbox' = List(),
    sent' = 0,
    entered' = 0,
  }

  action init = start("none")

  // The signals of the timers overtake the messages that wait.
  action initSignalsFirst = start("signalsFirst")

  // A failure cancels the `ResetRestartCount` that was set before it.
  action initCancelsReset = start("cancelsReset")

  pure def message(kind: str, id: int, order: int): Input = { kind: kind, id: id, count: 0, order: order }

  // Sends a message and lets the actor take all that waits.
  action tell(kind: str): bool = all {
    broken' = broken,
    actor' = takeAll(broken, actor, mailbox.append(message(kind, sent + 1, entered + 1))),
    mailbox' = List(),
    sent' = sent + 1,
    entered' = entered + 1,
  }

  // Sends a message that waits until the next action that runs the actor. The
  // sender itself hands a message for a stopped actor to the dead letters
  // (`Mailboxes.scala:54-55`).
  action queue(kind: str): bool = {
    val input = message(kind, sent + 1, entered + 1)
    all {
      broken' = broken,
      actor' = if (actor.stopped) take(broken, actor, input) else actor,
      mailbox' = if (actor.stopped) mailbox else mailbox.append(input),
      sent' = sent + 1,
      entered' = entered + 1,
    }
  }

  action tellWork = tell("work")
  action tellFail = tell("fail")
  action queueWork = queue("work")
  action queueFail = queue("fail")

  // Every timer ends behind the messages that wait, and the actor runs.
  action tick = {
    val ended = actor.timers.indices().fold(List(), (signals, i) =>
      signals.append({ ...actor.timers[i], order: entered + signals.length() + 1 }))
    all {
      broken' = broken,
      actor' = takeAll(broken, { ...actor, timers: List() }, mailbox.concat(ended)),
      mailbox' = List(),
      sent' = sent,
      entered' = entered + ended.length(),
    }
  }

  action stop = all {
    not(actor.stopped),
    mailbox == List(),
    broken' = broken,
    actor' = { ...actor, stopped: true, restarting: false, stash: List(), lost: actor.stash.length() },
    mailbox' = mailbox,
    sent' = sent,
    entered' = entered,
  }

  action step = any { tellWork, tellFail, queueWork, queueFail, tick, stop }

  // The actor takes its inputs in the order in which they came.
  val inOrder = not(actor.overtaken)

  // Every timer that was set sends its signal, to the actor or to the dead letters.
  val noSignalIsCancelled = actor.set == actor.signals + actor.suppressed + actor.timers.length()

  val everyMessageIsAccountedFor =
    sent == mailbox.length() + actor.stash.length() + actor.handled.length() + actor.dropped.length()
      + actor.dead.length() + actor.lost

  val limited = and {
    actor.restarts <= MAX_RESTARTS,
    actor.stash.length() <= STASH_CAPACITY,
    actor.stash.length() > 0 implies actor.restarting,
  }

  val invariant = inOrder and noSignalIsCancelled and everyMessageIsAccountedFor and limited

  run aFullStashDropsTheMessageAheadOfTheRestartTest =
    init.then(tellFail).then(tellWork).then(queueWork).then(tick)
      .expect(actor.dropped == List(3) and actor.handled == List(1, 2) and actor.starts == 2 and invariant)

  run aFailureAheadOfTheResetCountsWithTheOldCountTest =
    init.then(tellFail).then(tick).then(tellFail).then(tick).then(queueFail).then(tick)
      .expect(actor.stopped and actor.starts == 3 and invariant)

  run aFailureBehindTheResetCountsFromZeroTest =
    init.then(tellFail).then(tick).then(tellFail).then(tick).then(tick).then(tellFail)
      .expect(not(actor.stopped) and actor.restarts == 1 and invariant)

  run aStopDuringTheBackoffLeavesBothSignalsTest =
    init.then(tellFail).then(tick).then(tellFail).then(stop).then(tick)
      .expect(actor.suppressed == 2 and invariant)

  run aStoppedActorQueuesNothingTest =
    init.then(stop).then(queueWork).expect(actor.dead == List(1) and mailbox == List() and invariant)

  run signalsFirstBreaksTheOrderTest =
    initSignalsFirst.then(tellFail).then(tellWork).then(queueWork).then(tick)
      .expect(actor.dropped == List() and not(inOrder))

  run cancelsResetLosesASignalTest =
    initCancelsReset.then(tellFail).then(tick).then(tellFail).then(stop).then(tick)
      .expect(actor.suppressed == 1 and not(noSignalIsCancelled))
}
