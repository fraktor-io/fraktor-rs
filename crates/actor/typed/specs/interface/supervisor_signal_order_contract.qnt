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
  type Input = { fails: bool, id: int, order: int }

  type Actor = {
    restarts: int,
    restarting: bool,
    // The stash holds a message, `stashed`.
    full: bool,
    stashed: Input,
    // The count that the timer of a `ResetRestartCount` carries, or `UNSET`.
    reset: int,
    // The timer of a `ScheduledRestart` is set.
    restart: bool,
    starts: int,
    stopped: bool,
    handled: Set[int],
    dropped: Set[int],
    dead: Set[int],
    lost: int,
    suppressed: int,
    signals: int,
    set: int,
    last: int,
    overtaken: bool,
  }

  pure val UNSET = -1
  pure val NOTHING: Input = { fails: false, id: 0, order: 0 }
  pure val MAX_RESTARTS = 2

  /// A rule that is broken on purpose, or "none".
  var broken: str
  var actor: Actor
  /// The messages that wait in the mailbox.
  var mailbox: List[Input]
  var sent: int
  /// How many inputs have entered the mailbox.
  var entered: int

  pure def failed(rule: str, a: Actor): Actor =
    if (a.restarts >= MAX_RESTARTS) { ...a, stopped: true }
    else {
      ...a,
      reset: if (rule == "cancelsReset") UNSET else a.reset,
      restarts: a.restarts + 1,
      restarting: true,
      restart: true,
      set: a.set + 1,
    }

  pure def handle(rule: str, a: Actor, input: Input): Actor = {
    val seen = { ...a, handled: a.handled.union(Set(input.id)) }
    if (input.fails) failed(rule, seen) else seen
  }

  // The reset is set before the behavior starts and takes the stash.
  pure def restart(rule: str, a: Actor): Actor = {
    val started =
      { ...a, reset: a.restarts, set: a.set + 1, restarting: false, full: false, stashed: NOTHING, starts: a.starts + 1 }
    if (a.full) handle(rule, started, a.stashed) else started
  }

  pure def takeMessage(rule: str, a: Actor, input: Input): Actor =
    if (a.stopped) { ...a, dead: a.dead.union(Set(input.id)) }
    else if (not(a.restarting)) handle(rule, a, input)
    else if (not(a.full)) { ...a, full: true, stashed: input }
    else { ...a, dropped: a.dropped.union(Set(input.id)) }

  /// Notes that the actor takes the input that came as number `order`.
  pure def note(a: Actor, order: int): Actor =
    { ...a, last: order, overtaken: a.overtaken or order < a.last }

  // The actor takes the messages that wait.
  pure def takeMessages(rule: str, a: Actor, inputs: List[Input]): Actor =
    inputs.foldl(a, (state, input) => takeMessage(rule, note(state, input.order), input))

  pure def takeReset(a: Actor, count: int, order: int): Actor = {
    val noted = note(a, order)
    if (a.stopped) { ...noted, suppressed: a.suppressed + 1 }
    else { ...noted, signals: a.signals + 1, restarts: if (count == a.restarts) 0 else a.restarts }
  }

  pure def takeRestart(rule: str, a: Actor, order: int): Actor = {
    val noted = note(a, order)
    if (a.stopped) { ...noted, suppressed: a.suppressed + 1 }
    else restart(rule, { ...noted, signals: a.signals + 1 })
  }

  // The actor takes the signals of the timers that `was` had set. A reset is
  // always set before the restart that ends in the same tick: no failure sets a
  // restart while another one is due.
  pure def takeSignals(rule: str, a: Actor, was: Actor, order: int): Actor = {
    val resets = was.reset != UNSET
    val afterReset = if (resets) takeReset(a, was.reset, order + 1) else a
    if (was.restart) takeRestart(rule, afterReset, order + (if (resets) 2 else 1)) else afterReset
  }

  pure def timersSet(a: Actor): int = (if (a.reset != UNSET) 1 else 0) + (if (a.restart) 1 else 0)

  action start(rule: str): bool = all {
    broken' = rule,
    actor' = {
      restarts: 0,
      restarting: false,
      full: false,
      stashed: NOTHING,
      reset: UNSET,
      restart: false,
      starts: 1,
      stopped: false,
      handled: Set(),
      dropped: Set(),
      dead: Set(),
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

  // Sends a message and lets the actor take all that waits.
  action tell(fails: bool): bool = all {
    broken' = broken,
    actor' = takeMessages(broken, actor, mailbox.append({ fails: fails, id: sent + 1, order: entered + 1 })),
    mailbox' = List(),
    sent' = sent + 1,
    entered' = entered + 1,
  }

  // Sends a message that waits until the next action that runs the actor. The
  // sender itself hands a message for a stopped actor to the dead letters
  // (`Mailboxes.scala:54-55`).
  action queue(fails: bool): bool = {
    val input = { fails: fails, id: sent + 1, order: entered + 1 }
    all {
      broken' = broken,
      actor' = if (actor.stopped) takeMessages(broken, actor, [input]) else actor,
      mailbox' = if (actor.stopped) mailbox else mailbox.append(input),
      sent' = sent + 1,
      entered' = entered + 1,
    }
  }

  action tellWork = tell(false)
  action tellFail = tell(true)
  action queueWork = queue(false)
  action queueFail = queue(true)

  // Every timer ends behind the messages that wait, and the actor runs.
  action tick = {
    val idle = { ...actor, reset: UNSET, restart: false }
    val early = if (broken == "signalsFirst") takeSignals(broken, idle, actor, entered) else idle
    val ran = takeMessages(broken, early, mailbox)
    all {
      broken' = broken,
      actor' = if (broken == "signalsFirst") ran else takeSignals(broken, ran, actor, entered),
      mailbox' = List(),
      sent' = sent,
      entered' = entered + timersSet(actor),
    }
  }

  action stop = all {
    not(actor.stopped),
    mailbox == List(),
    broken' = broken,
    actor' = {
      ...actor,
      stopped: true,
      restarting: false,
      full: false,
      stashed: NOTHING,
      lost: if (actor.full) 1 else 0,
    },
    mailbox' = mailbox,
    sent' = sent,
    entered' = entered,
  }

  action step = any { tellWork, tellFail, queueWork, queueFail, tick, stop }

  // The actor takes its inputs in the order in which they came.
  val inOrder = not(actor.overtaken)

  // Every timer that was set sends its signal, to the actor or to the dead letters.
  val noSignalIsCancelled = actor.set == actor.signals + actor.suppressed + timersSet(actor)

  val everyMessageIsAccountedFor =
    sent == mailbox.length() + (if (actor.full) 1 else 0) + actor.handled.size() + actor.dropped.size()
      + actor.dead.size() + actor.lost

  val limited = and {
    actor.restarts <= MAX_RESTARTS,
    actor.full implies actor.restarting,
    actor.restart implies (actor.restarting or actor.stopped),
  }

  val invariant = inOrder and noSignalIsCancelled and everyMessageIsAccountedFor and limited

  run aFullStashDropsTheMessageAheadOfTheRestartTest =
    init.then(tellFail).then(tellWork).then(queueWork).then(tick)
      .expect(actor.dropped == Set(3) and actor.handled == Set(1, 2) and actor.starts == 2 and invariant)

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
    init.then(stop).then(queueWork).expect(actor.dead == Set(1) and mailbox == List() and invariant)

  run signalsFirstBreaksTheOrderTest =
    initSignalsFirst.then(tellFail).then(tellWork).then(queueWork).then(tick)
      .expect(actor.dropped == Set() and not(inOrder))

  run cancelsResetLosesASignalTest =
    initCancelsReset.then(tellFail).then(tick).then(tellFail).then(stop).then(tick)
      .expect(actor.suppressed == 1 and not(noSignalIsCancelled))
}
