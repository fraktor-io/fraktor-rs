// SPDX-License-Identifier: Apache-2.0
// spec-kind: interface
//
// What a supervised typed actor does with the messages that wait for its
// backoff restart, and which behavior a failure among them signals.
//
// Apache Pekko v2.0.0, `actor-typed/src/main/scala/org/apache/pekko/actor/typed/internal`:
// - `Supervision.scala:282-296`: a message that arrives during the restart is stashed.
// - `Supervision.scala:396-423`: `restartCompleted` starts the behavior and hands
//   it the stash with `StashBuffer.unstashAll`.
// - `StashBufferImpl.scala:192-257`: an unhandled message is published, the
//   messages behind one that stops the actor go to the dead letters, as does the
//   whole stash of a behavior that starts as stopped, and a failure is wrapped in
//   an `UnstashException` with the behavior that took the message.
// - `Supervision.scala:78-79`: a supervisor matches the cause of that exception.
// - `Supervision.scala:418-422`, `ActorAdapter.scala:156-166`: `PreRestart` or
//   `PostStop` goes to the behavior of that exception, the outermost one when an
//   unstash fails inside another.
//
// - `StashBufferImpl.scala:211`, `Supervision.scala:78-79,105`,
//   `ActorAdapter.scala:156-166`: each unstash adds one layer to a failure, also
//   the hand-out of a restart. The supervisor and the adapter look below one
//   layer, so two layers hide the type from both.
// - `Supervision.scala:317-335`, `StashBufferImpl.scala:204-212`: the supervisor
//   sends `PreRestart` to the behavior of that exception itself, which has no
//   supervisor around it.
// - `Supervision.scala:346-355`: what `PreRestart` throws is only logged, and the
//   one restart goes on.
//
// Deliberate differences:
// - A restart takes one step here. fraktor and Pekko both hand the stash out in
//   one turn of the actor, so nothing can come between.
// - The stash never overflows here: `typed_supervision.qnt` covers `Dropped`.
//
// `rule` is "pekko" for the model. Every other value breaks one rule; the runs
// that start with its `init*` action show that `invariant` rejects it.
module restart_stash {
  pure val MaxSent = 5

  type Input = { id: int, kind: str }
  // `to` counts the behaviors of one start from 1; 0 is the behavior that a
  // behavior hands its own stash to, and -1 the one that 0 hands it to.
  type Sent = { name: str, to: int }
  // Where a message ended: "handled" by a behavior, also one that it made stop
  // or fail, "unhandled" when it was published as such, or "dead".
  type End = { id: int, at: str }
  type Turn = {
    behavior: int, outcome: str, ends: List[End],
    signals: List[Sent], asPekko: bool, rest: List[Input], lost: int, cause: str,
  }

  var rule: str
  var behavior: int
  var waiting: bool
  var stopped: bool
  var starts: int
  var sent: int
  var stash: List[Input]
  // One list, because each list that a turn may append to costs Apalache a merge
  // per message.
  var ends: List[End]
  var signals: List[Sent]
  // Whether every turn so far sent the signals of Pekko, no more and no fewer,
  // and gave the parent its cause.
  var asPekkoSoFar: bool
  // Messages that nothing accounts for.
  var lost: int
  // Whether a failure went past the supervisor.
  var escaped: bool
  // What the parent sees as the cause: "none", "failure" for the failure of the
  // behavior, "unstash" for the layer of an unstash, or "text".
  var cause: str

  action initWith(broken: str): bool = all {
    rule' = broken,
    behavior' = 1,
    waiting' = false,
    stopped' = false,
    starts' = 1,
    sent' = 0,
    stash' = [],
    ends' = [],
    signals' = [],
    asPekkoSoFar' = true,
    lost' = 0,
    escaped' = false,
    cause' = "none",
  }

  action init = initWith("pekko")
  action initDropsTheRest = initWith("dropsTheRest")
  action initSilentUnhandled = initWith("silentUnhandled")
  action initForgetsTheFailedBehavior = initWith("forgetsTheFailedBehavior")
  action initSignalsTheInnermost = initWith("signalsTheInnermost")
  action initLosesTheType = initWith("losesTheType")
  action initSeesEveryLayer = initWith("seesEveryLayer")
  action initKeepsTheLayer = initWith("keepsTheLayer")
  action initSignalsThroughTheSupervisor = initWith("signalsThroughTheSupervisor")

  def startTurn(first: int, outcome: str): Turn = {
    behavior: first, outcome: outcome, ends: ends,
    signals: signals, asPekko: asPekkoSoFar, rest: [], lost: lost, cause: cause,
  }

  // One input, from the mailbox or, when `replayed`, from the stash.
  // Each field is decided on its own: a choice between whole turns makes
  // Apalache merge every list once per kind of input.
  def take(turn: Turn, input: Input, replayed: bool): Turn =
    val current = turn.behavior
    val kind = input.kind
    val alive = turn.outcome == "alive"
    val declined = alive and kind == "decline"
    val published = declined and not(replayed and rule == "silentUnhandled")
    val taken = alive and kind != "decline"
    val deadLetter = turn.outcome == "stopped" and rule != "dropsTheRest"
    val waits = turn.outcome == "failed"
    val oneUnstash = kind == "nested" or kind == "untidy"
    val losesTheType = oneUnstash and rule == "losesTheType"
    // The supervisor names the type of every failure but that of "escape".
    val named = Set("fail", "nested", "untidy", "deep").contains(kind)
    val ownUnstash = oneUnstash or kind == "deep"
    val layers = (if (kind == "deep") 2 else if (oneUnstash) 1 else 0) + (if (replayed) 1 else 0)
    val hidden = layers > 1 and rule != "seesEveryLayer"
    val pekkoHandles = named and layers <= 1
    val handles = named and not(hidden) and not(losesTheType)
    // What Pekko signals. The actor's own behavior is the placeholder of the
    // restart while the stash is handed out, so a stop then signals no one.
    val signalsPekko = taken and (named or kind == "escape" or (kind == "stop" and not(replayed)))
    val pekko = {
      name: if (pekkoHandles) "PreRestart" else "PostStop",
      to: if (ownUnstash and not(replayed)) 0 else current,
    }
    // What `rule` makes of it.
    val signalled = signalsPekko and not(kind == "escape" and replayed and rule == "forgetsTheFailedBehavior")
    val told = {
      name: if (handles) "PreRestart" else "PostStop",
      to:
        if (ownUnstash and rule == "signalsTheInnermost") (if (kind == "deep") -1 else 0)
        else pekko.to,
    }
    val escapes = taken and (named or kind == "escape") and not(handles)
    val seen =
      if (losesTheType) "text"
      else if (hidden or (layers == 1 and rule == "keepsTheLayer")) "unstash"
      else "failure"
    // The `PreRestart` of an "untidy" message fails with a type that the
    // supervisor handles. A supervisor that gets that signal itself handles this
    // as a new failure, and signals again.
    val twice = kind == "untidy" and handles and rule == "signalsThroughTheSupervisor"
    val once = if (signalled) turn.signals.append(told) else turn.signals
    val asPekko = not(twice) and (not(signalsPekko) or (signalled and told == pekko)) and (not(escapes) or (seen == "unstash") == (layers > 1))
    {
      behavior: if (taken and kind == "become") current + 1 else current,
      // "failed" is a failure under the supervisor, "escaped" one past it.
      outcome:
        if (not(taken)) turn.outcome
        else if (kind == "stop") "stopped"
        else if (escapes) "escaped"
        else if (handles) "failed"
        else "alive",
      ends:
        if (taken or published or deadLetter)
          turn.ends.append({ id: input.id, at: if (taken) "handled" else if (published) "unhandled" else "dead" })
        else turn.ends,
      signals: if (twice) once.append(told) else once,
      asPekko: turn.asPekko and asPekko,
      rest: if (waits) turn.rest.append(input) else turn.rest,
      lost: if (taken or published or deadLetter or waits) turn.lost else turn.lost + 1,
      cause: if (escapes) seen else turn.cause,
    }

  action finish(turn: Turn): bool = all {
    rule' = rule,
    behavior' = turn.behavior,
    waiting' = (turn.outcome == "failed"),
    stopped' = (turn.outcome == "stopped" or turn.outcome == "escaped"),
    escaped' = (turn.outcome == "escaped"),
    stash' = turn.rest,
    ends' = turn.ends,
    signals' = turn.signals,
    asPekkoSoFar' = turn.asPekko,
    lost' = turn.lost,
    cause' = turn.cause,
  }

  action tell(kind: str): bool = all {
    not(stopped),
    sent < MaxSent,
    sent' = sent + 1,
    starts' = starts,
    val input = { id: sent + 1, kind: kind }
    if (waiting) all {
      stash' = stash.append(input),
      rule' = rule, behavior' = behavior, waiting' = waiting, stopped' = stopped, escaped' = escaped,
      ends' = ends, signals' = signals, asPekkoSoFar' = asPekkoSoFar,
      lost' = lost, cause' = cause,
    } else finish(take(startTurn(behavior, "alive"), input, false)),
  }

  action tellWork = tell("work")
  // The behavior moves on to another one.
  action tellBecome = tell("become")
  action tellDecline = tell("decline")
  action tellStop = tell("stop")
  // Fails with the type the supervisor handles.
  action tellFail = tell("fail")
  // Fails with another type.
  action tellEscape = tell("escape")
  // Unstashes into a behavior that fails with the type the supervisor handles.
  action tellNested = tell("nested")
  // Unstashes into a behavior that fails the same way, and whose `PreRestart`
  // fails with that type as well.
  action tellUntidy = tell("untidy")
  // Unstashes into a behavior that does the same as the one of `tellNested`.
  action tellDeep = tell("deep")

  action restartInto(outcome: str): bool = all {
    waiting,
    starts' = starts + 1,
    sent' = sent,
    finish(stash.foldl(startTurn(1, outcome), (turn, input) => take(turn, input, true))),
  }

  action restart = restartInto("alive")
  // The setup of the restarted behavior answers `stopped`, so nothing takes the
  // stash (`StashBufferImpl.scala:200-203`).
  action restartStopped = all {
    waiting,
    starts' = starts + 1,
    sent' = sent,
    val drops = rule == "dropsTheRest"
    val turn = startTurn(1, "stopped")
    finish(
      if (drops) turn.with("lost", lost + stash.length())
      else turn.with("ends", stash.foldl(ends, (all_, input) => all_.append({ id: input.id, at: "dead" })))
    )
  }

  action step = any {
    tellWork,
    tellBecome,
    tellDecline,
    tellStop,
    tellFail,
    tellEscape,
    tellNested,
    tellUntidy,
    tellDeep,
    restart,
    restartStopped,
  }

  // The messages that ended at `place`, in the order in which they did.
  def endedAt(place: str): List[int] =
    ends.foldl([], (ids, end) => if (end.at == place) ids.append(end.id) else ids)
  def handled: List[int] = endedAt("handled")
  def unhandled: List[int] = endedAt("unhandled")
  def dead: List[int] = endedAt("dead")

  // Every message is in one place: taken, published, stashed or lost.
  val everyMessageAccounted =
    sent == ends.length() + stash.length() + lost
  // Pekko loses the rest of the stash only when a failure goes past the
  // supervisor: nothing unstashes it then.
  val lostOnlyPastTheSupervisor = lost == 0 or escaped
  val stashOnlyWhileWaiting = waiting or stash.length() == 0
  val invariant = everyMessageAccounted and lostOnlyPastTheSupervisor and stashOnlyWhileWaiting and asPekkoSoFar

  // `StashSpec.scala:688-710` "deal with stop", for a restart.
  run stopSendsTheRestToDeadLettersTest =
    init.then(tellFail).then(tellWork).then(tellStop).then(tellWork).then(tellWork).then(restart)
      .expect(handled == [1, 2, 3] and dead == [4, 5] and stopped and invariant)

  run stoppedStartSendsTheStashToDeadLettersTest =
    init.then(tellFail).then(tellWork).then(tellDecline).then(restartStopped)
      .expect(handled == [1] and dead == [2, 3] and stopped and invariant)

  // `StashSpec.scala:636-671` "deal with unhandled the same way as normal
  // unhandled", for a restart.
  run unhandledIsPublishedTest =
    init.then(tellFail).then(tellDecline).then(tellWork).then(restart)
      .expect(unhandled == [2] and handled == [1, 3] and not(stopped) and invariant)

  // `SupervisionSpec.scala` "ensure unhandled message retention during unstash
  // exception": the messages behind the failure wait for the next restart.
  run failureKeepsTheRestTest =
    init.then(tellFail).then(tellBecome).then(tellFail).then(tellWork).then(restart)
      .expect(handled == [1, 2, 3] and stash.length() == 1 and signals[1] == { name: "PreRestart", to: 2 } and invariant)
      .then(restart)
      .expect(handled == [1, 2, 3, 4] and starts == 3 and behavior == 1 and invariant)

  run escapeSignalsTheFailedBehaviorTest =
    init.then(tellFail).then(tellBecome).then(tellEscape).then(tellWork).then(restart)
      .expect(signals[1] == { name: "PostStop", to: 2 } and stopped and lost == 1 and dead == [] and invariant)

  run nestedFailureTest =
    init.then(tellNested)
      .expect(waiting and signals == [{ name: "PreRestart", to: 0 }] and invariant)
      .then(tellBecome).then(tellNested).then(restart)
      .expect(stopped and cause == "unstash" and signals[1] == { name: "PostStop", to: 2 } and invariant)

  // One failure causes one `PreRestart` and one restart, also when that signal
  // fails (`Supervision.scala:346-355`).
  run failedPreRestartIsNoNewFailureTest =
    init.then(tellUntidy)
      .expect(waiting and signals == [{ name: "PreRestart", to: 0 }] and invariant)
      .then(tellWork).then(restart)
      .expect(handled == [1, 2] and starts == 2 and not(waiting) and signals.length() == 1 and invariant)

  // Inside the unstash of a restart the supervisor does not see the type, so no
  // `PreRestart` comes that could fail.
  run untidyFailureOfAStashedMessageTest =
    init.then(tellFail).then(tellUntidy).then(restart)
      .expect(stopped and cause == "unstash" and signals[1] == { name: "PostStop", to: 1 } and invariant)

  // The supervisor of a named type gives up on a failure two unstashes deep.
  run deepFailureTest =
    init.then(tellDeep)
      .expect(stopped and cause == "unstash" and signals == [{ name: "PostStop", to: 0 }] and invariant)

  run oneLayerShowsTheParentTheFailureTest =
    init.then(tellFail).then(tellEscape).then(restart).expect(stopped and cause == "failure" and invariant)

  // Negative controls: `invariant` rejects each broken rule.
  // Before the fix, a stop dropped the rest of the stash.
  run brokenDropsTheRestTest =
    initDropsTheRest.then(tellFail).then(tellStop).then(tellWork).then(restart)
      .expect(dead == [] and not(lostOnlyPastTheSupervisor) and not(invariant))

  run brokenDropsAStoppedStartTest =
    initDropsTheRest.then(tellFail).then(tellWork).then(restartStopped)
      .expect(dead == [] and not(lostOnlyPastTheSupervisor) and not(invariant))

  // Before the fix, no `UnhandledMessage` was published.
  run brokenSilentUnhandledTest =
    initSilentUnhandled.then(tellFail).then(tellDecline).then(restart)
      .expect(unhandled == [] and not(lostOnlyPastTheSupervisor) and not(invariant))

  // Before the fix, the failed behavior got no `PostStop`.
  run brokenForgetsTheFailedBehaviorTest =
    initForgetsTheFailedBehavior.then(tellFail).then(tellEscape).then(restart)
      .expect(signals.length() == 1 and not(asPekkoSoFar) and not(invariant))

  // Before the fix, the behavior of the inner unstash got `PreRestart`.
  run brokenSignalsTheInnermostTest =
    initSignalsTheInnermost.then(tellFail).then(tellNested).then(restart)
      .expect(signals[1] == { name: "PostStop", to: 0 } and not(asPekkoSoFar) and not(invariant))

  // Before the fix, `unstash_all` turned the failure into text.
  run brokenLosesTheTypeTest =
    initLosesTheType.then(tellNested)
      .expect(stopped and cause == "text" and not(asPekkoSoFar) and not(invariant))

  // Before #2441, the supervisor saw the type of a failure at any depth.
  run brokenSeesEveryLayerTest =
    initSeesEveryLayer.then(tellDeep).expect(waiting and not(asPekkoSoFar) and not(invariant))

  // The adapter hands the layer of a single unstash on to the parent.
  run brokenKeepsTheLayerTest =
    initKeepsTheLayer.then(tellFail).then(tellEscape).then(restart)
      .expect(cause == "unstash" and not(asPekkoSoFar) and not(invariant))

  // Before #3973, the supervisor sent `PreRestart` through itself.
  run brokenSignalsThroughTheSupervisorTest =
    initSignalsThroughTheSupervisor.then(tellUntidy)
      .expect(signals.length() == 2 and not(asPekkoSoFar) and not(invariant))
}
