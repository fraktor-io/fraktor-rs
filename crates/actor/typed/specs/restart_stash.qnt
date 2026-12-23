// SPDX-License-Identifier: Apache-2.0
// spec-kind: interface
//
// What a supervised typed actor does with the messages that wait for its
// backoff restart, and which behavior a failure among them signals.
//
// Apache Pekko v2.0.0, `actor-typed/src/main/scala/org/apache/pekko/actor/typed/internal`:
// - `Supervision.scala:283-296`: a message that arrives during the restart is stashed.
// - `Supervision.scala:395-420`: `restartCompleted` starts the behavior and hands
//   it the stash with `StashBuffer.unstashAll`.
// - `StashBufferImpl.scala:211-279`: an unhandled message is published, the
//   messages behind one that stops the actor go to the dead letters, as does the
//   whole stash of a behavior that starts as stopped, and a failure is wrapped in
//   an `UnstashException` with the behavior that took the message.
// - `Supervision.scala:78-79`: a supervisor matches the cause of that exception.
// - `Supervision.scala:415-419`, `ActorAdapter.scala:156-166`: `PreRestart` or
//   `PostStop` goes to the behavior of that exception, the outermost one when an
//   unstash fails inside another.
//
// Deliberate differences:
// - Pekko unwraps one `UnstashException`. When a message that the supervisor
//   hands out fails inside an unstash of its own, two are nested, and a
//   supervisor of a named type no longer sees the type and gives up. Here the
//   supervisor sees the type at any depth, because fraktor carries the failure
//   itself and no wrapper (`docs/pekko-differences/2415-nested-unstash-failure-type.yaml`).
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
  // behavior hands its own stash to.
  type Sent = { name: str, to: int }
  type Turn = {
    behavior: int, outcome: str, handled: List[int], unhandled: List[int], dead: List[int],
    signals: List[Sent], expected: List[Sent], rest: List[Input], lost: int,
  }

  var rule: str
  var behavior: int
  var waiting: bool
  var stopped: bool
  var starts: int
  var sent: int
  var stash: List[Input]
  // Every message a behavior took, also one that made it stop or fail.
  var handled: List[int]
  var unhandled: List[int]
  var dead: List[int]
  var signals: List[Sent]
  // The signals of Pekko, whatever `rule` breaks.
  var expected: List[Sent]
  // Messages that nothing accounts for.
  var lost: int
  // Whether a failure went past the supervisor.
  var escaped: bool

  action initWith(broken: str): bool = all {
    rule' = broken,
    behavior' = 1,
    waiting' = false,
    stopped' = false,
    starts' = 1,
    sent' = 0,
    stash' = [],
    handled' = [],
    unhandled' = [],
    dead' = [],
    signals' = [],
    expected' = [],
    lost' = 0,
    escaped' = false,
  }

  action init = initWith("pekko")
  action initDropsTheRest = initWith("dropsTheRest")
  action initSilentUnhandled = initWith("silentUnhandled")
  action initForgetsTheFailedBehavior = initWith("forgetsTheFailedBehavior")
  action initSignalsTheInnermost = initWith("signalsTheInnermost")
  action initLosesTheType = initWith("losesTheType")

  def startTurn(first: int, outcome: str): Turn = {
    behavior: first, outcome: outcome, handled: handled, unhandled: unhandled, dead: dead,
    signals: signals, expected: expected, rest: [], lost: lost,
  }

  // A behavior takes `input` and fails: `outcome` is "failed" under the
  // supervisor and "escaped" past it.
  def failTurn(turn: Turn, input: Input, outcome: str, name: str, target: int, pekko: Sent): Turn = {
    ...turn,
    outcome: outcome,
    handled: turn.handled.append(input.id),
    signals: turn.signals.append({ name: name, to: target }),
    expected: turn.expected.append(pekko),
  }

  // One input, from the mailbox or, when `replayed`, from the stash.
  def take(turn: Turn, input: Input, replayed: bool): Turn =
    val current = turn.behavior
    if (turn.outcome == "stopped")
      if (rule == "dropsTheRest") { ...turn, lost: turn.lost + 1 } else { ...turn, dead: turn.dead.append(input.id) }
    else if (turn.outcome == "failed") { ...turn, rest: turn.rest.append(input) }
    else if (turn.outcome == "escaped") { ...turn, lost: turn.lost + 1 }
    else if (input.kind == "decline")
      if (replayed and rule == "silentUnhandled") { ...turn, lost: turn.lost + 1 }
      else { ...turn, unhandled: turn.unhandled.append(input.id) }
    else if (input.kind == "become") { ...turn, behavior: current + 1, handled: turn.handled.append(input.id) }
    else if (input.kind == "stop")
      // The actor's own behavior is the placeholder of the restart while the
      // stash is handed out, so a stop then signals no one.
      val ends = if (replayed) [] else [{ name: "PostStop", to: current }]
      {
        ...turn, outcome: "stopped", handled: turn.handled.append(input.id),
        signals: turn.signals.concat(ends), expected: turn.expected.concat(ends),
      }
    else if (input.kind == "fail")
      failTurn(turn, input, "failed", "PreRestart", current, { name: "PreRestart", to: current })
    else if (input.kind == "escape")
      val told = failTurn(turn, input, "escaped", "PostStop", current, { name: "PostStop", to: current })
      if (replayed and rule == "forgetsTheFailedBehavior") { ...told, signals: turn.signals } else told
    else if (input.kind == "nested")
      val pekko = { name: "PreRestart", to: if (replayed) current else 0 }
      if (rule == "losesTheType") failTurn(turn, input, "escaped", "PostStop", pekko.to, pekko)
      else if (rule == "signalsTheInnermost") failTurn(turn, input, "failed", "PreRestart", 0, pekko)
      else failTurn(turn, input, "failed", "PreRestart", pekko.to, pekko)
    else { ...turn, handled: turn.handled.append(input.id) }

  action finish(turn: Turn): bool = all {
    rule' = rule,
    behavior' = turn.behavior,
    waiting' = (turn.outcome == "failed"),
    stopped' = (turn.outcome == "stopped" or turn.outcome == "escaped"),
    escaped' = (turn.outcome == "escaped"),
    stash' = turn.rest,
    handled' = turn.handled,
    unhandled' = turn.unhandled,
    dead' = turn.dead,
    signals' = turn.signals,
    expected' = turn.expected,
    lost' = turn.lost,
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
      handled' = handled, unhandled' = unhandled, dead' = dead, signals' = signals, expected' = expected,
      lost' = lost,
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

  action restartInto(outcome: str): bool = all {
    waiting,
    starts' = starts + 1,
    sent' = sent,
    finish(stash.foldl(startTurn(1, outcome), (turn, input) => take(turn, input, true))),
  }

  action restart = restartInto("alive")
  // The setup of the restarted behavior answers `stopped`.
  action restartStopped = restartInto("stopped")

  action step = any {
    tellWork,
    tellBecome,
    tellDecline,
    tellStop,
    tellFail,
    tellEscape,
    tellNested,
    restart,
    restartStopped,
  }

  // Every message is in one place: taken, published, stashed or lost.
  val everyMessageAccounted =
    sent == handled.length() + unhandled.length() + dead.length() + stash.length() + lost
  // Pekko loses the rest of the stash only when a failure goes past the
  // supervisor: nothing unstashes it then.
  val lostOnlyPastTheSupervisor = lost == 0 or escaped
  val stashOnlyWhileWaiting = waiting or stash.length() == 0
  val signalsAsPekko = signals == expected
  val invariant = everyMessageAccounted and lostOnlyPastTheSupervisor and stashOnlyWhileWaiting and signalsAsPekko

  // `StashSpec.scala:688-713` "deal with stop", for a restart.
  run stopSendsTheRestToDeadLettersTest =
    init.then(tellFail).then(tellWork).then(tellStop).then(tellWork).then(tellWork).then(restart)
      .expect(handled == [1, 2, 3] and dead == [4, 5] and stopped and invariant)

  run stoppedStartSendsTheStashToDeadLettersTest =
    init.then(tellFail).then(tellWork).then(tellDecline).then(restartStopped)
      .expect(handled == [1] and dead == [2, 3] and stopped and invariant)

  // `StashSpec.scala:636-673` "deal with unhandled the same way as normal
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
      .expect(waiting and signals[1] == { name: "PreRestart", to: 2 } and invariant)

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
      .expect(signals.length() == 1 and not(signalsAsPekko) and not(invariant))

  // Before the fix, the behavior of the inner unstash got `PreRestart`.
  run brokenSignalsTheInnermostTest =
    initSignalsTheInnermost.then(tellFail).then(tellNested).then(restart)
      .expect(signals[1] == { name: "PreRestart", to: 0 } and not(signalsAsPekko) and not(invariant))

  // Before the fix, `unstash_all` turned the failure into text.
  run brokenLosesTheTypeTest =
    initLosesTheType.then(tellNested)
      .expect(stopped and not(signalsAsPekko) and not(invariant))
}
