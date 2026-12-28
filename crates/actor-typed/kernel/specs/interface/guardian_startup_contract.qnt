// SPDX-License-Identifier: Apache-2.0
// spec-kind: interface
//
// How a typed system starts its guardian (#2720). The constructor of the system
// goes on while a dispatcher runs the guardian.
//
// Apache Pekko v2.0.0, below `org/apache/pekko/actor`:
// - `ActorRefProvider.scala:565-591`, `:620-627`: the guardian is created and
//   started before the default loggers and before the extensions.
// - `ActorSystem.scala:1090-1112`: an extension that is being loaded can send the
//   guardian messages, and it can terminate the system. If it fails, the
//   constructor terminates the system and throws.
// - `typed/ActorSystem.scala:299-325`: the guardian of a typed system runs
//   `GuardianStartupBehavior` and is sent `Start` when the system has started.
// - `typed/internal/adapter/GuardianStartupBehavior.scala:37-54`: that behavior
//   holds back every message. `Start` starts the behavior of the user, which first
//   gets what was held back, in its order.
// - `../dispatch/Mailbox.scala:262-294`: a run handles all system messages, `Create`
//   and `Terminate` among them, and then a message. What a mailbox still has when
//   its actor stops goes to the dead letters (354-368).
//
// Deliberate difference: Pekko's constructor throws while the guardian stops, and
// `fails` has the last run of the guardian in it. The drop of a system waits for that
// run. Nobody but a sender could come between the two, and what it sends goes to the
// dead letters either way.
//
// The model leaves out:
// - a throughput above 1, so a run handles one message;
// - a guardian that stops or fails by itself, and everything between the end of the
//   guardian and the end of the system, which `guardian_end.qnt` and
//   `custom_guardian.qnt` have;
// - the 1000 messages that the guardian holds back at most, for which
//   `guardian_startup_test.rs` has a test.
//
// `rule` is "pekko" for the model. Every other value breaks one rule; the runs
// that start with its `init*` action show that `invariant` rejects it.
module guardian_startup {
  pure val MAX_SENT = 3
  // What the constructor sends at last. The messages have the numbers from 1.
  pure val START = 0

  type Phase = Loading | Up | Failed

  var rule: str
  // The constructor loads the extensions, or it has returned a system, or thrown.
  var phase: Phase
  // How many messages the guardian was sent.
  var sent: int
  // The mailbox of the guardian, without `Terminate`, which is in it when `asked`
  // holds and the guardian has not stopped.
  var mailbox: List[int]
  var asked: bool
  var stopped: bool
  // The dispatcher has a run of the guardian.
  var ready: bool
  // What waits for `Start`. A guardian that stops before takes it along.
  var early: List[int]
  // The behavior of the user has started, and what it has handled.
  var started: bool
  var seen: List[int]
  // What the dead letters got.
  var dead: List[int]
  // The system has ended.
  var ended: bool

  // Whether a guardian with something in its mailbox gets a run.
  def isRun(isUp: bool, hasStopped: bool): bool =
    not(hasStopped) and (isUp or rule != "waitsForTheSystem")

  action initWith(broken: str): bool = all {
    rule' = broken,
    phase' = Loading,
    sent' = 0,
    mailbox' = [],
    asked' = false,
    stopped' = false,
    // `Create` is in the mailbox.
    ready' = (broken != "waitsForTheSystem"),
    early' = [],
    started' = false,
    seen' = [],
    dead' = [],
    ended' = false,
  }

  action init = initWith("pekko")
  action initWaitsForTheSystem = initWith("waitsForTheSystem")
  action initStartsAtOnce = initWith("startsAtOnce")
  action initForgetsTheEarly = initWith("forgetsTheEarly")
  action initPutsTheEarlyBehind = initWith("putsTheEarlyBehind")

  action keepsTheBehavior = all { early' = early, started' = started, seen' = seen, dead' = dead }

  // An extension sends the guardian a message, or later somebody else does.
  action tells = all {
    sent < MAX_SENT,
    not(stopped),
    sent' = sent + 1,
    mailbox' = mailbox.append(sent + 1),
    ready' = isRun(phase == Up, stopped),
    keepsTheBehavior,
    rule' = rule, phase' = phase, asked' = asked, stopped' = stopped, ended' = ended,
  }

  // The extensions are loaded, and the constructor returns the system.
  action starts = all {
    phase == Loading,
    phase' = Up,
    mailbox' = if (stopped) mailbox else mailbox.append(START),
    ready' = isRun(true, stopped),
    keepsTheBehavior,
    rule' = rule, sent' = sent, asked' = asked, stopped' = stopped, ended' = ended,
  }

  // The guardian handles `Terminate`, and the system ends with it.
  action stops(into: Phase): bool = all {
    phase' = into,
    asked' = true,
    stopped' = true,
    ready' = false,
    ended' = true,
    mailbox' = [],
    dead' = dead.concat(mailbox.select(message => message != START)),
    // `Create` comes first, if it is still there.
    started' = (started or rule == "startsAtOnce"),
    rule' = rule, sent' = sent, early' = early, seen' = seen,
  }

  // An extension fails. The constructor terminates the system and throws.
  action fails = all {
    phase == Loading,
    if (isRun(false, stopped)) stops(Failed)
    else all {
      phase' = Failed,
      asked' = true,
      keepsTheBehavior,
      rule' = rule, sent' = sent, mailbox' = mailbox, stopped' = stopped, ready' = ready, ended' = ended,
    },
  }

  // Somebody terminates the system. That can be an extension.
  action asks = all {
    not(asked),
    asked' = true,
    ready' = isRun(phase == Up, stopped),
    keepsTheBehavior,
    rule' = rule, phase' = phase, sent' = sent, mailbox' = mailbox, stopped' = stopped, ended' = ended,
  }

  // The guardian handles what comes next in its mailbox, if there is something. Its
  // first run also starts it.
  action handles = {
    val isMessage = mailbox.length() > 0 and mailbox.head() != START
    val isStart = mailbox.length() > 0 and not(isMessage)
    val startsNow = isStart or rule == "startsAtOnce"
    val rest = if (mailbox.length() > 0) mailbox.tail() else mailbox
    val left = if (isStart and rule == "putsTheEarlyBehind") rest.concat(early) else rest
    all {
      mailbox' = left,
      ready' = (left.length() > 0 and isRun(phase == Up, stopped)),
      started' = (started or startsNow),
      early' =
        if (isStart) []
        else if (isMessage and not(started or startsNow)) early.append(mailbox.head())
        else early,
      seen' =
        if (isStart and not(Set("forgetsTheEarly", "putsTheEarlyBehind").contains(rule))) seen.concat(early)
        else if (isMessage and (started or startsNow)) seen.append(mailbox.head())
        else seen,
      rule' = rule, phase' = phase, sent' = sent, asked' = asked, stopped' = stopped, dead' = dead, ended' = ended,
    }
  }

  // The dispatcher runs the guardian once.
  action runs = all { ready, if (asked) stops(phase) else handles }

  // Nothing is left to do.
  action over = all {
    phase != Loading,
    ended,
    keepsTheBehavior,
    rule' = rule, phase' = phase, sent' = sent, mailbox' = mailbox,
    asked' = asked, stopped' = stopped, ready' = ready, ended' = ended,
  }

  action step = any { tells, starts, fails, asks, runs, over }

  // The behavior of the user sees nothing of a start that goes on or that has failed.
  val startsWithItsSystem = started implies phase == Up

  // Every message is in one place, and none has overtaken another.
  val inOrder = {
    val messages = seen.concat(early).concat(dead).concat(mailbox.select(message => message != START))
    messages.length() == sent and messages.indices().forall(place => messages[place] == place + 1)
  }

  // A system that was terminated ends, because its guardian gets a run.
  val endsAtLast = asked implies ended or ready

  val invariant = and { startsWithItsSystem, inOrder, endsAtLast }

  // The extension that fails has sent a message. Nobody handles it.
  run failedStartEndsTheSystemTest = init
    .then(tells)
    .then(runs)
    .then(tells)
    .then(fails)
    .expect(ended and not(started) and early == [1] and dead == [2] and invariant)

  // What the extensions send comes before what is sent to the finished system.
  run earlyMessagesComeFirstTest = init
    .then(tells)
    .then(runs)
    .then(tells)
    .then(starts)
    .then(tells)
    .then(2.reps(_ => runs))
    .expect(started and seen == [1, 2])
    .then(runs)
    .expect(seen == [1, 2, 3] and not(ready) and invariant)

  // An extension terminates the system and does not fail. The constructor returns a
  // system that has ended.
  run terminatedWhileItStartsTest = init
    .then(tells)
    .then(asks)
    .then(runs)
    .expect(ended and dead == [1])
    .then(starts)
    .expect(phase == Up and not(started or ready) and invariant)

  run waitsForTheSystemTest = initWaitsForTheSystem.then(fails).expect(not(endsAtLast))

  run startsAtOnceTest = initStartsAtOnce.then(runs).expect(not(startsWithItsSystem))

  run forgetsTheEarlyTest = initForgetsTheEarly
    .then(tells)
    .then(starts)
    .then(2.reps(_ => runs))
    .expect(not(inOrder))

  run putsTheEarlyBehindTest = initPutsTheEarlyBehind
    .then(tells)
    .then(starts)
    .then(tells)
    .then(2.reps(_ => runs))
    .expect(not(inOrder))
}
