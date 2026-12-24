// SPDX-License-Identifier: Apache-2.0
// spec-kind: interface
//
// How a typed system ends when its guardian stops by itself (#2722). The guardian
// talks to a listener before, which is an actor below `/system`.
//
// Apache Pekko v2.0.0, below `org/apache/pekko/actor`:
// - `typed/internal/adapter/GuardianStartupBehavior.scala:57-90`: a message that stops
//   the guardian also terminates the system. That runs the coordinated shutdown
//   (`ActorSystem.scala:1118-1135`).
// - `typed/internal/Supervision.scala:162-171`, `typed/ActorSystem.scala:318-319`,
//   `typed/internal/adapter/ActorAdapter.scala:168-186`: so does a failure after which
//   its supervisor stops the guardian. `/` does not see that failure.
// - `ActorRefProvider.scala:345-377`, `:620-627`: `/system` watches `/user`. It takes the
//   end of `/user` as a message, and only then stops the actors below it.
// - `../dispatch/Mailbox.scala:262-294`: a run handles `Terminate` before any message. What
//   a mailbox still has when its actor stops goes to the dead letters (354-368).
//
// Deliberate differences, which nobody can see:
// - The coordinated shutdown is one step, on the thread that terminates the system.
//   Pekko runs it on the internal dispatcher.
// - The run that ends the guardian also does the part of `/system` if no work is left.
//   Nothing can come before that part then.
//
// The model leaves out:
// - the start of the guardian, which `guardian_startup.qnt` has;
// - a throughput above 1, so a run handles one message;
// - termination hooks, and other actors below `/system`. The system ends with the listener.
//
// `rule` is "pekko" for the model. Every other value breaks one rule; the runs
// that start with its `init*` action show that `invariant` rejects it.
module guardian_end {
  pure val MAX_SENT = 3
  // The guardian says a word to the listener, or stops, or does both. It can also fail
  // after a word, and its supervisor stops it.
  pure val MESSAGES = Set("word", "lastWord", "failure", "stop")

  var rule: str
  // How many messages the guardian was sent.
  var sent: int
  var mailbox: List[str]
  // Somebody else has terminated the system. The guardian takes `Terminate` next.
  var asked: bool
  var stopped: bool
  // The words that wait for the listener, and those that it has heard. A listener that
  // stops does not hear what still waits.
  var words: List[int]
  var heard: List[int]
  // The end of `/user` waits for `/system`.
  var told: bool
  // The listener was asked to stop.
  var closing: bool
  // A thread took the end of `/user` to `/system` before another one ran the listener.
  var overtaken: bool
  // The coordinated shutdown has run.
  var shutDown: bool
  // `/` has seen a failure.
  var failed: bool
  var ended: bool

  action initWith(broken: str): bool = all {
    rule' = broken,
    sent' = 0,
    mailbox' = [],
    asked' = false,
    stopped' = false,
    words' = [],
    heard' = [],
    told' = false,
    closing' = false,
    overtaken' = false,
    shutDown' = false,
    failed' = false,
    ended' = false,
  }

  action init = initWith("pekko")
  action initOnlyStops = initWith("onlyStops")
  action initRethrows = initWith("rethrows")
  action initTakesNoTurn = initWith("takesNoTurn")

  action tells(message: str): bool = all {
    sent < MAX_SENT,
    not(asked or stopped),
    sent' = sent + 1,
    mailbox' = mailbox.append(message),
    rule' = rule, asked' = asked, stopped' = stopped, words' = words, heard' = heard, told' = told,
    closing' = closing, overtaken' = overtaken, shutDown' = shutDown, failed' = failed, ended' = ended,
  }

  action asks = all {
    not(asked or stopped),
    asked' = true,
    shutDown' = true,
    rule' = rule, sent' = sent, mailbox' = mailbox, stopped' = stopped, words' = words, heard' = heard,
    told' = told, closing' = closing, overtaken' = overtaken, failed' = failed, ended' = ended,
  }

  action runsGuardian = {
    val message = if (asked or mailbox.length() == 0) "terminate" else mailbox.head()
    val speaks = Set("word", "lastWord", "failure").contains(message)
    val stops = message != "word"
    all {
      not(stopped),
      asked or mailbox.length() > 0,
      mailbox' = if (stops) [] else mailbox.tail(),
      stopped' = stops,
      words' = if (speaks) words.append(heard.length() + words.length() + 1) else words,
      told' = (stops and rule != "takesNoTurn"),
      closing' = (stops and rule == "takesNoTurn"),
      shutDown' = (asked or (stops and rule != "onlyStops")),
      failed' = (message == "failure" and rule == "rethrows"),
      rule' = rule, sent' = sent, asked' = asked, heard' = heard, overtaken' = overtaken, ended' = ended,
    }
  }

  // `/system` takes the end of `/user` and asks the listener to stop.
  action runsSystem = all {
    told,
    told' = false,
    closing' = true,
    overtaken' = (words.length() > 0),
    rule' = rule, sent' = sent, mailbox' = mailbox, asked' = asked, stopped' = stopped, words' = words,
    heard' = heard, shutDown' = shutDown, failed' = failed, ended' = ended,
  }

  action runsListener = all {
    not(ended),
    closing or words.length() > 0,
    if (closing) all { words' = words, heard' = heard }
    else all { words' = words.tail(), heard' = heard.append(words.head()) },
    ended' = closing,
    rule' = rule, sent' = sent, mailbox' = mailbox, asked' = asked, stopped' = stopped, told' = told,
    closing' = closing, overtaken' = overtaken, shutDown' = shutDown, failed' = failed,
  }

  // Nothing is left to do.
  action over = all {
    ended,
    rule' = rule, sent' = sent, mailbox' = mailbox, asked' = asked, stopped' = stopped, words' = words,
    heard' = heard, told' = told, closing' = closing, overtaken' = overtaken, shutDown' = shutDown,
    failed' = failed, ended' = ended,
  }

  action step = any {
    { nondet message = oneOf(MESSAGES) tells(message) },
    asks,
    runsGuardian,
    runsSystem,
    runsListener,
    over,
  }

  val endsWithAShutdown = stopped implies shutDown

  val endsWithoutAFailure = not(failed)

  // The listener misses a word only if two threads were at work, and the one that ran
  // `/system` was faster.
  val hearsTheLastWord = (ended and words.length() > 0) implies overtaken

  val endsAtLast = stopped implies ended or told or closing

  val invariant = and { endsWithAShutdown, endsWithoutAFailure, hearsTheLastWord, endsAtLast }

  run guardianStopsTest = init
    .then(tells("word"))
    .then(tells("lastWord"))
    .then(2.reps(_ => runsGuardian))
    .expect(stopped and shutDown and not(closing))
    .then(2.reps(_ => runsListener))
    .then(runsSystem)
    .then(runsListener)
    .expect(ended and heard == [1, 2] and invariant)

  run supervisorStopsTheGuardianTest = init
    .then(tells("failure"))
    .then(runsGuardian)
    .then(runsListener)
    .then(runsSystem)
    .then(runsListener)
    .expect(ended and heard == [1] and shutDown and not(failed) and invariant)

  // The guardian does not get to what waits behind `Terminate`.
  run somebodyElseTerminatesTest = init
    .then(tells("lastWord"))
    .then(asks)
    .then(runsGuardian)
    .then(runsSystem)
    .then(runsListener)
    .expect(ended and heard == [] and words == [] and invariant)

  // Another thread is faster than the one that runs the listener.
  run systemOvertakesTheListenerTest = init
    .then(tells("lastWord"))
    .then(runsGuardian)
    .then(runsSystem)
    .then(runsListener)
    .expect(ended and heard == [] and words == [1] and invariant)

  run onlyStopsTest = initOnlyStops.then(tells("stop")).then(runsGuardian).expect(not(endsWithAShutdown))

  run rethrowsTest = initRethrows.then(tells("failure")).then(runsGuardian).expect(not(endsWithoutAFailure))

  run takesNoTurnTest = initTakesNoTurn
    .then(tells("lastWord"))
    .then(runsGuardian)
    .then(runsListener)
    .expect(not(hearsTheLastWord))
}
