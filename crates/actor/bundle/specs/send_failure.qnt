// spec-kind: interface
// Who learns that a send failed while its message was put into a mailbox (#2568).
//
// Pekko v2.0.0: the cell of the receiver runs the whole dispatch in a `try`
// and logs what it throws as an Error with the path of the receiver
// (actor/dungeon/Dispatch.scala:136-148 handleException, 172-179 sendMessage).
// The dispatch puts the message on the queue of the mailbox
// (dispatch/Dispatcher.scala:80-84), which calls code of the user's: the
// function of a priority mailbox, or a MessageQueue. A stopped actor has the
// mailbox of the dead letters, whose enqueue runs in the same `try`
// (dispatch/Mailboxes.scala:54-55, 69-72).
//
// A message is one of three kinds:
// - "plain": every queue takes it.
// - "noPlace": the enqueue of the receiver's queue throws for it. The dead
//   letters take it.
// - "noType": it throws when it is asked for its type. The receiver's queue
//   asks before it takes the message, and the dead letters ask as well. In
//   Pekko the type test cannot throw (ActorRef.scala:681-692), and a function
//   of the user's stands for it.
//
// The sender is the thread outside of the system or another actor. The
// messages of an actor are sent in its run, so the receiver handles what it
// has got before the step ends.
//
// Deliberate differences: a rejected dispatch, which Pekko logs in the same
// `try`, is another defect (#2398) and has its own tests. An interrupted
// thread (Dispatch.scala:137-141) has no counterpart in Rust. Pekko catches
// only what `NonFatal` accepts (Dispatch.scala:142) and passes a fatal
// Throwable on to the sender. A Rust panic does not say whether it is fatal, so
// every panic is caught and logged.
//
// Rust-specific abnormal transitions (#2254): the envelope is dropped by the
// unwind, outside the gate for "noType"; a panic inside the gate or between
// the admission of a sender and its retirement releases both, which
// `mailboxTakesTheNext` watches; the report runs subscribers after the send
// has left every lock.
module send_failure {
  pure val Kinds = Set("plain", "noPlace", "noType")
  pure val Senders = Set("outside", "actor")

  // A rule that is broken on purpose, or "none".
  var broken: str
  var stopped: bool
  // How many messages were sent. A message is named by its place in that order.
  var sent: int
  // The messages that the receiver or the dead letters got: first the `taken`
  // ones that the receiver handled, then those that wait in its mailbox or, once
  // it has stopped, the dead letters. One list, because each one costs Apalache.
  var placed: List[int]
  var taken: int
  // The messages of the kind "plain".
  var plains: Set[int]
  // How many Errors named the receiver, and how many sends failed their sender.
  var reports: int
  var senderFailures: int

  pure def fails(isStopped: bool, kind: str): bool =
    kind == "noType" or (kind == "noPlace" and not(isStopped))

  action initWith(rule: str): bool = all {
    broken' = rule,
    stopped' = false,
    sent' = 0,
    placed' = [],
    taken' = 0,
    plains' = Set(),
    reports' = 0,
    senderFailures' = 0,
  }

  action init = initWith("none")
  // Before #2568: nothing caught the failure, and it reached the sender.
  action initReachesSender = initWith("reachesSender")
  // Only the queue of a living actor is inside the `try`.
  action initDeadLettersOutside = initWith("deadLettersOutside")
  // A failure leaves the mailbox locked, and it takes no further message.
  action initMailboxStuck = initWith("mailboxStuck")

  action sendFrom(sender: str, kind: str): bool = {
    val failed = fails(stopped, kind)
    val toSender = failed and (broken == "reachesSender" or (broken == "deadLettersOutside" and stopped))
    val lost = broken == "mailboxStuck" and reports > 0 and not(stopped)
    val after = if (failed or lost) placed else placed.append(sent)
    all {
      broken' = broken,
      stopped' = stopped,
      sent' = sent + 1,
      placed' = after,
      taken' = if (sender == "actor" and not(stopped)) after.length() else taken,
      plains' = if (kind == "plain") plains.union(Set(sent)) else plains,
      reports' = if (failed and not(toSender)) reports + 1 else reports,
      senderFailures' = if (toSender) senderFailures + 1 else senderFailures,
    }
  }

  // The receiver handles what is queued.
  action run_ = all {
    not(stopped),
    placed.length() > taken,
    taken' = placed.length(),
    broken' = broken,
    stopped' = stopped,
    sent' = sent,
    placed' = placed,
    plains' = plains,
    reports' = reports,
    senderFailures' = senderFailures,
  }

  // The receiver handles what is queued, and stops.
  action stop = all {
    not(stopped),
    stopped' = true,
    taken' = placed.length(),
    broken' = broken,
    sent' = sent,
    placed' = placed,
    plains' = plains,
    reports' = reports,
    senderFailures' = senderFailures,
  }

  action step = any {
    nondet sender = Senders.oneOf()
    nondet kind = Kinds.oneOf()
    sendFrom(sender, kind),
    run_,
    stop,
  }

  val noSenderFails = senderFailures == 0
  // Each failure is logged once, and every other message has one place.
  val eachSendAccountedFor =
    placed.length() + reports + senderFailures == sent
  val plainNeverFails = plains.forall(id => placed.indices().exists(i => placed[i] == id))
  // What was placed keeps the order of the sends, also around a failure, so no
  // message has two places.
  val mailboxTakesTheNext = placed.indices().forall(i => i == 0 or placed[i - 1] < placed[i])
  val invariant = noSenderFails and eachSendAccountedFor and plainNeverFails and mailboxTakesTheNext

  run theMailboxGoesOnTest =
    init
      .then(sendFrom("outside", "plain"))
      .then(sendFrom("outside", "noPlace"))
      .then(sendFrom("outside", "noType"))
      .then(sendFrom("outside", "plain"))
      .then(run_)
      .expect(placed == [0, 3] and taken == 2 and reports == 2 and invariant)

  run anActorThatSendsGoesOnTest =
    init
      .then(sendFrom("actor", "noPlace"))
      .then(sendFrom("actor", "plain"))
      .expect(placed == [1] and taken == 1 and reports == 1 and invariant)

  run theDeadLettersAreInsideTest =
    init
      .then(stop)
      .then(sendFrom("outside", "noType"))
      .then(sendFrom("outside", "noPlace"))
      .expect(placed == [1] and taken == 0 and reports == 1 and invariant)

  // #2568, before the fix.
  run bugSendPanicReachesSenderTest =
    initReachesSender
      .then(sendFrom("actor", "noPlace"))
      .expect(senderFailures == 1 and reports == 0 and not(invariant))

  run bugDeadLettersOutsideTest =
    initDeadLettersOutside
      .then(sendFrom("outside", "noPlace"))
      .then(stop)
      .then(sendFrom("outside", "noType"))
      .expect(senderFailures == 1 and reports == 1 and not(invariant))

  run bugMailboxStuckTest =
    initMailboxStuck
      .then(sendFrom("outside", "noPlace"))
      .then(sendFrom("outside", "plain"))
      .expect(placed == [] and not(plainNeverFails) and not(invariant))
}
